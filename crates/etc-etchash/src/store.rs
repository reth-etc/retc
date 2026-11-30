//! The dataset store: which datasets are mapped and which files stay on disk, and generation in
//! the background, one at a time per epoch. It decides nothing about when a dataset is wanted.

use crate::{
    dataset::{is_legacy_file_name, parse_file_name, Dataset},
    epoch::{seed_hash, CacheEpoch, EpochSchedule},
};
use parking_lot::{Condvar, Mutex, MutexGuard};
use std::{
    collections::{HashMap, HashSet},
    fmt, fs, io,
    path::{Path, PathBuf},
    sync::Arc,
    thread,
    time::{Duration, Instant},
};

/// How long an epoch is left alone after a failed generation, so a full disk or a bad directory
/// is not retried (a cache build and a gigabyte of writes) on every work or submission.
const FAILURE_BACKOFF: Duration = Duration::from_secs(60);

type Generator = dyn Fn(&Path, CacheEpoch) -> io::Result<Dataset> + Send + Sync;

/// Shared handle to the datasets of one directory. Clones share the mapped datasets and the
/// generations in flight. Epochs are [`CacheEpoch`]s: the same epoch number names a different
/// dataset before and after ECIP-1099.
#[derive(Clone)]
pub struct DatasetStore {
    inner: Arc<Inner>,
}

struct Inner {
    dir: PathBuf,
    in_mem: usize,
    on_disk: u64,
    schedule: EpochSchedule,
    generator: Box<Generator>,
    backoff: Duration,
    state: Mutex<State>,
    /// Signalled whenever a generation ends, successful or not.
    finished: Condvar,
}

#[derive(Default)]
struct State {
    /// Mapped datasets, least recently used first.
    mapped: Vec<(CacheEpoch, Arc<Dataset>)>,
    /// The dataset of the epoch after the last requested one, generated ahead. It does not
    /// count toward `in_mem`, so it never unmaps the epoch still in use.
    future: Option<(CacheEpoch, Arc<Dataset>)>,
    /// The epoch of the last `get` or `wait`.
    requested: Option<CacheEpoch>,
    generating: HashSet<CacheEpoch>,
    /// When and why the last generation of an epoch failed, until its backoff has passed.
    failed: HashMap<CacheEpoch, (Instant, String)>,
}

impl fmt::Debug for DatasetStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DatasetStore")
            .field("dir", &self.inner.dir)
            .field("in_mem", &self.inner.in_mem)
            .field("on_disk", &self.inner.on_disk)
            .field("schedule", &self.inner.schedule)
            .finish_non_exhaustive()
    }
}

impl DatasetStore {
    /// A store over `dir` keeping at most `in_mem` datasets mapped (at least one) plus the next
    /// epoch's, generated ahead, and after each generation the files of the `on_disk` epochs up
    /// to the generated one plus the next.
    pub fn new(
        dir: impl Into<PathBuf>,
        in_mem: usize,
        on_disk: usize,
        schedule: EpochSchedule,
    ) -> Self {
        Self::with_generator(dir.into(), in_mem, on_disk, schedule, Box::new(Dataset::generate))
    }

    fn with_generator(
        dir: PathBuf,
        in_mem: usize,
        on_disk: usize,
        schedule: EpochSchedule,
        generator: Box<Generator>,
    ) -> Self {
        Self::with_backoff(dir, in_mem, on_disk, schedule, generator, FAILURE_BACKOFF)
    }

    fn with_backoff(
        dir: PathBuf,
        in_mem: usize,
        on_disk: usize,
        schedule: EpochSchedule,
        generator: Box<Generator>,
        backoff: Duration,
    ) -> Self {
        Self {
            inner: Arc::new(Inner {
                dir,
                in_mem: in_mem.max(1),
                on_disk: on_disk as u64,
                schedule,
                generator,
                backoff,
                state: Mutex::default(),
                finished: Condvar::new(),
            }),
        }
    }

    /// The dataset epoch of `block_number`.
    pub fn cache_epoch(&self, block_number: u64) -> CacheEpoch {
        self.inner.schedule.cache_epoch(block_number)
    }

    /// The epoch after `epoch`, which has another epoch length when ECIP-1099 starts there.
    pub fn next_epoch(&self, epoch: CacheEpoch) -> CacheEpoch {
        self.inner.next_epoch(epoch)
    }

    /// The dataset of `epoch` if it is mapped or its file loads; never generates. `None` while
    /// it is being generated.
    pub fn get(&self, epoch: CacheEpoch) -> Option<Arc<Dataset>> {
        let mut state = self.inner.state.lock();
        state.requested = Some(epoch);
        if let Some(dataset) = self.inner.mapped(&mut state, epoch, true) {
            return Some(dataset);
        }
        if state.generating.contains(&epoch) {
            return None;
        }
        match self.inner.load_unlocked(&mut state, epoch) {
            Ok(dataset) => dataset,
            Err(err) => {
                tracing::debug!(target: "etc::etchash", epoch = epoch.epoch, %err, "Cannot load dataset file");
                None
            }
        }
    }

    /// Starts generating `epoch` on a background thread and returns at once; does nothing if it
    /// is mapped, loads from disk, is already being generated or failed within the backoff.
    pub fn generate(&self, epoch: CacheEpoch) {
        let inner = &self.inner;
        let mut state = inner.state.lock();
        let busy = |inner: &Inner, state: &mut State| {
            state.generating.contains(&epoch) || inner.mapped(state, epoch, false).is_some()
        };
        if busy(inner, &mut state) {
            return;
        }
        if inner.backing_off(&mut state, epoch).is_some() {
            return;
        }
        match MutexGuard::unlocked(&mut state, || inner.load(epoch)) {
            Ok(Some(dataset)) => {
                if !busy(inner, &mut state) {
                    inner.place(&mut state, epoch, dataset);
                }
                return;
            }
            // Only an absent or wrong file is regenerated; a file that cannot be opened or
            // mapped would fail the same way again.
            Err(err) => {
                tracing::warn!(target: "etc::etchash", epoch = epoch.epoch, %err, "Cannot load dataset file");
                state.failed.insert(epoch, (Instant::now(), err.to_string()));
                return;
            }
            Ok(None) => {}
        }
        if busy(inner, &mut state) {
            return;
        }
        state.generating.insert(epoch);
        drop(state);
        let inner = Arc::clone(&self.inner);
        let spawned = thread::Builder::new()
            .name(format!("dataset-{}", epoch.epoch))
            .spawn(move || {
                if let Err(err) = inner.run(epoch) {
                    tracing::warn!(target: "etc::etchash", epoch = epoch.epoch, %err, "Dataset generation failed");
                }
            });
        if let Err(err) = spawned {
            tracing::warn!(target: "etc::etchash", epoch = epoch.epoch, %err, "Cannot start dataset generation");
            self.inner.finish(epoch, Err(err.to_string()));
        }
    }

    /// The dataset of `epoch`, blocking until it is generated: joins a generation in flight or
    /// generates on this thread. Errors if the file cannot be loaded or the generation fails, and
    /// at once for an epoch whose last generation failed less than a backoff ago.
    pub fn wait(&self, epoch: CacheEpoch) -> io::Result<Arc<Dataset>> {
        let inner = &self.inner;
        let mut state = inner.state.lock();
        state.requested = Some(epoch);
        let mut tried_file = false;
        loop {
            if let Some(dataset) = inner.mapped(&mut state, epoch, true) {
                return Ok(dataset);
            }
            if state.generating.contains(&epoch) {
                inner.finished.wait(&mut state);
                // The generation may have failed or the file changed: look at it again.
                tried_file = false;
            } else if let Some(failure) = inner.backing_off(&mut state, epoch) {
                return Err(io::Error::other(failure));
            } else if !tried_file {
                tried_file = true;
                match inner.load_unlocked(&mut state, epoch) {
                    Ok(Some(dataset)) => return Ok(dataset),
                    Ok(None) => {}
                    Err(err) => {
                        state.failed.insert(epoch, (Instant::now(), err.to_string()));
                        return Err(err);
                    }
                }
            } else {
                break;
            }
        }
        state.generating.insert(epoch);
        drop(state);
        inner.run(epoch)
    }
}

impl Inner {
    const fn next_epoch(&self, epoch: CacheEpoch) -> CacheEpoch {
        self.schedule.cache_epoch(epoch.epoch.saturating_add(1).saturating_mul(epoch.epoch_length))
    }

    fn load(&self, epoch: CacheEpoch) -> io::Result<Option<Arc<Dataset>>> {
        let seed = seed_hash(epoch.epoch, epoch.epoch_length);
        Ok(Dataset::load(&self.dir, epoch.epoch, seed)?.map(Arc::new))
    }

    /// Why `epoch` is not generated now, if its last generation failed less than the backoff ago.
    fn backing_off(&self, state: &mut State, epoch: CacheEpoch) -> Option<String> {
        let (at, err) = state.failed.get(&epoch)?;
        let elapsed = at.elapsed();
        if elapsed >= self.backoff {
            state.failed.remove(&epoch);
            return None;
        }
        let left = self.backoff - elapsed;
        Some(format!("dataset of epoch {} failed ({err}); next attempt in {left:.0?}", epoch.epoch))
    }

    /// The mapped dataset of `epoch`. A `requested` one becomes the most recently used, and the
    /// future one joins the LRU.
    fn mapped(
        &self,
        state: &mut State,
        epoch: CacheEpoch,
        requested: bool,
    ) -> Option<Arc<Dataset>> {
        if let Some(position) = state.mapped.iter().position(|(e, _)| *e == epoch) {
            let dataset = Arc::clone(&state.mapped[position].1);
            if requested {
                let entry = state.mapped.remove(position);
                state.mapped.push(entry);
            }
            return Some(dataset);
        }
        let dataset =
            state.future.as_ref().filter(|(e, _)| *e == epoch).map(|(_, d)| Arc::clone(d))?;
        if requested {
            self.insert(state, epoch, Arc::clone(&dataset));
        }
        Some(dataset)
    }

    /// Loads the file of `epoch` without holding the lock (an open and an mmap can be slow) and
    /// maps it as requested, unless another thread mapped it meanwhile.
    fn load_unlocked(
        &self,
        state: &mut MutexGuard<'_, State>,
        epoch: CacheEpoch,
    ) -> io::Result<Option<Arc<Dataset>>> {
        let Some(dataset) = MutexGuard::unlocked(state, || self.load(epoch))? else {
            return Ok(None);
        };
        if let Some(mapped) = self.mapped(state, epoch, true) {
            return Ok(Some(mapped));
        }
        self.insert(state, epoch, Arc::clone(&dataset));
        Ok(Some(dataset))
    }

    /// Maps `dataset`, unmapping the least recently used beyond `in_mem`; holders of an evicted
    /// `Arc` keep its mapping until they drop it.
    fn insert(&self, state: &mut State, epoch: CacheEpoch, dataset: Arc<Dataset>) {
        if state.future.as_ref().is_some_and(|(e, _)| *e == epoch) {
            state.future = None;
        }
        state.mapped.retain(|(e, _)| *e != epoch);
        state.mapped.push((epoch, dataset));
        let excess = state.mapped.len().saturating_sub(self.in_mem);
        state.mapped.drain(..excess);
    }

    /// Maps a dataset nobody requested yet: the next epoch of the last requested one goes to the
    /// future slot, any other into the LRU.
    fn place(&self, state: &mut State, epoch: CacheEpoch, dataset: Arc<Dataset>) {
        if state.requested.is_some_and(|r| self.next_epoch(r) == epoch) {
            state.mapped.retain(|(e, _)| *e != epoch);
            state.future = Some((epoch, dataset));
        } else {
            self.insert(state, epoch, dataset);
        }
    }

    /// Generates `epoch`, which the caller has marked in flight, then applies retention.
    fn run(&self, epoch: CacheEpoch) -> io::Result<Arc<Dataset>> {
        let mut guard = InFlight { inner: self, epoch, outcome: Err("generation aborted".into()) };
        let dataset = match (self.generator)(&self.dir, epoch) {
            Ok(dataset) => Arc::new(dataset),
            Err(err) => {
                guard.outcome = Err(err.to_string());
                return Err(err);
            }
        };
        self.retain(epoch.epoch);
        guard.outcome = Ok(Arc::clone(&dataset));
        Ok(dataset)
    }

    /// Deletes `full-R23-*` files of epochs `e` with `e + on_disk <= epoch` or `e > epoch + 1`,
    /// and legacy files without an epoch. Unlike the unsigned rule, a young chain keeps its first
    /// epochs. Files of epochs in flight, mapped or last requested are kept; the scan and the
    /// deletes run without the lock.
    fn retain(&self, epoch: u64) {
        let Ok(entries) = fs::read_dir(&self.dir) else { return };
        let stale: Vec<_> = entries
            .flatten()
            .filter_map(|entry| {
                let file_name = entry.file_name();
                let name = file_name.to_str()?;
                if is_legacy_file_name(name) {
                    return Some((None, entry.path()));
                }
                let e = parse_file_name(name)?;
                let stale = e.saturating_add(self.on_disk) <= epoch || e > epoch.saturating_add(1);
                stale.then(|| (Some(e), entry.path()))
            })
            .collect();
        if stale.is_empty() {
            return;
        }
        let kept: HashSet<u64> = {
            let state = self.state.lock();
            let mapped = state.mapped.iter().chain(&state.future).map(|(e, _)| e);
            state.generating.iter().chain(mapped).chain(&state.requested).map(|e| e.epoch).collect()
        };
        for (_, path) in stale.into_iter().filter(|(e, _)| e.is_none_or(|e| !kept.contains(&e))) {
            match fs::remove_file(&path) {
                Ok(()) => {
                    tracing::debug!(target: "etc::etchash", path = %path.display(), "Deleted dataset file")
                }
                Err(err) => {
                    tracing::warn!(target: "etc::etchash", path = %path.display(), %err, "Cannot delete dataset file")
                }
            }
        }
    }

    /// Ends the generation of `epoch`, mapping its dataset or starting its backoff, and wakes
    /// the waiters.
    fn finish(&self, epoch: CacheEpoch, outcome: Result<Arc<Dataset>, String>) {
        let mut state = self.state.lock();
        state.generating.remove(&epoch);
        match outcome {
            Ok(dataset) => {
                state.failed.remove(&epoch);
                self.place(&mut state, epoch, dataset);
            }
            Err(err) => {
                state.failed.insert(epoch, (Instant::now(), err));
            }
        }
        drop(state);
        self.finished.notify_all();
    }
}

/// Ends a generation on every exit of [`Inner::run`], failure and unwinding included, so no
/// waiter blocks on an epoch that nobody generates.
struct InFlight<'a> {
    inner: &'a Inner,
    epoch: CacheEpoch,
    /// The dataset, or the failure; unwinding leaves the aborted default.
    outcome: Result<Arc<Dataset>, String>,
}

impl Drop for InFlight<'_> {
    fn drop(&mut self) {
        let outcome = std::mem::replace(&mut self.outcome, Err(String::new()));
        self.inner.finish(self.epoch, outcome);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        cache::make_cache,
        dataset::{file_name, MAGIC},
        epoch::dataset_size,
        hashimoto::{hashimoto_full, hashimoto_light},
    };
    use alloy_primitives::B256;
    use etc_chainspec::ETHASH_EPOCH_LENGTH;
    use std::{
        io::Write,
        sync::{
            atomic::{AtomicUsize, Ordering},
            Condvar as StdCondvar, Mutex as StdMutex,
        },
        time::{Duration, Instant},
    };

    const SCHEDULE: EpochSchedule = EpochSchedule::new(None);

    const fn epoch(e: u64) -> CacheEpoch {
        CacheEpoch { epoch: e, epoch_length: ETHASH_EPOCH_LENGTH }
    }

    fn name(e: u64) -> String {
        file_name(e, seed_hash(e, ETHASH_EPOCH_LENGTH))
    }

    /// A sparse file with the right name, magic and length, which `Dataset::load` accepts
    /// without computing a gigabyte of items.
    fn sparse(dir: &Path, e: CacheEpoch) -> io::Result<Dataset> {
        let seed = seed_hash(e.epoch, e.epoch_length);
        let mut file = fs::File::create(dir.join(file_name(e.epoch, seed)))?;
        file.write_all(&MAGIC)?;
        file.set_len((MAGIC.len() + dataset_size(e.epoch)) as u64)?;
        Dataset::load(dir, e.epoch, seed)?.ok_or_else(|| io::Error::other("unloadable"))
    }

    fn sparse_store(dir: &Path, in_mem: usize, on_disk: usize) -> (DatasetStore, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&calls);
        let generator = move |dir: &Path, e: CacheEpoch| {
            counter.fetch_add(1, Ordering::SeqCst);
            sparse(dir, e)
        };
        let store = DatasetStore::with_generator(
            dir.to_path_buf(),
            in_mem,
            on_disk,
            SCHEDULE,
            Box::new(generator),
        );
        (store, calls)
    }

    fn files(dir: &Path) -> Vec<String> {
        let mut names: Vec<_> = fs::read_dir(dir)
            .unwrap()
            .map(|e| e.unwrap().file_name().into_string().unwrap())
            .collect();
        names.sort();
        names
    }

    fn sorted(mut names: Vec<String>) -> Vec<String> {
        names.sort();
        names
    }

    #[test]
    fn retention_on_a_young_chain_deletes_nothing_it_just_generated() {
        // The unsigned rule `e <= epoch - limit` would wrap here and delete every file.
        for on_disk in [0, 1, 2, 3] {
            let dir = tempfile::tempdir().unwrap();
            let (store, _) = sparse_store(dir.path(), 1, on_disk);
            store.wait(epoch(0)).unwrap();
            assert_eq!(files(dir.path()), [name(0)], "on_disk {on_disk}");
        }
        let dir = tempfile::tempdir().unwrap();
        let (store, _) = sparse_store(dir.path(), 1, 2);
        store.wait(epoch(0)).unwrap();
        store.wait(epoch(1)).unwrap();
        assert_eq!(files(dir.path()), [name(0), name(1)]);
    }

    #[test]
    fn retention_keeps_on_disk_files() {
        let dir = tempfile::tempdir().unwrap();
        fs::write(dir.path().join("notes.txt"), b"kept").unwrap();
        fs::write(dir.path().join(format!("{}.123", name(0))), b"stale temporary").unwrap();
        fs::write(dir.path().join(name(9)), b"far future").unwrap();
        let (store, calls) = sparse_store(dir.path(), 1, 2);

        // The far-future file goes with the first generation; the stale temporary of epoch 0
        // stays while epoch 0 is the one generated.
        store.wait(epoch(0)).unwrap();
        assert_eq!(
            files(dir.path()),
            sorted(vec![name(0), format!("{}.123", name(0)), "notes.txt".into()])
        );
        for e in 1..=5 {
            store.wait(epoch(e)).unwrap();
        }
        assert_eq!(files(dir.path()), sorted(vec![name(4), name(5), "notes.txt".into()]));

        // The next epoch's file survives the generation of the current one.
        store.wait(epoch(8)).unwrap();
        store.wait(epoch(7)).unwrap();
        assert_eq!(files(dir.path()), sorted(vec![name(7), name(8), "notes.txt".into()]));
        assert_eq!(calls.load(Ordering::SeqCst), 8);

        // A file already on disk is loaded, not generated, and triggers no retention.
        fs::write(dir.path().join(name(1)), b"old").unwrap();
        drop(store);
        let (store, calls) = sparse_store(dir.path(), 1, 2);
        store.wait(epoch(8)).unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(files(dir.path()).contains(&name(1)));
    }

    #[test]
    fn lru_unmaps_the_least_recently_used() {
        let dir = tempfile::tempdir().unwrap();
        let (store, calls) = sparse_store(dir.path(), 2, 10);
        let zero = Arc::downgrade(&store.wait(epoch(0)).unwrap());
        let one = Arc::downgrade(&store.wait(epoch(1)).unwrap());
        assert!(store.get(epoch(0)).is_some());

        store.wait(epoch(2)).unwrap();
        assert_eq!(one.strong_count(), 0, "epoch 1 was the least recently used");
        assert_eq!(zero.strong_count(), 1);

        // Getting epoch 1 maps its file again, without generating, and unmaps epoch 0.
        assert!(store.get(epoch(1)).is_some());
        assert_eq!(zero.strong_count(), 0);
        assert_eq!(calls.load(Ordering::SeqCst), 3);

        // A held dataset stays mapped after eviction.
        let held = store.get(epoch(1)).unwrap();
        store.wait(epoch(3)).unwrap();
        store.wait(epoch(4)).unwrap();
        assert_eq!(held.epoch(), 1);
        assert_eq!(held.item(0), [0; 16]);
    }

    #[test]
    fn generate_is_single_flight() {
        let dir = tempfile::tempdir().unwrap();
        let calls = Arc::new(AtomicUsize::new(0));
        let gate = Arc::new((StdMutex::new(false), StdCondvar::new()));
        let generator = {
            let (calls, gate) = (Arc::clone(&calls), Arc::clone(&gate));
            move |dir: &Path, e: CacheEpoch| {
                calls.fetch_add(1, Ordering::SeqCst);
                let (open, opened) = &*gate;
                let _open = opened.wait_while(open.lock().unwrap(), |open| !*open).unwrap();
                sparse(dir, e)
            }
        };
        let store = DatasetStore::with_generator(
            dir.path().to_path_buf(),
            1,
            2,
            SCHEDULE,
            Box::new(generator),
        );

        store.generate(epoch(0));
        let deadline = Instant::now() + Duration::from_secs(10);
        while calls.load(Ordering::SeqCst) == 0 {
            assert!(Instant::now() < deadline, "generation never started");
            thread::sleep(Duration::from_millis(1));
        }
        store.generate(epoch(0));
        let clone = store.clone();
        clone.generate(epoch(0));
        assert!(store.get(epoch(0)).is_none(), "not ready while generating");
        let waiters: Vec<_> = (0..3)
            .map(|_| {
                let store = store.clone();
                thread::spawn(move || store.wait(epoch(0)).unwrap())
            })
            .collect();

        *gate.0.lock().unwrap() = true;
        gate.1.notify_all();
        let datasets: Vec<_> = waiters.into_iter().map(|w| w.join().unwrap()).collect();
        assert!(datasets.iter().all(|d| Arc::ptr_eq(d, &datasets[0])));
        store.generate(epoch(0));
        assert!(Arc::ptr_eq(&store.wait(epoch(0)).unwrap(), &datasets[0]));
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    /// A store whose generator counts its calls and always fails, with the given backoff.
    fn failing_store(dir: &Path, backoff: Duration) -> (DatasetStore, Arc<AtomicUsize>) {
        let calls = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&calls);
        let generator = move |_: &Path, _: CacheEpoch| {
            counter.fetch_add(1, Ordering::SeqCst);
            Err(io::Error::other("disk full"))
        };
        let store = DatasetStore::with_backoff(
            dir.to_path_buf(),
            1,
            2,
            SCHEDULE,
            Box::new(generator),
            backoff,
        );
        (store, calls)
    }

    #[test]
    fn a_failed_generation_releases_its_waiters() {
        let dir = tempfile::tempdir().unwrap();
        let (store, _) = failing_store(dir.path(), Duration::ZERO);
        assert_eq!(store.wait(epoch(0)).unwrap_err().to_string(), "disk full");
        settle(&store);
        store.generate(epoch(0));
        settle(&store);
        assert!(store.wait(epoch(0)).is_err());
    }

    #[test]
    fn a_failed_generation_is_not_retried_within_the_backoff() {
        let dir = tempfile::tempdir().unwrap();
        let (store, calls) = failing_store(dir.path(), Duration::from_secs(3600));
        assert_eq!(store.wait(epoch(0)).unwrap_err().to_string(), "disk full");
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Neither the miner's wait nor the submitter's background start tries again.
        let err = store.wait(epoch(0)).unwrap_err().to_string();
        assert!(err.contains("disk full") && err.contains("next attempt in"), "{err}");
        store.generate(epoch(0));
        settle(&store);
        assert!(store.wait(epoch(0)).is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 1);

        // Another epoch has its own backoff; a failed background start counts like a wait.
        store.generate(epoch(1));
        settle(&store);
        store.generate(epoch(1));
        settle(&store);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(store.get(epoch(0)).is_none());
    }

    #[test]
    fn a_failed_generation_is_retried_after_the_backoff() {
        let dir = tempfile::tempdir().unwrap();
        let (store, calls) = failing_store(dir.path(), Duration::from_millis(50));
        assert!(store.wait(epoch(0)).is_err());
        thread::sleep(Duration::from_millis(80));
        assert!(store.wait(epoch(0)).is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        thread::sleep(Duration::from_millis(80));
        store.generate(epoch(0));
        settle(&store);
        assert_eq!(calls.load(Ordering::SeqCst), 3);
    }

    #[test]
    fn a_success_ends_the_backoff() {
        let dir = tempfile::tempdir().unwrap();
        let fail = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let generator = {
            let fail = Arc::clone(&fail);
            move |dir: &Path, e: CacheEpoch| {
                if fail.load(Ordering::SeqCst) {
                    Err(io::Error::other("disk full"))
                } else {
                    sparse(dir, e)
                }
            }
        };
        let store = DatasetStore::with_backoff(
            dir.path().to_path_buf(),
            1,
            2,
            SCHEDULE,
            Box::new(generator),
            Duration::from_millis(50),
        );
        assert!(store.wait(epoch(0)).is_err());
        fail.store(false, Ordering::SeqCst);
        thread::sleep(Duration::from_millis(80));
        store.wait(epoch(0)).unwrap();
        assert!(store.inner.state.lock().failed.is_empty());
    }

    #[test]
    fn an_unloadable_file_is_neither_regenerated_nor_retried() {
        // The directory is a regular file, so the open fails with something other than absence.
        let dir = tempfile::tempdir().unwrap();
        let blocked = dir.path().join("file");
        fs::write(&blocked, b"x").unwrap();
        let (store, calls) = sparse_store(&blocked, 1, 2);

        assert!(store.get(epoch(0)).is_none());
        store.generate(epoch(0));
        settle(&store);
        assert!(store.wait(epoch(0)).is_err());
        assert!(store.wait(epoch(0)).is_err());
        assert_eq!(calls.load(Ordering::SeqCst), 0, "regeneration would fail the same way");
    }

    #[test]
    fn generate_maps_a_file_already_on_disk_without_generating() {
        let dir = tempfile::tempdir().unwrap();
        sparse(dir.path(), epoch(0)).unwrap();
        sparse(dir.path(), epoch(1)).unwrap();
        let (store, calls) = sparse_store(dir.path(), 1, 2);

        // Nothing was requested yet, so the file joins the LRU.
        store.generate(epoch(0));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        assert!(store.inner.state.lock().generating.is_empty());
        assert_eq!(store.inner.state.lock().mapped.len(), 1);
        let mapped = store.get(epoch(0)).unwrap();

        // The next epoch of the one in use goes to the future slot, not over the LRU.
        store.generate(epoch(1));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
        {
            let state = store.inner.state.lock();
            assert_eq!(state.future.as_ref().map(|(e, _)| *e), Some(epoch(1)));
            assert_eq!(state.mapped.len(), 1);
        }
        assert!(Arc::ptr_eq(&store.get(epoch(0)).unwrap(), &mapped));
        assert_eq!(store.get(epoch(1)).unwrap().epoch(), 1);
    }

    #[test]
    fn retention_deletes_legacy_files_without_an_epoch() {
        let dir = tempfile::tempdir().unwrap();
        for legacy in ["full-R23-290decd9548b62a8", "full-R23-0123456789abcdef"] {
            fs::write(dir.path().join(legacy), b"legacy").unwrap();
        }
        // Other revisions and unrelated files are not ours to delete.
        fs::write(dir.path().join("full-R22-290decd9548b62a8"), b"other revision").unwrap();
        fs::write(dir.path().join("notes.txt"), b"kept").unwrap();
        let (store, _) = sparse_store(dir.path(), 1, 2);

        store.wait(epoch(0)).unwrap();
        assert_eq!(
            files(dir.path()),
            sorted(vec![name(0), "full-R22-290decd9548b62a8".into(), "notes.txt".into()])
        );
    }

    #[test]
    fn a_truncated_file_is_regenerated() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(name(0));
        let full_len = (MAGIC.len() + dataset_size(0)) as u64;
        {
            let (store, _) = sparse_store(dir.path(), 1, 2);
            store.wait(epoch(0)).unwrap();
        }
        for background in [false, true] {
            fs::OpenOptions::new().write(true).open(&path).unwrap().set_len(full_len - 64).unwrap();
            let (store, calls) = sparse_store(dir.path(), 1, 2);
            assert!(store.get(epoch(0)).is_none(), "a truncated file is not mapped");
            if background {
                store.generate(epoch(0));
            }
            let dataset = store.wait(epoch(0)).unwrap();
            assert_eq!(dataset.full_size(), dataset_size(0));
            assert_eq!(fs::metadata(&path).unwrap().len(), full_len);
            assert_eq!(calls.load(Ordering::SeqCst), 1);
        }
    }

    /// Blocks until no generation is in flight.
    fn settle(store: &DatasetStore) {
        let deadline = Instant::now() + Duration::from_secs(10);
        while !store.inner.state.lock().generating.is_empty() {
            assert!(Instant::now() < deadline, "generation never ended");
            thread::sleep(Duration::from_millis(1));
        }
    }

    #[test]
    fn the_next_epoch_does_not_unmap_the_current_one() {
        for on_disk in [1, 2] {
            let dir = tempfile::tempdir().unwrap();
            let (store, calls) = sparse_store(dir.path(), 1, on_disk);
            let current = store.wait(epoch(3)).unwrap();
            store.generate(store.next_epoch(epoch(3)));
            settle(&store);
            assert_eq!(calls.load(Ordering::SeqCst), 2, "on_disk {on_disk}");

            // The current epoch stays mapped and its file stays; the next is served from its slot.
            assert!(Arc::ptr_eq(&store.get(epoch(3)).unwrap(), &current), "on_disk {on_disk}");
            assert!(files(dir.path()).contains(&name(3)), "on_disk {on_disk}");
            assert_eq!(store.get(epoch(4)).unwrap().epoch(), 4);
            store.wait(epoch(4)).unwrap();
            assert_eq!(calls.load(Ordering::SeqCst), 2, "on_disk {on_disk}");
        }
    }

    #[test]
    fn the_next_epoch_across_ecip_1099_does_not_unmap_the_current_one() {
        let dir = tempfile::tempdir().unwrap();
        let counter = Arc::new(AtomicUsize::new(0));
        let generator = {
            let counter = Arc::clone(&counter);
            move |dir: &Path, e: CacheEpoch| {
                counter.fetch_add(1, Ordering::SeqCst);
                sparse(dir, e)
            }
        };
        let store = DatasetStore::with_generator(
            dir.path().to_path_buf(),
            1,
            2,
            EpochSchedule::new(Some(11_700_000)),
            Box::new(generator),
        );
        let current = store.cache_epoch(11_699_999);
        let next = store.next_epoch(current);
        assert_eq!(next, CacheEpoch { epoch: 195, epoch_length: 60_000 });

        store.wait(current).unwrap();
        store.generate(next);
        settle(&store);
        assert!(store.get(current).is_some());
        assert_eq!(counter.load(Ordering::SeqCst), 2);
        assert_eq!(store.wait(next).unwrap().epoch(), 195);
        assert_eq!(counter.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn retention_spares_an_epoch_generating_concurrently() {
        let dir = tempfile::tempdir().unwrap();
        let temporary = dir.path().join(format!("{}.777", name(9)));
        let gate = Arc::new((StdMutex::new(false), StdCondvar::new()));
        let generator = {
            let (gate, temporary) = (Arc::clone(&gate), temporary.clone());
            move |dir: &Path, e: CacheEpoch| {
                if e.epoch == 9 {
                    fs::write(&temporary, b"being written")?;
                    let (open, opened) = &*gate;
                    let _open = opened.wait_while(open.lock().unwrap(), |open| !*open).unwrap();
                    fs::remove_file(&temporary)?;
                }
                sparse(dir, e)
            }
        };
        let store = DatasetStore::with_generator(
            dir.path().to_path_buf(),
            1,
            1,
            SCHEDULE,
            Box::new(generator),
        );

        store.generate(epoch(9));
        let deadline = Instant::now() + Duration::from_secs(10);
        while !temporary.exists() {
            assert!(Instant::now() < deadline, "generation never started");
            thread::sleep(Duration::from_millis(1));
        }
        // Retention after epoch 2 would delete epoch 9 (beyond 2 + 1) were it not in flight.
        store.wait(epoch(2)).unwrap();
        assert!(temporary.exists());

        *gate.0.lock().unwrap() = true;
        gate.1.notify_all();
        settle(&store);
        assert!(files(dir.path()).contains(&name(9)));
        assert_eq!(store.get(epoch(9)).unwrap().epoch(), 9);
    }

    #[test]
    fn next_epoch_follows_the_schedule() {
        let classic = DatasetStore::new("unused", 1, 2, EpochSchedule::new(Some(11_700_000)));
        assert_eq!(classic.cache_epoch(11_699_999), epoch(389));
        assert_eq!(classic.next_epoch(epoch(389)), CacheEpoch { epoch: 195, epoch_length: 60_000 });
        assert_eq!(classic.next_epoch(epoch(3)), epoch(4));
    }

    #[test]
    #[ignore = "slow: generates the 1 GiB epoch-0 dataset"]
    fn full_epoch_0_dataset_matches_light_for_random_nonces() {
        let dir = tempfile::tempdir().unwrap();
        let store = DatasetStore::new(dir.path(), 1, 2, SCHEDULE);
        let started = Instant::now();
        let dataset = store.wait(epoch(0)).unwrap();
        eprintln!("epoch-0 dataset generated in {:?}", started.elapsed());
        assert_eq!(files(dir.path()), [name(0)]);

        let cache = make_cache(epoch(0));
        let full_size = dataset.full_size();
        for _ in 0..64 {
            let seal_hash = B256::random();
            let nonce = rand::random::<u64>();
            assert_eq!(
                hashimoto_full(seal_hash, nonce, full_size, &*dataset),
                hashimoto_light(seal_hash, nonce, full_size, &cache),
                "nonce {nonce} over {seal_hash}"
            );
        }
    }
}
