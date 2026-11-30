//! The CPU miner's work loop and dataset policy. On each work it waits for the dataset of the
//! work's epoch, searches it and hands a found seal to `etc-mining`'s [`Submitter`], the way
//! `eth_submitWork` does. Once an epoch's dataset is ready the next epoch's is generated ahead.

use crate::{
    args::CpuMinerArgs,
    meter::Meter,
    search::{search_metered, SearchDataset},
};
use etc_etchash::{dataset::Dataset, store::DatasetStore, CacheEpoch, DatasetLookup};
use etc_mining::{hashrate::LocalRate, submit::Submitter, work::Work};
use std::{
    future::{pending, poll_fn, Future},
    io,
    pin::{pin, Pin},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    task::{Context, Poll, Wake, Waker},
    thread::{self, JoinHandle, Thread},
    time::{Duration, Instant},
};
use tokio::sync::{oneshot, watch};
use tracing::{debug, info, warn};

/// How often the loop thread wakes while it waits, to tick the meter so an idle rate decays.
const IDLE_TICK: Duration = Duration::from_secs(1);

/// The CPU miner: one more reader of the work slot and one more caller of submit.
#[derive(Debug)]
pub struct CpuMiner;

impl CpuMiner {
    /// Starts the miner with `args.threads` search threads over the datasets of `store`, reading
    /// `work`, submitting through `submitter` and writing its one-minute rate into `rate`.
    /// Nothing is started when `args.threads` is 0. Runs on plain OS threads.
    pub fn spawn(
        args: &CpuMinerArgs,
        work: watch::Receiver<Option<Work>>,
        submitter: Submitter,
        rate: LocalRate,
        store: DatasetStore,
    ) -> CpuMinerHandle {
        spawn_with(args.threads, work, submitter, rate, store, None)
    }
}

/// Stops the CPU miner when dropped or [`stop`](Self::stop)ped: the running search ends and the
/// loop thread is joined. A dataset generation in flight is not waited for; a temporary file it
/// leaves is removed by the next generation of that epoch.
#[derive(Debug)]
pub struct CpuMinerHandle {
    shutdown: Option<oneshot::Sender<()>>,
    thread: Option<JoinHandle<()>>,
}

impl CpuMinerHandle {
    const fn idle() -> Self {
        Self { shutdown: None, thread: None }
    }

    /// Whether a miner was started.
    pub const fn is_running(&self) -> bool {
        self.thread.is_some()
    }

    /// Stops the miner and waits for its loop thread.
    pub fn stop(mut self) {
        self.shut_down();
    }

    fn shut_down(&mut self) {
        drop(self.shutdown.take());
        if let Some(thread) = self.thread.take()
            && thread.join().is_err()
        {
            warn!(target: "etc::cpu_miner", "CPU miner loop panicked");
        }
    }
}

impl Drop for CpuMinerHandle {
    fn drop(&mut self) {
        self.shut_down();
    }
}

/// Where the miner gets full datasets: the [`DatasetStore`], or a test double.
pub(crate) trait Datasets: Clone + Send + 'static {
    type Dataset: DatasetLookup + Send + Sync + 'static;

    fn epoch(&self, block_number: u64) -> CacheEpoch;
    fn next_epoch(&self, epoch: CacheEpoch) -> CacheEpoch;
    /// Blocks until the dataset of `epoch` is ready, generating it if needed.
    fn wait(&self, epoch: CacheEpoch) -> io::Result<Arc<Self::Dataset>>;
    /// Starts generating `epoch` in the background.
    fn generate(&self, epoch: CacheEpoch);
    fn full_size(dataset: &Self::Dataset) -> usize;
}

impl Datasets for DatasetStore {
    type Dataset = Dataset;

    fn epoch(&self, block_number: u64) -> CacheEpoch {
        self.cache_epoch(block_number)
    }

    fn next_epoch(&self, epoch: CacheEpoch) -> CacheEpoch {
        Self::next_epoch(self, epoch)
    }

    fn wait(&self, epoch: CacheEpoch) -> io::Result<Arc<Dataset>> {
        Self::wait(self, epoch)
    }

    fn generate(&self, epoch: CacheEpoch) {
        Self::generate(self, epoch);
    }

    fn full_size(dataset: &Dataset) -> usize {
        dataset.full_size()
    }
}

/// What the loop did, logged and, in tests, observed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Event {
    /// The search threads wait for the dataset of this epoch.
    Waiting(CacheEpoch),
    Searching(Work),
    /// The search of this work ended without a seal: new work or shutdown.
    Stopped(Work),
    Found(Work),
    /// The submitter's answer for the seal found for this work.
    Submitted(Work, bool),
}

type Observer = Option<Box<dyn Fn(Event) + Send>>;

pub(crate) fn spawn_with<S: Datasets>(
    threads: usize,
    work: watch::Receiver<Option<Work>>,
    submitter: Submitter,
    rate: LocalRate,
    store: S,
    observer: Observer,
) -> CpuMinerHandle {
    if threads == 0 {
        return CpuMinerHandle::idle();
    }
    let (shutdown, shutdown_rx) = oneshot::channel();
    let meter = Arc::new(Meter::new(rate.clone(), Instant::now()));
    let miner = Loop {
        threads,
        work,
        shutdown: shutdown_rx,
        submitter,
        store,
        meter: meter.clone(),
        observer,
        ready: None,
        waiting: None,
        prefetched: None,
    };
    let spawned = thread::Builder::new().name("cpu-miner-loop".into()).spawn(move || {
        block_on(miner.run(), || meter.tick(Instant::now()));
        rate.set(0);
    });
    match spawned {
        Ok(thread) => {
            info!(target: "etc::cpu_miner", threads, "CPU miner started");
            CpuMinerHandle { shutdown: Some(shutdown), thread: Some(thread) }
        }
        Err(err) => {
            warn!(target: "etc::cpu_miner", %err, "Cannot start the CPU miner");
            CpuMinerHandle::idle()
        }
    }
}

/// Why the loop woke.
enum Woke<T> {
    /// The work slot changed to this value.
    Work(Option<Work>),
    /// The handle is gone, or the work slot's sender.
    Shutdown,
    Done(T),
}

/// Where the loop goes next.
enum Next {
    Work(Option<Work>),
    Shutdown,
}

struct Loop<S: Datasets> {
    threads: usize,
    work: watch::Receiver<Option<Work>>,
    shutdown: oneshot::Receiver<()>,
    submitter: Submitter,
    store: S,
    meter: Arc<Meter>,
    observer: Observer,
    /// The dataset searched last, kept so works of the same epoch need no wait.
    ready: Option<(CacheEpoch, Arc<S::Dataset>)>,
    /// A wait on its own thread, kept across works of its epoch.
    waiting: Option<(CacheEpoch, DatasetReceiver<S>)>,
    /// The epoch generated ahead last.
    prefetched: Option<CacheEpoch>,
}

type DatasetReceiver<S> = oneshot::Receiver<io::Result<Arc<<S as Datasets>::Dataset>>>;

impl<S: Datasets> Loop<S> {
    async fn run(mut self) {
        let mut current = *self.work.borrow_and_update();
        loop {
            let next = match current {
                Some(work) => self.mine(work).await,
                None => self.idle(None).await,
            };
            match next {
                Next::Work(work) => current = work,
                Next::Shutdown => break,
            }
        }
    }

    /// Waits for the dataset of `work`'s epoch, searches it and submits a found seal.
    async fn mine(&mut self, work: Work) -> Next {
        let dataset = match self.dataset(work).await {
            Ok(dataset) => dataset,
            Err(next) => return next,
        };
        let stop = Arc::new(AtomicBool::new(false));
        let (found_tx, found) = oneshot::channel();
        let search = {
            let (threads, stop, meter) = (self.threads, stop.clone(), self.meter.clone());
            thread::Builder::new().name("cpu-miner-search".into()).spawn(move || {
                let lookup = SearchDataset { items: &*dataset, full_size: S::full_size(&dataset) };
                let _ = found_tx.send(search_metered(&work, lookup, threads, &stop, Some(&meter)));
            })
        };
        let search = match search {
            Ok(search) => search,
            Err(err) => {
                warn!(target: "etc::cpu_miner", %err, "Cannot start the search");
                return self.idle(Some(work)).await;
            }
        };
        self.emit(Event::Searching(work));
        let wake = self.next(Some(work), found).await;
        stop.store(true, Ordering::Relaxed);
        if search.join().is_err() {
            warn!(target: "etc::cpu_miner", "Search thread panicked");
        }
        match wake {
            Woke::Done(Ok(Some((nonce, mix_hash)))) => {
                self.emit(Event::Found(work));
                // `next` polls `submit` first, which queues the seal before new work can win: the
                // old work stays valid in the registry until it is 7 blocks behind.
                let submitter = self.submitter.clone();
                match self.next(Some(work), submitter.submit(work.seal_hash, nonce, mix_hash)).await
                {
                    Woke::Done(accepted) => self.emit(Event::Submitted(work, accepted)),
                    Woke::Work(next) => return Next::Work(next),
                    Woke::Shutdown => return Next::Shutdown,
                }
                self.idle(Some(work)).await
            }
            Woke::Done(_) => self.idle(Some(work)).await,
            Woke::Work(next) => {
                self.emit(Event::Stopped(work));
                Next::Work(next)
            }
            Woke::Shutdown => {
                self.emit(Event::Stopped(work));
                Next::Shutdown
            }
        }
    }

    /// The dataset of `work`'s epoch, waited for on its own thread so new work and shutdown are
    /// still seen. Once it is ready the next epoch's starts generating in the background.
    async fn dataset(&mut self, work: Work) -> Result<Arc<S::Dataset>, Next> {
        let epoch = self.store.epoch(work.number);
        if let Some((ready, dataset)) = &self.ready
            && *ready == epoch
        {
            return Ok(dataset.clone());
        }
        // Holding the old epoch's dataset past the store's eviction would keep two mapped.
        self.ready = None;
        let mut ready = match self.waiting.take() {
            Some((waiting, ready)) if waiting == epoch => ready,
            _ => match self.spawn_wait(epoch) {
                Ok(ready) => ready,
                Err(err) => {
                    warn!(target: "etc::cpu_miner", %err, "Cannot start waiting for the dataset");
                    return Err(self.idle(Some(work)).await);
                }
            },
        };
        match self.next(Some(work), &mut ready).await {
            Woke::Done(Ok(Ok(dataset))) => {
                self.ready = Some((epoch, dataset.clone()));
                let next = self.store.next_epoch(epoch);
                if self.prefetched != Some(next) {
                    self.prefetched = Some(next);
                    self.store.generate(next);
                }
                Ok(dataset)
            }
            Woke::Done(result) => {
                // The next work retries.
                let err =
                    result.err().map_or_else(|| "wait aborted".to_string(), |e| e.to_string());
                warn!(target: "etc::cpu_miner", epoch = epoch.epoch, %err, "No dataset to mine on");
                Err(self.idle(Some(work)).await)
            }
            Woke::Work(next) => {
                self.waiting = Some((epoch, ready));
                Err(Next::Work(next))
            }
            Woke::Shutdown => Err(Next::Shutdown),
        }
    }

    fn spawn_wait(&self, epoch: CacheEpoch) -> io::Result<DatasetReceiver<S>> {
        let (tx, rx) = oneshot::channel();
        let store = self.store.clone();
        thread::Builder::new().name(format!("cpu-miner-dataset-{}", epoch.epoch)).spawn(
            move || {
                let _ = tx.send(store.wait(epoch));
            },
        )?;
        self.emit(Event::Waiting(epoch));
        Ok(rx)
    }

    /// Waits for work other than `current`, or shutdown.
    async fn idle(&mut self, current: Option<Work>) -> Next {
        match self.next(current, pending::<()>()).await {
            Woke::Work(next) => Next::Work(next),
            Woke::Shutdown | Woke::Done(()) => Next::Shutdown,
        }
    }

    /// The first of: shutdown, `done`, or work other than `current`. `done` is polled before the
    /// work slot so a found seal or a started submission is never dropped for new work.
    async fn next<F: Future>(&mut self, current: Option<Work>, done: F) -> Woke<F::Output> {
        let mut done = pin!(done);
        loop {
            let wake = {
                let mut changed = pin!(self.work.changed());
                let shutdown = &mut self.shutdown;
                poll_fn(|cx| {
                    if Pin::new(&mut *shutdown).poll(cx).is_ready() {
                        return Poll::Ready(Woke::Shutdown);
                    }
                    if let Poll::Ready(output) = done.as_mut().poll(cx) {
                        return Poll::Ready(Woke::Done(output));
                    }
                    changed.as_mut().poll(cx).map(|changed| match changed {
                        Ok(()) => Woke::Work(None),
                        Err(_) => Woke::Shutdown,
                    })
                })
                .await
            };
            match wake {
                Woke::Work(_) => {
                    let work = *self.work.borrow_and_update();
                    // The slot may be republished with the same work.
                    if work != current {
                        return Woke::Work(work);
                    }
                }
                other => return other,
            }
        }
    }

    fn emit(&self, event: Event) {
        match event {
            Event::Waiting(epoch) => {
                info!(target: "etc::cpu_miner", epoch = epoch.epoch, "Waiting for the dataset")
            }
            Event::Searching(work) => {
                debug!(target: "etc::cpu_miner", number = work.number, seal_hash = %work.seal_hash, "Searching")
            }
            Event::Stopped(work) => {
                debug!(target: "etc::cpu_miner", number = work.number, "Search stopped")
            }
            Event::Found(work) => {
                info!(target: "etc::cpu_miner", number = work.number, "Found a seal")
            }
            Event::Submitted(work, accepted) => {
                debug!(target: "etc::cpu_miner", number = work.number, accepted, "Seal submitted")
            }
        }
        if let Some(observer) = &self.observer {
            observer(event);
        }
    }
}

/// Wakes the loop thread.
struct Unpark(Thread);

impl Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

/// Drives `future` on this thread, calling `idle` at least every [`IDLE_TICK`]. The loop's
/// futures need no runtime: only Tokio's sync channels, so the miner stays off the node's runtime.
fn block_on<F: Future>(future: F, mut idle: impl FnMut()) -> F::Output {
    let mut future = pin!(future);
    let waker = Waker::from(Arc::new(Unpark(thread::current())));
    let mut cx = Context::from_waker(&waker);
    loop {
        if let Poll::Ready(output) = future.as_mut().poll(&mut cx) {
            return output;
        }
        thread::park_timeout(IDLE_TICK);
        idle();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_consensus::Header;
    use alloy_primitives::{B256, U256};
    use etc_etchash::{dataset_size, make_cache, CacheLookup, EpochSchedule};
    use etc_mining::{submit::QueuedSolutions, work::WorkRegistry};
    use reth_ethereum_primitives::Block;
    use reth_primitives_traits::RecoveredBlock;
    use std::{
        collections::HashSet,
        future::ready,
        sync::{mpsc, Condvar, LazyLock, Mutex},
    };

    const SCHEDULE: EpochSchedule = EpochSchedule::new(None);
    const EPOCH_0: CacheEpoch = SCHEDULE.cache_epoch(0);
    const EVENT_TIMEOUT: Duration = Duration::from_secs(30);

    static CACHE: LazyLock<Vec<u8>> = LazyLock::new(|| make_cache(EPOCH_0));

    /// The epoch-0 dataset at its real size, its items derived from the cache on each read.
    #[derive(Debug)]
    struct CacheDataset;

    impl DatasetLookup for CacheDataset {
        fn item(&self, index: u32) -> [u32; 16] {
            CacheLookup(&CACHE).item(index)
        }
    }

    /// A store whose datasets are ready only once the test releases their epoch.
    #[derive(Debug, Clone, Default)]
    struct FakeStore(Arc<FakeState>);

    #[derive(Debug, Default)]
    struct FakeState {
        released: Mutex<HashSet<CacheEpoch>>,
        cond: Condvar,
        waits: Mutex<Vec<CacheEpoch>>,
        generated: Mutex<Vec<CacheEpoch>>,
    }

    impl FakeStore {
        fn release(&self, epoch: CacheEpoch) {
            self.0.released.lock().unwrap().insert(epoch);
            self.0.cond.notify_all();
        }

        fn waits(&self) -> Vec<CacheEpoch> {
            self.0.waits.lock().unwrap().clone()
        }

        fn generated(&self) -> Vec<CacheEpoch> {
            self.0.generated.lock().unwrap().clone()
        }
    }

    impl Datasets for FakeStore {
        type Dataset = CacheDataset;

        fn epoch(&self, block_number: u64) -> CacheEpoch {
            SCHEDULE.cache_epoch(block_number)
        }

        fn next_epoch(&self, epoch: CacheEpoch) -> CacheEpoch {
            SCHEDULE.cache_epoch((epoch.epoch + 1) * epoch.epoch_length)
        }

        fn wait(&self, epoch: CacheEpoch) -> io::Result<Arc<CacheDataset>> {
            self.0.waits.lock().unwrap().push(epoch);
            let released = self.0.released.lock().unwrap();
            drop(self.0.cond.wait_while(released, |r| !r.contains(&epoch)).unwrap());
            Ok(Arc::new(CacheDataset))
        }

        fn generate(&self, epoch: CacheEpoch) {
            self.0.generated.lock().unwrap().push(epoch);
        }

        fn full_size(_: &CacheDataset) -> usize {
            dataset_size(0)
        }
    }

    /// Work no nonce solves in practice: target 1.
    fn hard_work(seal: u8) -> Work {
        Work {
            seal_hash: B256::repeat_byte(seal),
            seed_hash: B256::ZERO,
            difficulty: U256::MAX,
            target: U256::from(1),
            number: 1,
        }
    }

    fn observe(events: mpsc::Sender<Event>) -> Observer {
        Some(Box::new(move |event| {
            let _ = events.send(event);
        }))
    }

    /// Keeps a template of `number` and `difficulty` in `registry` and returns its work.
    fn template_work(registry: &WorkRegistry, number: u64, difficulty: U256) -> Work {
        let header = Header { number, difficulty, gas_limit: 5000, ..Default::default() };
        let block = Block { header, body: Default::default() };
        registry.insert(Arc::new(RecoveredBlock::new_unhashed(block, vec![])))
    }

    /// Waits for the first queued solution without blocking the verifier task on this runtime.
    async fn first_solution(queued: &QueuedSolutions) -> u64 {
        let deadline = Instant::now() + Duration::from_secs(120);
        while queued.all().is_empty() {
            assert!(Instant::now() < deadline, "no solution queued");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let solutions = queued.all();
        assert_eq!(solutions.len(), 1);
        solutions[0].number
    }

    struct Miner {
        handle: CpuMinerHandle,
        work: watch::Sender<Option<Work>>,
        events: mpsc::Receiver<Event>,
    }

    impl Miner {
        fn start(store: FakeStore) -> Self {
            let (work, work_rx) = watch::channel(None);
            let (submitter, _) = Submitter::for_tests(WorkRegistry::new(SCHEDULE), false);
            let (events_tx, events) = mpsc::channel();
            let handle =
                spawn_with(2, work_rx, submitter, LocalRate::default(), store, observe(events_tx));
            Self { handle, work, events }
        }

        fn next_event(&self) -> Event {
            self.events.recv_timeout(EVENT_TIMEOUT).expect("an event")
        }
    }

    #[tokio::test]
    async fn threads_zero_starts_no_miner() {
        let dir = std::env::temp_dir().join(format!("retc-cpu-miner-{}", rand::random::<u64>()));
        let args =
            CpuMinerArgs { threads: 0, dagdir: dir.clone(), dags_in_mem: 1, dags_on_disk: 2 };
        let (work, work_rx) = watch::channel(None);
        let (submitter, _) = Submitter::for_tests(WorkRegistry::new(SCHEDULE), false);
        let rate = LocalRate::default();
        let store = DatasetStore::new(&dir, 1, 2, SCHEDULE);
        let handle = CpuMiner::spawn(&args, work_rx, submitter, rate.clone(), store);
        assert!(!handle.is_running());
        // Nobody reads the work slot and no dataset is wanted.
        assert_eq!(work.receiver_count(), 0);
        work.send_replace(Some(hard_work(1)));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(!dir.exists());
        assert_eq!(rate.get(), 0);
        handle.stop();
    }

    #[tokio::test]
    async fn a_search_stops_when_the_work_changes() {
        let store = FakeStore::default();
        store.release(EPOCH_0);
        let miner = Miner::start(store.clone());
        let (a, b) = (hard_work(1), hard_work(2));

        miner.work.send_replace(Some(a));
        assert_eq!(miner.next_event(), Event::Waiting(EPOCH_0));
        assert_eq!(miner.next_event(), Event::Searching(a));
        miner.work.send_replace(Some(b));
        assert_eq!(miner.next_event(), Event::Stopped(a));
        // The same epoch's dataset is reused without another wait.
        assert_eq!(miner.next_event(), Event::Searching(b));
        assert_eq!(store.waits(), [EPOCH_0]);

        // Republishing the same work does not restart the search.
        miner.work.send_replace(Some(b));
        assert!(miner.events.recv_timeout(Duration::from_millis(200)).is_err());

        // No work: the search stops and the miner idles.
        miner.work.send_replace(None);
        assert_eq!(miner.next_event(), Event::Stopped(b));
        miner.work.send_replace(Some(a));
        assert_eq!(miner.next_event(), Event::Searching(a));

        let Miner { handle, events, .. } = miner;
        handle.stop();
        assert_eq!(events.recv_timeout(EVENT_TIMEOUT).unwrap(), Event::Stopped(a));
        assert!(events.recv().is_err(), "the loop thread is gone");
    }

    #[tokio::test]
    async fn threads_wait_for_the_epochs_dataset() {
        let store = FakeStore::default();
        let miner = Miner::start(store.clone());
        let (a, b) = (hard_work(1), hard_work(2));

        miner.work.send_replace(Some(a));
        assert_eq!(miner.next_event(), Event::Waiting(EPOCH_0));
        assert!(miner.events.recv_timeout(Duration::from_millis(300)).is_err(), "no search yet");

        // New work of the same epoch joins the wait in flight.
        miner.work.send_replace(Some(b));
        assert!(miner.events.recv_timeout(Duration::from_millis(300)).is_err(), "no search yet");
        assert_eq!(store.waits(), [EPOCH_0]);

        store.release(EPOCH_0);
        assert_eq!(miner.next_event(), Event::Searching(b));
    }

    #[tokio::test]
    async fn the_next_epoch_is_generated_once_the_current_one_is_ready() {
        let store = FakeStore::default();
        let miner = Miner::start(store.clone());
        let epoch_1 = SCHEDULE.cache_epoch(EPOCH_0.epoch_length);

        miner.work.send_replace(Some(hard_work(1)));
        assert_eq!(miner.next_event(), Event::Waiting(EPOCH_0));
        assert!(miner.events.recv_timeout(Duration::from_millis(100)).is_err());
        assert!(store.generated().is_empty(), "nothing ahead before the current one is ready");

        store.release(EPOCH_0);
        assert_eq!(miner.next_event(), Event::Searching(hard_work(1)));
        assert_eq!(store.generated(), [epoch_1]);

        // Later work of the same epoch asks for nothing more.
        miner.work.send_replace(Some(hard_work(2)));
        assert_eq!(miner.next_event(), Event::Stopped(hard_work(1)));
        assert_eq!(miner.next_event(), Event::Searching(hard_work(2)));
        assert_eq!(store.generated(), [epoch_1]);
    }

    #[tokio::test]
    async fn a_solution_reaches_the_submitter() {
        let store = FakeStore::default();
        store.release(EPOCH_0);
        let registry = WorkRegistry::new(SCHEDULE);
        let (submitter, queued) = Submitter::for_tests(registry.clone(), false);
        let (events_tx, events) = mpsc::channel();
        let rate = LocalRate::default();
        let handle = spawn_with(
            2,
            registry.subscribe_work(),
            submitter,
            rate.clone(),
            store,
            observe(events_tx),
        );

        let work = template_work(&registry, 1, U256::from(16));
        assert_eq!(work.target, U256::from(1) << 252, "2^256 / 16");
        registry.publish_work(Some(work));
        assert_eq!(first_solution(&queued).await, 1);

        let seen: Vec<Event> = std::iter::from_fn(|| events.recv_timeout(EVENT_TIMEOUT).ok())
            .take_while(|e| !matches!(e, Event::Submitted(..)))
            .collect();
        assert_eq!(seen, [Event::Waiting(EPOCH_0), Event::Searching(work), Event::Found(work)]);
        handle.stop();
        assert_eq!(rate.get(), 0, "a stopped miner reports no rate");
    }

    #[tokio::test]
    async fn a_finished_future_wins_over_new_work() {
        let (work_tx, work) = watch::channel(None);
        let (_shutdown, shutdown) = oneshot::channel();
        let (submitter, _) = Submitter::for_tests(WorkRegistry::new(SCHEDULE), false);
        let mut miner = Loop {
            threads: 1,
            work,
            shutdown,
            submitter,
            store: FakeStore::default(),
            meter: Arc::new(Meter::new(LocalRate::default(), Instant::now())),
            observer: None,
            ready: None,
            waiting: None,
            prefetched: None,
        };
        let (a, b) = (hard_work(1), hard_work(2));
        work_tx.send_replace(Some(b));

        let woke = block_on(miner.next(Some(a), ready(7)), || {});
        assert!(matches!(woke, Woke::Done(7)), "a found seal is not dropped for new work");
        let woke = block_on(miner.next(Some(a), pending::<()>()), || {});
        assert!(matches!(woke, Woke::Work(Some(work)) if work == b));
    }

    #[tokio::test]
    async fn a_seal_found_as_the_work_changes_is_still_submitted() {
        let store = FakeStore::default();
        store.release(EPOCH_0);
        let registry = WorkRegistry::new(SCHEDULE);
        let (submitter, queued) = Submitter::for_tests(registry.clone(), false);
        let work = template_work(&registry, 1, U256::from(16));
        let newer = template_work(&registry, 2, U256::MAX);
        let (events_tx, events) = mpsc::channel();
        // New work lands between the seal being found and its submission.
        let observer: Observer = {
            let registry = registry.clone();
            Some(Box::new(move |event| {
                if event == Event::Found(work) {
                    registry.publish_work(Some(newer));
                }
                let _ = events_tx.send(event);
            }))
        };
        let handle = spawn_with(
            2,
            registry.subscribe_work(),
            submitter,
            LocalRate::default(),
            store,
            observer,
        );
        registry.publish_work(Some(work));

        assert_eq!(first_solution(&queued).await, 1);
        let seen: Vec<Event> = std::iter::from_fn(|| events.recv_timeout(EVENT_TIMEOUT).ok())
            .take_while(|e| *e != Event::Searching(newer))
            .collect();
        assert_eq!(seen, [Event::Waiting(EPOCH_0), Event::Searching(work), Event::Found(work)]);
        handle.stop();
    }
}
