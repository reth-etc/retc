//! The nonce search: plain OS threads, each hashing interleaved lanes over the full dataset from
//! its own random starting nonce until a result meets the work's target or the search is stopped.

use crate::meter::Meter;
use alloy_primitives::{B256, B64, U256};
use etc_etchash::{hashimoto_full_lanes, DatasetLookup};
use etc_mining::work::Work;
use std::{
    sync::{
        atomic::{AtomicBool, Ordering},
        mpsc, Mutex,
    },
    time::{Duration, Instant},
};

/// Nonces each thread hashes in lockstep.
pub const LANES: usize = 8;

/// Hashes a thread counts before adding them to the meter, to keep the shared counter cold.
const MARK_EVERY: u64 = 1 << 12;

/// How often the calling thread ticks the meter while the search runs.
const TICK_POLL: Duration = Duration::from_secs(1);

/// The dataset a search reads: its items and its size in bytes (the `full_size` of hashimoto).
#[derive(Debug)]
pub struct SearchDataset<'a, D: ?Sized> {
    /// Dataset items.
    pub items: &'a D,
    /// Dataset size in bytes.
    pub full_size: usize,
}

impl<D: ?Sized> Clone for SearchDataset<'_, D> {
    fn clone(&self) -> Self {
        *self
    }
}

impl<D: ?Sized> Copy for SearchDataset<'_, D> {}

/// Searches for a nonce like `search`, counting the hashes into `meter` and ticking it while
/// the search runs.
pub fn search_metered<D>(
    work: &Work,
    lookup: SearchDataset<'_, D>,
    threads: usize,
    stop: &AtomicBool,
    meter: Option<&Meter>,
) -> Option<(B64, B256)>
where
    D: DatasetLookup + Sync + ?Sized,
{
    let starts = start_nonces(threads.max(1), rand::random());
    search_from(work, lookup, &starts, stop, meter)
}

/// One start per thread: a random base and `threads` evenly spaced offsets from it (wrapping),
/// so the threads' nonce ranges never overlap.
pub(crate) fn start_nonces(threads: usize, base: u64) -> Vec<u64> {
    let stride = u64::MAX / threads as u64;
    (0..threads as u64).map(|i| base.wrapping_add(i * stride)).collect()
}

/// The search with one thread per entry of `starts`.
pub(crate) fn search_from<D>(
    work: &Work,
    lookup: SearchDataset<'_, D>,
    starts: &[u64],
    stop: &AtomicBool,
    meter: Option<&Meter>,
) -> Option<(B64, B256)>
where
    D: DatasetLookup + Sync + ?Sized,
{
    let found = AtomicBool::new(false);
    let winner = Mutex::new(None);
    std::thread::scope(|scope| {
        // Each worker holds a sender; the channel disconnects once every worker has returned.
        let (done_tx, done_rx) = mpsc::channel::<()>();
        for &start in starts {
            let (found, winner, done_tx) = (&found, &winner, done_tx.clone());
            std::thread::Builder::new()
                .name("cpu-miner".into())
                .spawn_scoped(scope, move || {
                    let _done = done_tx;
                    worker(work, lookup, start, stop, found, winner, meter);
                })
                .expect("spawn a search thread");
        }
        drop(done_tx);
        while done_rx.recv_timeout(TICK_POLL) == Err(mpsc::RecvTimeoutError::Timeout) {
            if let Some(meter) = meter {
                meter.tick(Instant::now());
            }
        }
    });
    let (nonce, mix) = winner.into_inner().unwrap_or_else(|e| e.into_inner())?;
    Some((B64::from(u64::to_be_bytes(nonce)), mix))
}

fn worker<D>(
    work: &Work,
    lookup: SearchDataset<'_, D>,
    start: u64,
    stop: &AtomicBool,
    found: &AtomicBool,
    winner: &Mutex<Option<(u64, B256)>>,
    meter: Option<&Meter>,
) where
    D: DatasetLookup + Sync + ?Sized,
{
    let mut nonce = start;
    let mut hashes = 0u64;
    while !stop.load(Ordering::Relaxed) && !found.load(Ordering::Relaxed) {
        let outs =
            hashimoto_full_lanes::<LANES, D>(work.seal_hash, nonce, lookup.full_size, lookup.items);
        hashes += LANES as u64;
        // The result is a big-endian 256-bit number, at most the target to be a seal.
        if let Some(lane) = outs.iter().position(|(_, r)| U256::from_be_bytes(r.0) <= work.target) {
            found.store(true, Ordering::Relaxed);
            let mut winner = winner.lock().unwrap_or_else(|e| e.into_inner());
            winner.get_or_insert((nonce.wrapping_add(lane as u64), outs[lane].0));
            break;
        }
        nonce = nonce.wrapping_add(LANES as u64);
        if hashes >= MARK_EVERY {
            meter.inspect(|m| m.mark(hashes));
            hashes = 0;
        }
    }
    meter.inspect(|m| m.mark(hashes));
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::meter::TICK;
    use alloy_primitives::b256;
    use etc_etchash::{
        dataset_size, difficulty_to_target, hashimoto_full, hashimoto_light, make_cache,
        CacheLookup, EpochSchedule,
    };
    use etc_mining::hashrate::LocalRate;
    use std::sync::{Arc, LazyLock};

    /// Searches for a nonce of `work` on `threads` threads (at least one) and returns the first
    /// `(nonce, mix_hash)` found, or `None` once `stop` is set. Blocks the calling thread.
    fn search<D>(
        work: &Work,
        lookup: SearchDataset<'_, D>,
        threads: usize,
        stop: &AtomicBool,
    ) -> Option<(B64, B256)>
    where
        D: DatasetLookup + Sync + ?Sized,
    {
        search_metered(work, lookup, threads, stop, None)
    }

    /// Items of the epoch-0 dataset prefix the tests search over: 8,192 items, 512 KiB.
    const PREFIX_ITEMS: usize = 1 << 13;

    static CACHE: LazyLock<Vec<u8>> =
        LazyLock::new(|| make_cache(EpochSchedule::new(None).cache_epoch(0)));

    static PREFIX: LazyLock<Vec<[u32; 16]>> = LazyLock::new(|| {
        let lookup = CacheLookup(&CACHE);
        (0..PREFIX_ITEMS as u32).map(|i| lookup.item(i)).collect()
    });

    fn prefix() -> SearchDataset<'static, [[u32; 16]]> {
        SearchDataset { items: PREFIX.as_slice(), full_size: PREFIX_ITEMS * 64 }
    }

    fn work(difficulty: u64) -> Work {
        let difficulty = U256::from(difficulty);
        Work {
            seal_hash: b256!("0xc9149cc0386e689d789a1c2f3d5d169a61a6218ed30e74414dc736e442ef3d1f"),
            seed_hash: B256::ZERO,
            difficulty,
            target: difficulty_to_target(difficulty),
            number: 1,
        }
    }

    fn result_value(result: B256) -> U256 {
        U256::from_be_bytes(result.0)
    }

    fn with_target(mut work: Work, target: U256) -> Work {
        work.target = target;
        work
    }

    /// The first nonce from `start` (wrapping) whose light-hash result meets the target.
    fn first_seal(work: &Work, lookup: SearchDataset<'_, [[u32; 16]]>, start: u64) -> u64 {
        (0u64..)
            .map(|i| start.wrapping_add(i))
            .find(|&n| {
                let (_, result) = hashimoto_light(work.seal_hash, n, lookup.full_size, &CACHE);
                result_value(result) <= work.target
            })
            .unwrap()
    }

    #[test]
    fn search_finds_a_seal_at_difficulty_16_over_an_in_memory_prefix() {
        let work = work(16);
        let lookup = prefix();
        let (nonce, mix) = search(&work, lookup, 4, &AtomicBool::new(false)).expect("a seal");
        let nonce = u64::from_be_bytes(nonce.0);

        // The light hash over the cache, not the lanes over the prefix, checks the seal.
        let (light_mix, result) = hashimoto_light(work.seal_hash, nonce, lookup.full_size, &CACHE);
        assert_eq!(mix, light_mix);
        assert!(result_value(result) <= work.target);
        assert_eq!(hashimoto_full(work.seal_hash, nonce, lookup.full_size, lookup.items).1, result);
    }

    #[test]
    fn search_seals_at_the_real_epoch_0_size_over_cache_lookups() {
        let work = work(16);
        let items = CacheLookup(&CACHE);
        let lookup = SearchDataset { items: &items, full_size: dataset_size(0) };
        let (nonce, mix) = search(&work, lookup, 2, &AtomicBool::new(false)).expect("a seal");
        let (light_mix, result) =
            hashimoto_light(work.seal_hash, u64::from_be_bytes(nonce.0), dataset_size(0), &CACHE);
        assert_eq!(mix, light_mix);
        assert!(result_value(result) <= work.target);
    }

    #[test]
    fn the_found_nonce_is_the_first_seal_from_the_start() {
        let work = work(16);
        let lookup = prefix();
        // Starts near the wrap so the lane nonces cross from u64::MAX to 0.
        let start = u64::MAX - 2;
        let expected = first_seal(&work, lookup, start);
        let (nonce, _) =
            search_from(&work, lookup, &[start], &AtomicBool::new(false), None).expect("a seal");
        assert_eq!(u64::from_be_bytes(nonce.0), expected);
    }

    #[test]
    fn search_stops_when_asked() {
        // Target 1: no result meets it in practice, so only `stop` ends the search.
        let work = with_target(work(u64::MAX), U256::from(1));
        let lookup = prefix();

        let stop = AtomicBool::new(true);
        assert_eq!(search(&work, lookup, 2, &stop), None);

        let stop = Arc::new(AtomicBool::new(false));
        let setter = {
            let stop = stop.clone();
            std::thread::spawn(move || {
                std::thread::sleep(Duration::from_millis(200));
                stop.store(true, Ordering::Relaxed);
            })
        };
        let started = Instant::now();
        assert_eq!(search(&work, lookup, 3, &stop), None);
        let elapsed = started.elapsed();
        setter.join().unwrap();
        assert!(elapsed >= Duration::from_millis(200), "returned before stop: {elapsed:?}");
        assert!(elapsed < Duration::from_secs(5), "slow to stop: {elapsed:?}");
    }

    #[test]
    fn threads_start_at_different_nonces() {
        let starts = start_nonces(4, u64::MAX - 1);
        let stride = u64::MAX / 4;
        assert_eq!(
            starts,
            [u64::MAX - 1, stride - 2, 2 * stride - 2, 3 * stride - 2],
            "evenly spaced, wrapping past u64::MAX"
        );
        assert_eq!(start_nonces(1, 7), [7]);

        // Each thread searches from its own start: with two starts the seal is the first one
        // after either of them, and the two differ.
        let work = work(16);
        let lookup = prefix();
        let starts = start_nonces(2, 1_000);
        let candidates =
            [first_seal(&work, lookup, starts[0]), first_seal(&work, lookup, starts[1])];
        assert_ne!(candidates[0], candidates[1]);
        let (nonce, _) =
            search_from(&work, lookup, &starts, &AtomicBool::new(false), None).expect("a seal");
        assert!(candidates.contains(&u64::from_be_bytes(nonce.0)), "{nonce} not in {candidates:?}");
    }

    #[test]
    fn the_search_counts_its_hashes_in_the_meter() {
        // One thread from a known start hashes whole lane batches up to the one holding the
        // first seal, so the count is exact.
        let work = work(16);
        let lookup = prefix();
        let begin = 12_345u64;
        let seal = first_seal(&work, lookup, begin);
        let batches = seal.wrapping_sub(begin) / LANES as u64 + 1;
        let local = LocalRate::default();
        let start = Instant::now();
        let meter = Meter::new(local.clone(), start);

        let found = search_from(&work, lookup, &[begin], &AtomicBool::new(false), Some(&meter));
        assert_eq!(found.map(|(nonce, _)| u64::from_be_bytes(nonce.0)), Some(seal));
        meter.tick(start + TICK);
        let hashes = batches * LANES as u64;
        assert_eq!((meter.rate() * TICK.as_secs_f64()).round() as u64, hashes);
        assert_eq!(local.get(), (hashes as f64 / TICK.as_secs_f64()).round() as u64);
    }

    #[test]
    fn a_seal_needs_a_result_at_most_the_target() {
        let lookup = prefix();
        let base = work(16);
        let (_, result) = hashimoto_full(base.seal_hash, 0, lookup.full_size, lookup.items);
        let value = result_value(result);
        let stop = AtomicBool::new(false);

        // A target equal to nonce 0's result accepts it.
        let at = with_target(base, value);
        let (nonce, _) = search_from(&at, lookup, &[0], &stop, None).unwrap();
        assert_eq!(u64::from_be_bytes(nonce.0), 0);

        // One below rejects it; the seal is the next nonce whose big-endian result fits.
        let below = with_target(base, value - U256::from(1));
        let (nonce, _) = search_from(&below, lookup, &[0], &stop, None).unwrap();
        assert_eq!(u64::from_be_bytes(nonce.0), first_seal(&below, lookup, 0));
        assert_ne!(u64::from_be_bytes(nonce.0), 0);
    }
}
