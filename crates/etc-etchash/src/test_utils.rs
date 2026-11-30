//! A light-hash solver for tests: finds a seal for a header at a small difficulty.

use crate::{
    dataset_size, hashimoto_light, make_cache, meets_target, seal_hash, CacheEpoch, EpochSchedule,
};
use alloy_consensus::Header;
use alloy_primitives::{B256, B64, U256};
use parking_lot::Mutex;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, LazyLock,
    },
};

/// Epoch caches built by earlier calls, so repeated solves in one test process build each once.
static CACHES: LazyLock<Mutex<HashMap<CacheEpoch, Arc<Vec<u8>>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn cache_for(key: CacheEpoch) -> Arc<Vec<u8>> {
    // Held across the build so concurrent callers do not build the same cache twice.
    CACHES.lock().entry(key).or_insert_with(|| Arc::new(make_cache(key))).clone()
}

/// Searches nonces for `header` on `threads` threads (at least one) with the light hash and
/// returns the first `(nonce, mix_hash)` that meets the header's difficulty. Blocks; the work
/// grows linearly with the difficulty, so use it with difficulties of a few dozen at most.
pub fn solve(header: &Header, schedule: &EpochSchedule, threads: usize) -> (B64, B256) {
    let cache = cache_for(schedule.cache_epoch(header.number));
    let full_size = dataset_size(schedule.epoch(header.number));
    let seal = seal_hash(header);
    let difficulty = header.difficulty;
    let found = AtomicBool::new(false);
    let winner: Mutex<Option<(u64, B256)>> = Mutex::new(None);
    std::thread::scope(|scope| {
        for thread in 0..threads.max(1) {
            let (cache, found, winner) = (&cache, &found, &winner);
            scope.spawn(move || {
                // Disjoint nonce ranges per thread.
                let mut nonce = (thread as u64) << 48;
                while !found.load(Ordering::Relaxed) {
                    let (mix, result) = hashimoto_light(seal, nonce, full_size, cache);
                    if meets_target(U256::from_be_bytes(result.0), difficulty) {
                        found.store(true, Ordering::Relaxed);
                        winner.lock().get_or_insert((nonce, mix));
                        return;
                    }
                    nonce = nonce.wrapping_add(1);
                }
            });
        }
    });
    let (nonce, mix) = winner.into_inner().expect("a solver thread found a seal");
    (B64::from(nonce.to_be_bytes()), mix)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::EtchashVerifier;

    fn header() -> Header {
        Header { number: 1, difficulty: U256::from(16), gas_limit: 5000, ..Default::default() }
    }

    fn assert_verifies(threads: usize) {
        let schedule = EpochSchedule::new(Some(11_700_000));
        let mut header = header();
        let (nonce, mix) = solve(&header, &schedule, threads);
        header.nonce = nonce;
        header.mix_hash = mix;
        EtchashVerifier::new(schedule, 1).verify_seal(&header).unwrap();
    }

    #[test]
    fn solver_finds_a_seal_at_difficulty_16_that_the_verifier_accepts() {
        assert_verifies(2);
    }

    #[test]
    fn solver_is_deterministic_in_its_result_validity_across_thread_counts() {
        assert_verifies(1);
        assert_verifies(4);
    }
}
