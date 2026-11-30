//! The seal verifier: keeps the epoch caches and checks the proof of work of headers.

use crate::{
    cache::make_cache,
    epoch::{dataset_size, CacheEpoch, EpochSchedule, MAX_EPOCH},
    hashimoto::hashimoto_light,
    seal::{check_seal, seal_hash, SealError},
};
use alloy_consensus::Header;
use parking_lot::Mutex;
use schnellru::{ByLength, LruMap};
use std::{
    collections::HashMap,
    sync::{Arc, LazyLock},
};

/// A single-flight cache build: concurrent verifications of the same epoch wait on one build.
type Generation = LazyLock<Arc<Vec<u8>>, Box<dyn FnOnce() -> Arc<Vec<u8>> + Send>>;

/// Verifies Etchash seals over an LRU of `max_caches` epoch caches, each built once even under
/// concurrency. [`Self::cache`] and [`Self::verify_seal`] can wait seconds for a build: call them
/// from a blocking thread.
#[derive(Debug)]
pub struct EtchashVerifier {
    schedule: EpochSchedule,
    /// The cached epochs, the least recently used evicted first. Each lock is held for a few map
    /// operations, never while a cache is generated.
    caches: Mutex<LruMap<CacheEpoch, Arc<Vec<u8>>, ByLength>>,
    /// Cache generations in progress, one per epoch. Lock order: `caches`, then `inflight`.
    inflight: Mutex<HashMap<CacheEpoch, Arc<Generation>>>,
    /// Cache builder, injectable so tests can exercise the LRU with tiny caches.
    generator: fn(CacheEpoch) -> Vec<u8>,
}

impl EtchashVerifier {
    /// Creates a verifier for `schedule` that keeps at most `max_caches` epoch caches.
    pub fn new(schedule: EpochSchedule, max_caches: usize) -> Self {
        Self::with_generator(schedule, max_caches, make_cache)
    }

    /// Creates a verifier that builds caches with `generator` instead of the real Etchash
    /// generation.
    fn with_generator(
        schedule: EpochSchedule,
        max_caches: usize,
        generator: fn(CacheEpoch) -> Vec<u8>,
    ) -> Self {
        Self {
            schedule,
            caches: Mutex::new(LruMap::new(ByLength::new(
                u32::try_from(max_caches.max(1)).unwrap_or(u32::MAX),
            ))),
            inflight: Mutex::new(HashMap::new()),
            generator,
        }
    }

    /// Returns the epoch schedule.
    pub const fn schedule(&self) -> &EpochSchedule {
        &self.schedule
    }

    /// Returns the verification cache for `block_number`, generating it if needed; concurrent
    /// callers for one epoch share one generation, which runs outside every lock. Blocks for
    /// seconds on a miss: call it from a blocking thread.
    pub fn cache(&self, block_number: u64) -> Arc<Vec<u8>> {
        let key = self.schedule.cache_epoch(block_number);
        if let Some(cache) = self.lookup(key) {
            return cache;
        }
        let generator = self.generator;
        let generation = {
            let mut inflight = self.inflight.lock();
            inflight
                .entry(key)
                .or_insert_with(|| {
                    let init: Box<dyn FnOnce() -> Arc<Vec<u8>> + Send> =
                        Box::new(move || Arc::new(generator(key)));
                    Arc::new(LazyLock::new(init))
                })
                .clone()
        };
        let cache = (*generation).clone();
        let mut caches = self.caches.lock();
        // A cache another thread inserted meanwhile is returned without being promoted.
        if let Some(existing) = caches.peek(&key) {
            return existing.clone();
        }
        caches.insert(key, cache.clone());
        // Drop the in-flight entry so a later eviction can regenerate the cache.
        self.inflight.lock().remove(&key);
        cache
    }

    fn lookup(&self, key: CacheEpoch) -> Option<Arc<Vec<u8>>> {
        self.caches.lock().get(&key).cloned()
    }

    /// Verifies the proof of work of `header` (light verification). Blocks: about a millisecond
    /// with the cache, seconds without; call it from a blocking thread.
    pub fn verify_seal(&self, header: &Header) -> Result<(), SealError> {
        if header.difficulty.is_zero() {
            return Err(SealError::ZeroDifficulty);
        }
        if self.schedule.epoch(header.number) > MAX_EPOCH {
            return Err(SealError::EpochOutOfRange);
        }
        let cache = self.cache(header.number);
        let full_size = dataset_size(self.schedule.epoch(header.number));
        let nonce = u64::from_be_bytes(header.nonce.0);
        let (mix_hash, result) = hashimoto_light(seal_hash(header), nonce, full_size, &cache);
        check_seal(header, mix_hash, result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        cache::generate_cache,
        epoch::seed_hash,
        seal::difficulty_to_target,
        test_vectors::{etc_block_1, etc_block_11700000, CLASSIC, ETHASH},
    };
    use alloy_primitives::{hex, B64, U256};
    use std::assert_matches;

    #[test]
    fn verifies_etc_mainnet_block_1() {
        // Generates the 16 MiB epoch 0 cache; a few seconds with optimisations.
        let verifier = EtchashVerifier::new(CLASSIC, 1);
        let header = etc_block_1();
        verifier.verify_seal(&header).unwrap();

        let mut bad_nonce = header.clone();
        bad_nonce.nonce = B64::from(hex!("539bd4979fef1ec5"));
        assert_matches!(verifier.verify_seal(&bad_nonce), Err(SealError::MixHashMismatch { .. }));

        // The difficulty is part of the seal hash, so raising it changes the mix hash as well;
        // check the target comparison directly against the real mix result instead.
        let (_, result) = hashimoto_light(
            seal_hash(&header),
            u64::from_be_bytes(header.nonce.0),
            dataset_size(0),
            &verifier.cache(1),
        );
        let result = U256::from_be_bytes(result.0);
        assert!(result <= difficulty_to_target(header.difficulty));
        assert!(result > difficulty_to_target(U256::MAX >> 8));
        let mut too_hard = header;
        too_hard.difficulty = U256::MAX >> 8;
        assert_matches!(verifier.verify_seal(&too_hard), Err(SealError::MixHashMismatch { .. }));
        assert_matches!(verifier.verify_seal(&Header::default()), Err(SealError::ZeroDifficulty));
    }

    #[test]
    fn verifies_the_first_etchash_block() {
        let verifier = EtchashVerifier::new(CLASSIC, 1);
        verifier.verify_seal(&etc_block_11700000()).unwrap();
        // The same header fails against a plain ethash schedule because the seed differs.
        let ethash = EtchashVerifier::new(ETHASH, 1);
        assert_matches!(
            ethash.verify_seal(&etc_block_11700000()),
            Err(SealError::MixHashMismatch { .. })
        );
    }

    #[test]
    fn seal_check_rejects_an_unreachable_epoch_before_allocating() {
        let verifier = EtchashVerifier::new(CLASSIC, 1);
        let mut header = etc_block_1();
        header.number = u64::MAX;
        assert_matches!(verifier.verify_seal(&header), Err(SealError::EpochOutOfRange));
    }

    #[test]
    fn a_valid_mix_over_the_target_is_refused_as_difficulty_not_met() {
        // A 1 KiB cache keeps this fast; the seal check does not care how big the cache is.
        let verifier = EtchashVerifier::with_generator(ETHASH, 1, |key| {
            generate_cache(1024, seed_hash(key.epoch, key.epoch_length))
        });
        let full_size = dataset_size(0);
        let seal = |difficulty: U256| {
            let mut header = Header { number: 1, difficulty, ..Default::default() };
            header.nonce = B64::from(5u64.to_be_bytes());
            let (mix, result) =
                hashimoto_light(seal_hash(&header), 5, full_size, &verifier.cache(1));
            header.mix_hash = mix;
            (header, U256::from_be_bytes(result.0))
        };

        // At the largest difficulty the target is 1, which this result misses by far.
        let (header, result) = seal(U256::MAX);
        assert_eq!(
            verifier.verify_seal(&header),
            Err(SealError::DifficultyNotMet { target: U256::from(1), result })
        );
        // The same nonce passes at difficulty 1, where every result is below the target.
        let (header, _) = seal(U256::from(1));
        assert_eq!(verifier.verify_seal(&header), Ok(()));
    }

    #[test]
    fn cache_lru_keeps_the_most_recent_epochs() {
        fn tiny(key: CacheEpoch) -> Vec<u8> {
            vec![key.epoch as u8; 8]
        }
        let verifier = EtchashVerifier::with_generator(ETHASH, 2, tiny);
        let epoch = |n: u64| CacheEpoch { epoch: n, epoch_length: 30_000 };

        // Fill three epochs; with two slots only the two most recent survive, and the oldest
        // was evicted.
        verifier.cache(0);
        verifier.cache(30_000);
        verifier.cache(60_000);
        assert_eq!(
            verifier.caches.lock().iter().map(|(k, _)| *k).collect::<Vec<_>>(),
            [epoch(2), epoch(1)]
        );
        assert!(verifier.lookup(epoch(0)).is_none());

        // Touching epoch 1 makes it most-recent, so a new epoch 3 evicts epoch 2, not 1.
        verifier.cache(30_000);
        verifier.cache(90_000);
        assert_eq!(
            verifier.caches.lock().iter().map(|(k, _)| *k).collect::<Vec<_>>(),
            [epoch(3), epoch(1)]
        );

        // A repeated miss and a hit return the same allocation.
        let a = verifier.cache(0);
        let b = verifier.cache(0);
        assert!(Arc::ptr_eq(&a, &b));
    }
}
