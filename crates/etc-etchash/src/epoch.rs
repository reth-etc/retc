//! Etchash epochs: the block-to-epoch schedule (with the ECIP-1099 epoch length), seed hashes
//! and the cache and dataset sizes of an epoch.

use crate::hashimoto::{HASH_BYTES, MIX_BYTES};
use alloy_primitives::{keccak256, B256};
use etc_chainspec::{ETCHASH_EPOCH_LENGTH, ETHASH_EPOCH_LENGTH};

/// Initial cache size in bytes.
const CACHE_INIT_BYTES: u64 = 1 << 24;
/// Cache growth per epoch in bytes.
const CACHE_GROWTH_BYTES: u64 = 1 << 17;
/// Initial dataset size in bytes.
const DATASET_INIT_BYTES: u64 = 1 << 30;
/// Dataset growth per epoch in bytes.
const DATASET_GROWTH_BYTES: u64 = 1 << 23;

/// The highest epoch the verifier accepts. A header above it is rejected before any cache or seed
/// is derived, so a peer-chosen number cannot overflow the size arithmetic or force a huge
/// allocation; the largest cache is 278,921,152 bytes (`cache_size(2000)`, ~266 MiB).
pub(crate) const MAX_EPOCH: u64 = 2_000;

/// Maps block numbers to Etchash epochs for one network.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EpochSchedule {
    /// Block from which the epoch length is 60,000 (ECIP-1099), if scheduled.
    ecip1099_block: Option<u64>,
}

/// Identifies one verification cache: the same epoch number means a different cache before and
/// after the ECIP-1099 transition, so the epoch length is part of the key.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CacheEpoch {
    /// Epoch number.
    pub epoch: u64,
    /// Epoch length the epoch number is relative to.
    pub epoch_length: u64,
}

impl EpochSchedule {
    /// Creates a schedule with the given ECIP-1099 activation block; `None` is plain ethash.
    pub const fn new(ecip1099_block: Option<u64>) -> Self {
        Self { ecip1099_block }
    }

    /// Epoch length in blocks for `block_number`.
    pub const fn epoch_length(&self, block_number: u64) -> u64 {
        match self.ecip1099_block {
            Some(activation) if block_number >= activation => ETCHASH_EPOCH_LENGTH,
            _ => ETHASH_EPOCH_LENGTH,
        }
    }

    /// Epoch number for `block_number`.
    pub const fn epoch(&self, block_number: u64) -> u64 {
        block_number / self.epoch_length(block_number)
    }

    /// Cache identifier for `block_number`.
    pub const fn cache_epoch(&self, block_number: u64) -> CacheEpoch {
        let epoch_length = self.epoch_length(block_number);
        CacheEpoch { epoch: block_number / epoch_length, epoch_length }
    }

    /// Seed hash for the epoch of `block_number`, as returned by `eth_getWork`.
    pub fn seed_hash(&self, block_number: u64) -> B256 {
        let CacheEpoch { epoch, epoch_length } = self.cache_epoch(block_number);
        seed_hash(epoch, epoch_length)
    }
}

/// Seed hash of an epoch: keccak256 iterated `(epoch * epoch_length + 1) / 30_000` times over the
/// zero hash, so the seed for 60,000-block epoch `e` equals the one for 30,000-block epoch `2e`.
pub fn seed_hash(epoch: u64, epoch_length: u64) -> B256 {
    let block = epoch * epoch_length + 1;
    let mut seed = B256::ZERO;
    for _ in 0..block / ETHASH_EPOCH_LENGTH {
        seed = keccak256(seed);
    }
    seed
}

/// Returns `true` if `n` is prime, by trial division (the quotients are at most a few million).
const fn is_prime(n: u64) -> bool {
    if n < 2 {
        return false;
    }
    if n < 4 {
        return true;
    }
    if n.is_multiple_of(2) {
        return false;
    }
    let mut i = 3;
    while i * i <= n {
        if n.is_multiple_of(i) {
            return false;
        }
        i += 2;
    }
    true
}

/// Verification cache size in bytes for `epoch`: the largest `64 * prime` below the linear
/// growth threshold.
pub const fn cache_size(epoch: u64) -> usize {
    let mut size = CACHE_INIT_BYTES + CACHE_GROWTH_BYTES * epoch - HASH_BYTES as u64;
    while !is_prime(size / HASH_BYTES as u64) {
        size -= 2 * HASH_BYTES as u64;
    }
    size as usize
}

/// Full dataset size in bytes for `epoch`: the largest `128 * prime` below the linear growth
/// threshold.
pub const fn dataset_size(epoch: u64) -> usize {
    let mut size = DATASET_INIT_BYTES + DATASET_GROWTH_BYTES * epoch - MIX_BYTES as u64;
    while !is_prime(size / MIX_BYTES as u64) {
        size -= 2 * MIX_BYTES as u64;
    }
    size as usize
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_vectors::{CLASSIC, ETHASH, MORDOR};

    #[test]
    fn epoch_schedule() {
        assert_eq!(CLASSIC.epoch_length(11_699_999), 30_000);
        assert_eq!(CLASSIC.epoch_length(11_700_000), 60_000);
        assert_eq!(CLASSIC.epoch(11_699_999), 389);
        assert_eq!(CLASSIC.epoch(11_700_000), 195);
        assert_eq!(CLASSIC.epoch(24_052_499), 400);
        assert_eq!(MORDOR.epoch_length(2_519_999), 30_000);
        assert_eq!(MORDOR.epoch_length(2_520_000), 60_000);
        assert_eq!(MORDOR.epoch(2_520_000), 42);
        assert_eq!(ETHASH.epoch(120_000), 4);
        assert_eq!(CLASSIC.epoch(0), 0);
        assert_eq!(CLASSIC.epoch(29_999), 0);
        assert_eq!(CLASSIC.epoch(30_000), 1);
    }

    #[test]
    fn seed_hash_is_shared_across_the_transition() {
        assert_eq!(seed_hash(0, ETHASH_EPOCH_LENGTH), B256::ZERO);
        assert_eq!(seed_hash(1, ETHASH_EPOCH_LENGTH), keccak256(B256::ZERO));
        // DAG epoch 195 at the transition uses seed epoch 390.
        assert_eq!(seed_hash(195, ETCHASH_EPOCH_LENGTH), seed_hash(390, ETHASH_EPOCH_LENGTH));
        assert_eq!(CLASSIC.seed_hash(11_700_000), seed_hash(390, ETHASH_EPOCH_LENGTH));
        assert_eq!(CLASSIC.seed_hash(11_699_999), seed_hash(389, ETHASH_EPOCH_LENGTH));
        assert_ne!(seed_hash(195, ETCHASH_EPOCH_LENGTH), seed_hash(195, ETHASH_EPOCH_LENGTH));
    }

    #[test]
    fn sizes_match_the_reference_lookup_tables() {
        for (epoch, size) in
            [(0, 16_776_896), (1, 16_907_456), (2, 17_039_296), (3, 17_170_112), (4, 17_301_056)]
        {
            assert_eq!(cache_size(epoch), size, "cache size of epoch {epoch}");
        }
        assert_eq!(cache_size(195), 42_334_912);
        assert_eq!(cache_size(389), 67_763_776);
        for (epoch, size) in [(0, 1_073_739_904), (1, 1_082_130_304), (2, 1_090_514_816)] {
            assert_eq!(dataset_size(epoch), size, "dataset size of epoch {epoch}");
        }
        assert_eq!(dataset_size(195), 2_709_518_464);
        assert_eq!(dataset_size(389), 4_336_909_184);
    }
}
