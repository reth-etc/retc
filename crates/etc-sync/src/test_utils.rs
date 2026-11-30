//! Helpers only the unit tests of this crate use; the ones shared with the lower crates are in
//! `etc_engine::test_utils` and `etc_consensus::test_utils`.

use alloy_primitives::U256;
use reth_primitives_traits::SealedHeader;

/// Block time that raises the difficulty by `parent / 2048` per block under the Mordor rules.
pub(crate) const FAST_BLOCK_TIME: u64 = 8;

/// The sum of the difficulties of `headers`: their total difficulty when they start at a
/// genesis block, or what they add to their parent's.
pub(crate) fn total_difficulty(headers: &[SealedHeader]) -> U256 {
    headers.iter().map(|header| header.difficulty).sum()
}
