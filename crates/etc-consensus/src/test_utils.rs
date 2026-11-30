//! Helpers for the tests of the crates above this one (feature `test-utils`): consensus rules
//! without seal checks, required blocks as the three sources give them, and chains that pass the
//! Mordor header rules.

use crate::{
    difficulty::{calculate_difficulty, DifficultyParams, DEFAULT_MINIMUM_DIFFICULTY},
    EtcConsensus, RequiredBlocks, SealCheckPolicy,
};
use alloy_consensus::{Header, EMPTY_OMMER_ROOT_HASH, EMPTY_ROOT_HASH};
use alloy_primitives::{B256, U256};
use etc_chainspec::{EtcChainSpec, MORDOR};
use reth_primitives_traits::SealedHeader;
use std::sync::Arc;

/// Block time that keeps the difficulty constant under the Mordor rules: EIP-100 adjusts by
/// `1 - dt / 9` and there is no bomb, so 9 to 17 seconds change nothing.
pub const STEADY_BLOCK_TIME: u64 = 13;

/// The Mordor consensus rules without seal checks, for blocks built in tests, requiring nothing
/// (not Mordor's own pins and checkpoint either, so that a driver built over it has no required
/// block unless a test gives it some).
pub fn test_consensus() -> Arc<EtcConsensus<EtcChainSpec>> {
    consensus_requiring(RequiredBlocks::none())
}

/// Like [`test_consensus`], requiring `required` (the set the node's consensus and driver share).
pub fn consensus_requiring(required: RequiredBlocks) -> Arc<EtcConsensus<EtcChainSpec>> {
    Arc::new(
        EtcConsensus::with_required(MORDOR.clone(), required)
            .with_seal_policy(SealCheckPolicy::Sampled { interval: u64::MAX, full_from: u64::MAX }),
    )
}

/// Where a required block of a test comes from: the three sources of the one set.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Source {
    /// A pin of the chain spec.
    Pin,
    /// The checkpoint built into the release.
    Checkpoint,
    /// The operator's `--required-block-hashes`.
    Operator,
}

/// The three sources, for a test that runs for each.
pub const SOURCES: [Source; 3] = [Source::Pin, Source::Checkpoint, Source::Operator];

impl Source {
    /// The required blocks `pairs` as `source` gives them, assembled as `retc node` assembles the
    /// set (`RequiredBlocks::from_sources` over a chain spec of Mordor's rules whose only
    /// requirement is this). The checkpoint is a single block: at most one pair.
    pub fn require(self, pairs: &[(u64, B256)]) -> RequiredBlocks {
        let mut spec = (**MORDOR).clone();
        spec.params.required_block_hashes = Default::default();
        spec.params.checkpoint = None;
        spec.params.checkpoint_ladder = Vec::new();
        let mut operator = Vec::new();
        match self {
            Self::Pin => spec.params.required_block_hashes = pairs.iter().copied().collect(),
            Self::Checkpoint => {
                assert!(pairs.len() <= 1, "the checkpoint is one block");
                spec.params.checkpoint = pairs.first().copied();
            }
            Self::Operator => {
                operator = pairs
                    .iter()
                    .map(|&(number, hash)| alloy_eips::BlockNumHash::new(number, hash))
                    .collect();
            }
        }
        RequiredBlocks::from_sources(&spec, false, operator).unwrap().0
    }

    /// [`test_consensus`] requiring `pairs` through this source ([`Self::require`]).
    pub fn consensus(self, pairs: &[(u64, B256)]) -> Arc<EtcConsensus<EtcChainSpec>> {
        consensus_requiring(self.require(pairs))
    }
}

/// A chain of `count` headers above `parent` that pass the Mordor header rules apart from the
/// seal, `block_time` seconds apart, so the checks of `FullBlockClient` accept them. The headers
/// are those of empty blocks; `salt` distinguishes competing chains.
pub fn valid_chain(
    parent: Option<&SealedHeader>,
    count: usize,
    block_time: u64,
    salt: u64,
) -> Vec<SealedHeader> {
    let params = DifficultyParams::from_chain_spec(&**MORDOR);
    let mut headers = Vec::with_capacity(count);
    for _ in 0..count {
        let header = match headers.last().or(parent) {
            Some(previous) => {
                let timestamp = previous.timestamp + block_time;
                Header {
                    number: previous.number + 1,
                    parent_hash: previous.hash(),
                    timestamp,
                    difficulty: calculate_difficulty(&params, previous, timestamp),
                    gas_limit: previous.gas_limit,
                    ommers_hash: EMPTY_OMMER_ROOT_HASH,
                    transactions_root: EMPTY_ROOT_HASH,
                    nonce: salt.into(),
                    ..Default::default()
                }
            }
            None => Header {
                difficulty: U256::from(DEFAULT_MINIMUM_DIFFICULTY),
                gas_limit: 8_000_000,
                timestamp: 1_700_000_000,
                ommers_hash: EMPTY_OMMER_ROOT_HASH,
                transactions_root: EMPTY_ROOT_HASH,
                nonce: salt.into(),
                ..Default::default()
            },
        };
        headers.push(SealedHeader::seal_slow(header));
    }
    headers
}
