//! Ethereum Classic proof-of-work consensus for Reth: [`difficulty`], [`uncles`], [`required`] and
//! [`EtcConsensus`], the `HeaderValidator`, `Consensus` and `FullConsensus` implementation Reth
//! calls. Etchash lives in `etc-etchash`, re-exported as [`etchash`]; `test_utils` is for tests.

pub mod difficulty;
pub use etc_etchash as etchash;
pub mod required;
pub mod shim;
pub mod uncles;

#[cfg(any(test, feature = "test-utils"))]
pub mod test_utils;

mod consensus;
pub use consensus::{
    header_range_error, validate_header_without_seal, EtcConsensus, EtcConsensusError,
    SealCheckPolicy, DEFAULT_EPOCH_CACHES, MAX_QUEUED_FUTURE_BLOCK_TIME_SECONDS,
};
pub use required::{RequiredBlocks, RequiredBlocksError, RequiredSource};
pub use shim::{ancestors::AncestorLookup, engine_error::is_transient_validation_error};
