//! What the engine tree and the proof-of-work sync consume from the node, below the network and
//! the sync: the payload types ([`EtcExecutionData`], [`EtcPayloadTypes`],
//! [`EtcPayloadValidator`]), the total-difficulty store ([`td::TdStore`], with its table and
//! indexer in [`td_table`]) and the engine tree configuration ([`engine_tree_config`],
//! [`BACKFILL_THRESHOLD`], [`MEMORY_BLOCK_BUFFER_TARGET`]). It knows neither the network, the sync
//! nor `EtcNode`.
//!
//! Design: `docs/architecture/README.md`, section "Crate map".

mod engine;
mod payload;
pub mod td;
pub mod td_table;

#[cfg(any(test, feature = "test-utils"))]
pub mod test_utils;

pub use engine::{
    engine_tree_config, BACKFILL_THRESHOLD, MEMORY_BLOCK_BUFFER_TARGET, PERSISTENCE_BATCH,
};
pub use payload::{
    EtcExecutionData, EtcPayloadTypes, EtcPayloadValidator, EtcPayloadValidatorBuilder,
};
