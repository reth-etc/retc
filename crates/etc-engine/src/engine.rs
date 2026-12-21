//! The engine tree configuration Retc owns: the backfill run threshold the block import, the
//! driver and the engine's backfill agree on ([`BACKFILL_THRESHOLD`]) and how many canonical
//! blocks the tree keeps in memory ([`MEMORY_BLOCK_BUFFER_TARGET`]).
//!
//! Design: `docs/architecture/sync.md`, section "One chunk".

use reth_engine_primitives::{TreeConfig, MAX_BACKFILL_RUN_THRESHOLD};

/// The engine's backfill run threshold, in blocks. Retc sets it (`engine_tree_config`) whatever
/// the operator passes (`retc node` refuses `--engine.backfill-threshold`): it is Reth's maximum
/// ([`MAX_BACKFILL_RUN_THRESHOLD`], the clamp) and the driver's near-head limit (`MAX_ANCESTORS`).
pub const BACKFILL_THRESHOLD: u64 = MAX_BACKFILL_RUN_THRESHOLD;

/// The newest canonical blocks the tree keeps in memory, like the reference client's 128 states.
/// Reorging an in-memory block is cheap; a persisted one costs a trie changeset recomputation
/// that rewinds from the DB tip, one state root per block, so a deep reorg is quadratic.
pub const MEMORY_BLOCK_BUFFER_TARGET: u64 = 128;

/// Blocks persisted per batch: the persistence threshold sits this far above the buffer target,
/// so persistence still runs in batches (Reth's default gap is 50 - 5 = 45).
pub const PERSISTENCE_BATCH: u64 = 50;

const fn max(a: u64, b: u64) -> u64 {
    if a > b {
        a
    } else {
        b
    }
}

/// Returns `config` with the backfill run threshold set to [`BACKFILL_THRESHOLD`], overriding
/// `--engine.backfill-threshold`, and the in-memory window raised to at least
/// [`MEMORY_BLOCK_BUFFER_TARGET`]. Operator values above our floors are kept (a larger window
/// only costs memory), values below are raised: a smaller window brings the quadratic reorg
/// back. Launchers apply it to the tree configuration of the engine.
pub const fn engine_tree_config(config: TreeConfig) -> TreeConfig {
    let buffer = max(config.memory_block_buffer_target(), MEMORY_BLOCK_BUFFER_TARGET);
    // Reth requires masking + buffer < threshold, and the threshold below the backpressure.
    let threshold = max(
        max(config.persistence_threshold(), buffer + PERSISTENCE_BATCH),
        config.num_state_masking_blocks() + buffer + 1,
    );
    let backpressure = max(config.persistence_backpressure_threshold(), threshold * 2);
    // Backpressure first: each setter asserts its invariants against the current values.
    config
        .with_backfill_run_threshold(BACKFILL_THRESHOLD)
        .with_persistence_backpressure_threshold(backpressure)
        .with_persistence_threshold(threshold)
        .with_memory_block_buffer_target(buffer)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_tree_configuration_is_owned_by_retc() {
        let operator = TreeConfig::default().with_backfill_run_threshold(7);
        assert_eq!(operator.backfill_run_threshold(), 7);
        assert_eq!(engine_tree_config(operator).backfill_run_threshold(), BACKFILL_THRESHOLD);
        // Whatever the operator asks for, the clamp is Reth's.
        let high = TreeConfig::default().with_backfill_run_threshold(u64::MAX);
        assert_eq!(engine_tree_config(high).backfill_run_threshold(), BACKFILL_THRESHOLD);
    }

    #[test]
    fn the_defaults_keep_the_newest_128_blocks_in_memory() {
        let config = engine_tree_config(TreeConfig::default());
        assert_eq!(config.memory_block_buffer_target(), 128);
        assert_eq!(config.persistence_threshold(), 128 + PERSISTENCE_BATCH);
        assert_eq!(config.persistence_backpressure_threshold(), 2 * (128 + PERSISTENCE_BATCH));
        // Reth's invariant, which its setters only check in debug builds.
        assert!(config.num_state_masking_blocks() + 128 < config.persistence_threshold());
    }

    #[test]
    fn operator_values_below_the_floor_are_raised() {
        let small = TreeConfig::default()
            .with_num_state_masking_blocks(0)
            .with_memory_block_buffer_target(0)
            .with_persistence_threshold(0)
            .with_persistence_backpressure_threshold(1);
        let config = engine_tree_config(small);
        assert_eq!(config.memory_block_buffer_target(), MEMORY_BLOCK_BUFFER_TARGET);
        assert_eq!(config.persistence_threshold(), MEMORY_BLOCK_BUFFER_TARGET + PERSISTENCE_BATCH);
        assert!(config.persistence_backpressure_threshold() > config.persistence_threshold());
    }

    #[test]
    fn operator_values_above_the_floor_are_kept() {
        let large = TreeConfig::default()
            .with_persistence_backpressure_threshold(5_000)
            .with_persistence_threshold(1_000)
            .with_memory_block_buffer_target(600);
        let config = engine_tree_config(large);
        assert_eq!(config.memory_block_buffer_target(), 600);
        assert_eq!(config.persistence_threshold(), 1_000);
        assert_eq!(config.persistence_backpressure_threshold(), 5_000);
    }

    #[test]
    fn a_large_buffer_or_masking_window_pulls_the_threshold_up() {
        let big_buffer = TreeConfig::default()
            .with_num_state_masking_blocks(0)
            .with_persistence_backpressure_threshold(2_000)
            .with_persistence_threshold(1_000)
            .with_memory_block_buffer_target(990);
        let config = engine_tree_config(big_buffer);
        assert_eq!(config.memory_block_buffer_target(), 990);
        assert_eq!(config.persistence_threshold(), 990 + PERSISTENCE_BATCH);
        assert!(config.persistence_backpressure_threshold() > config.persistence_threshold());
        // Reth wants masking + buffer < threshold.
        let masked = TreeConfig::default()
            .with_persistence_backpressure_threshold(2_000)
            .with_persistence_threshold(1_000)
            .with_num_state_masking_blocks(900);
        let config = engine_tree_config(masked);
        assert_eq!(config.persistence_threshold(), 900 + 128 + 1);
    }
}
