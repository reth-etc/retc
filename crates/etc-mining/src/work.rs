//! The work registry and the two current slots: the template (every node) and the work (mining
//! only).

use alloy_primitives::{B256, U256};
use alloy_rpc_types_eth::Work as RpcWork;
use etc_etchash::{difficulty_to_target, seal_hash, EpochSchedule};
use reth_ethereum_primitives::Block;
use reth_primitives_traits::RecoveredBlock;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
};
use tokio::sync::watch;

/// A work is kept while `number + STALE_THRESHOLD > head + 1`, counted from the block being
/// sealed on the head.
pub const STALE_THRESHOLD: u64 = 7;

/// Whether work on block `number` is too old to take with the canonical head at `head`.
pub const fn is_stale(number: u64, head: u64) -> bool {
    number + STALE_THRESHOLD <= head + 1
}

/// The error text `eth_getWork` answers while there is no work.
pub const NO_WORK_MESSAGE: &str = "no mining work available yet";

/// An unsealed block the node built.
pub type Template = Arc<RecoveredBlock<Block>>;

/// The package a miner searches a nonce for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Work {
    /// Hash of the header without nonce and mix hash.
    pub seal_hash: B256,
    /// Seed hash of the epoch of `number`.
    pub seed_hash: B256,
    /// Difficulty of the block.
    pub difficulty: U256,
    /// `floor(2^256 / difficulty)`, saturating at the maximum for a difficulty of 0 or 1.
    pub target: U256,
    /// Block number.
    pub number: u64,
}

impl Work {
    /// The work package of `block`.
    pub fn new(block: &RecoveredBlock<Block>, schedule: &EpochSchedule) -> Self {
        let header = block.header();
        Self {
            seal_hash: seal_hash(header),
            seed_hash: schedule.seed_hash(header.number),
            difficulty: header.difficulty,
            target: difficulty_to_target(header.difficulty),
            number: header.number,
        }
    }

    /// The `eth_getWork` answer: `[sealHash, seedHash, target, blockNumber]`.
    pub fn to_rpc(&self) -> RpcWork {
        RpcWork {
            pow_hash: self.seal_hash,
            seed_hash: self.seed_hash,
            target: B256::from(self.target.to_be_bytes::<32>()),
            number: Some(self.number),
        }
    }
}

/// Unsealed blocks by seal hash, and the template and work slots. Cheap to clone; clones share
/// the same state.
#[derive(Debug, Clone)]
pub struct WorkRegistry {
    schedule: EpochSchedule,
    blocks: Arc<Mutex<HashMap<B256, Template>>>,
    template: Arc<watch::Sender<Option<Template>>>,
    work: Arc<watch::Sender<Option<Work>>>,
}

impl WorkRegistry {
    /// An empty registry; `schedule` gives the seed hash of each work.
    pub fn new(schedule: EpochSchedule) -> Self {
        Self {
            schedule,
            blocks: Default::default(),
            template: Arc::new(watch::channel(None).0),
            work: Arc::new(watch::channel(None).0),
        }
    }

    /// Keeps `block` under its seal hash and returns the work package for it.
    pub fn insert(&self, block: Template) -> Work {
        let work = Work::new(&block, &self.schedule);
        self.blocks.lock().unwrap_or_else(|e| e.into_inner()).insert(work.seal_hash, block);
        work
    }

    /// The kept block for `seal_hash`.
    pub fn get(&self, seal_hash: &B256) -> Option<Template> {
        self.blocks.lock().unwrap_or_else(|e| e.into_inner()).get(seal_hash).cloned()
    }

    /// Drops every block with `number + 7 <= head + 1`, the work [`is_stale`] refuses; called on
    /// the service's 5-second tick.
    pub fn prune(&self, head: u64) {
        self.blocks
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|_, block| !is_stale(block.header().number, head));
    }

    /// Number of kept blocks.
    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.blocks.lock().unwrap_or_else(|e| e.into_inner()).len()
    }

    /// Whether no block is kept.
    #[cfg(test)]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Publishes the last block built on the head (or clears the slot); read by the pending block.
    pub fn publish_template(&self, template: Option<Template>) {
        self.template.send_replace(template);
    }

    /// Publishes the work for `eth_getWork` and the CPU miner (or clears the slot).
    pub fn publish_work(&self, work: Option<Work>) {
        self.work.send_replace(work);
    }

    /// Receiver of the template slot.
    pub fn subscribe_template(&self) -> watch::Receiver<Option<Template>> {
        self.template.subscribe()
    }

    /// Receiver of the work slot.
    pub fn subscribe_work(&self) -> watch::Receiver<Option<Work>> {
        self.work.subscribe()
    }

    /// The `eth_getWork` answer, or `NO_WORK_MESSAGE` as the error.
    pub fn get_work(&self) -> Result<RpcWork, &'static str> {
        self.work.borrow().as_ref().map(Work::to_rpc).ok_or(NO_WORK_MESSAGE)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_consensus::Header;

    fn block(number: u64, difficulty: u64) -> Template {
        let header = Header { number, difficulty: U256::from(difficulty), ..Default::default() };
        let block = Block { header, body: Default::default() };
        Arc::new(RecoveredBlock::new_unhashed(block, vec![]))
    }

    fn registry() -> WorkRegistry {
        WorkRegistry::new(EpochSchedule::new(None))
    }

    #[test]
    fn template_slot_and_work_slot_are_independent() {
        let registry = registry();
        let template = registry.subscribe_template();
        let work = registry.subscribe_work();
        registry.publish_template(Some(block(5, 100)));
        assert_eq!(template.borrow().as_ref().map(|b| b.header().number), Some(5));
        assert!(work.borrow().is_none());
        assert_eq!(registry.get_work(), Err(NO_WORK_MESSAGE));

        let package = registry.insert(block(5, 100));
        registry.publish_work(Some(package));
        assert_eq!(work.borrow().map(|w| w.number), Some(5));
        registry.publish_template(None);
        assert!(work.borrow().is_some());
    }

    #[test]
    fn work_is_kept_until_number_plus_six_is_the_head() {
        let registry = registry();
        let kept = registry.insert(block(10, 100)).seal_hash;
        registry.prune(15);
        assert!(registry.get(&kept).is_some());
        registry.prune(16);
        assert!(registry.get(&kept).is_none());
        assert!(registry.is_empty());
    }

    #[test]
    fn get_work_encodes_four_elements() {
        let registry = registry();
        let package = registry.insert(block(255, 1000));
        registry.publish_work(Some(package));
        let value = serde_json::to_value(registry.get_work().unwrap()).unwrap();
        let items = value.as_array().unwrap();
        assert_eq!(items.len(), 4);
        assert_eq!(items[0], serde_json::to_value(package.seal_hash).unwrap());
        assert_eq!(items[1], serde_json::to_value(B256::ZERO).unwrap());
        assert_eq!(items[3], "0xff");
    }

    #[test]
    fn target_is_two_pow_256_over_difficulty() {
        let package = Work::new(&block(1, 1000), &EpochSchedule::new(None));
        let expected = U256::from_str_radix(
            "004189374bc6a7ef9db22d0e5604189374bc6a7ef9db22d0e5604189374bc6a7",
            16,
        )
        .unwrap();
        assert_eq!(package.target, expected);
        let rpc = package.to_rpc();
        assert_eq!(U256::from_be_bytes(rpc.target.0), package.target);

        // The difficulty floor is a power of two: the target is exactly 2^239, not one below.
        let floor = Work::new(&block(1, 131_072), &EpochSchedule::new(None)).to_rpc();
        let mut bytes = [0u8; 32];
        bytes[2] = 0x80;
        assert_eq!(floor.target, B256::from(bytes));
    }

    #[test]
    fn no_work_answers_the_exact_error_text() {
        assert_eq!(registry().get_work(), Err("no mining work available yet"));
    }
}
