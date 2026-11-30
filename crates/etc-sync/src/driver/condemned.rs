//! The walk a near target keeps and the blocks the engine condemned in themselves, which give the
//! valid end of that walk; design in `docs/architecture/sync.md`, "Near deep forks".

use super::live::INVALID_CAPACITY;
use alloy_eips::BlockNumHash;
use alloy_primitives::{B256, U256};
use alloy_rpc_types_engine::PayloadValidationError;
use etc_consensus::is_transient_validation_error;
use futures::{Stream, StreamExt};
use reth_engine_primitives::ConsensusEngineEvent;
use reth_ethereum_primitives::EthPrimitives;
use reth_primitives_traits::SealedHeader;
use reth_tasks::TaskExecutor;
use schnellru::{ByLength, LruMap};
use std::{
    fmt,
    sync::{Arc, Mutex, PoisonError},
};

/// The lowest condemned block of a walk, and its parent (hash, total difficulty, number) unless
/// it is the lowest walked block ([`Walk::parent_of`]).
pub(super) type WalkEnd = (BlockNumHash, Option<(B256, U256, u64)>);

/// The walked chain of a near target: hash and cumulative total difficulty of each block above
/// its base, by number (`first + index`). 64 bytes a block, at most a chunk of them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Walk {
    first: u64,
    blocks: Vec<(B256, U256)>,
}

impl Walk {
    /// The walk of `headers`, ascending and linked, above a base of total difficulty `base_td`.
    pub(super) fn of(base_td: U256, headers: &[SealedHeader]) -> Self {
        let first = headers.first().map_or(0, |header| header.number);
        let mut td = base_td;
        let blocks = headers
            .iter()
            .map(|header| {
                td = td.saturating_add(header.difficulty);
                (header.hash(), td)
            })
            .collect();
        Self { first, blocks }
    }

    /// The position of `block` in the walk, when it is a block of it.
    fn index_of(&self, block: BlockNumHash) -> Option<usize> {
        let index = usize::try_from(block.number.checked_sub(self.first)?).ok()?;
        (self.blocks.get(index)?.0 == block.hash).then_some(index)
    }

    /// The parent (hash, total difficulty, number) of the walked block `bad`; `None` for a block of
    /// another chain and for the lowest walked block, whose parent is local.
    pub(super) fn parent_of(&self, bad: BlockNumHash) -> Option<(B256, U256, u64)> {
        let index = self.index_of(bad)?.checked_sub(1)?;
        let (hash, td) = self.blocks[index];
        Some((hash, td, bad.number - 1))
    }
}

/// The blocks the engine judged invalid in themselves, heard from its events by a task of its own
/// (a forkchoice answer does not say which block failed), and the blocks a backfill run unwound on,
/// by hash only. At most [`INVALID_CAPACITY`], oldest out. The events are an UPSTREAM SHIM
/// (`docs/UPSTREAM_SHIMS.md`, item 13); [`Self::condemn`] and [`Self::first_in`] are not.
#[derive(Clone)]
pub(super) struct Condemned(Arc<Mutex<LruMap<B256, Option<u64>, ByLength>>>);

impl Default for Condemned {
    fn default() -> Self {
        let capacity = u32::try_from(INVALID_CAPACITY).unwrap_or(u32::MAX);
        Self(Arc::new(Mutex::new(LruMap::new(ByLength::new(capacity)))))
    }
}

impl fmt::Debug for Condemned {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let len = self.0.lock().map_or(0, |record| record.len());
        f.debug_struct("Condemned").field("len", &len).finish()
    }
}

impl Condemned {
    /// A record fed by `events`, the engine's, from a task on `executor`: not a branch of the
    /// driver's loop, which may be waiting for the engine while the stream drops what lags.
    pub(super) fn listen<S>(executor: &TaskExecutor, mut events: S) -> Self
    where
        S: Stream<Item = ConsensusEngineEvent<EthPrimitives>> + Unpin + Send + 'static,
    {
        let condemned = Self::default();
        let record = condemned.clone();
        executor.spawn_task(async move {
            while let Some(event) = events.next().await {
                if let ConsensusEngineEvent::InvalidBlock { block, error } = event {
                    record.record(block.num_hash(), &error);
                }
            }
        });
        condemned
    }

    /// Records `block` when the engine's `error` is a verdict on the block itself: neither a
    /// transient one nor the one every descendant of a rejected block gets.
    pub(super) fn record(&self, block: BlockNumHash, error: &str) {
        if is_transient_validation_error(error)
            || error == PayloadValidationError::LinksToRejectedPayload.to_string()
        {
            return;
        }
        let mut record = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if !matches!(record.peek(&block.hash), Some(Some(_))) {
            record.insert(block.hash, Some(block.number));
        }
    }

    /// Records `hash`, a block a backfill run unwound on, whose number the verdict does not carry.
    pub(super) fn condemn(&self, hash: B256) {
        let mut record = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if record.peek(&hash).is_none() {
            record.insert(hash, None);
        }
    }

    /// The lowest recorded block with a number that is a block of `walk`: one pass over the record.
    pub(super) fn lowest_in(&self, walk: &Walk) -> Option<BlockNumHash> {
        let record = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        record
            .iter()
            .filter_map(|(hash, number)| Some(BlockNumHash::new((*number)?, *hash)))
            .filter(|block| walk.index_of(*block).is_some())
            .min_by_key(|block| block.number)
    }

    /// The first of `headers` recorded, with a number or not.
    pub(super) fn first_in<'a>(&self, headers: &'a [SealedHeader]) -> Option<&'a SealedHeader> {
        let record = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        headers.iter().find(|header| record.peek(&header.hash()).is_some())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_consensus::Header;
    use etc_consensus::test_utils::{valid_chain, STEADY_BLOCK_TIME};
    use reth_consensus::ConsensusError;

    /// Five headers above block 2 of a chain, and the total difficulty of that block.
    fn walked() -> (Vec<SealedHeader>, U256) {
        let chain = valid_chain(None, 8, STEADY_BLOCK_TIME, 0);
        let base_td = chain[..=2].iter().map(|header| header.difficulty).sum();
        (chain[3..].to_vec(), base_td)
    }

    #[test]
    fn a_walk_keeps_the_hash_and_total_difficulty_of_each_block() {
        let (headers, base_td) = walked();
        let walk = Walk::of(base_td, &headers);
        let tip_td = base_td + headers.iter().map(|header| header.difficulty).sum::<U256>();
        assert_eq!(walk.blocks.last().unwrap(), &(headers[4].hash(), tip_td));
        assert_eq!(walk.first, headers[0].number);
        assert_eq!(Walk::of(base_td, &[]).parent_of(headers[0].num_hash()), None);
    }

    #[test]
    fn the_parent_of_a_walked_block_is_the_block_below_it() {
        let (headers, base_td) = walked();
        let walk = Walk::of(base_td, &headers);
        let td_of_two = base_td + headers[0].difficulty + headers[1].difficulty;
        assert_eq!(
            walk.parent_of(headers[2].num_hash()),
            Some((headers[1].hash(), td_of_two, headers[1].number))
        );
        // The lowest's parent is local.
        assert_eq!(walk.parent_of(headers[0].num_hash()), None);
        // A block of another chain at a walked number, and numbers outside the walk.
        let other = BlockNumHash::new(headers[2].number, B256::repeat_byte(1));
        assert_eq!(walk.parent_of(other), None);
        let above = BlockNumHash::new(headers[4].number + 1, headers[4].hash());
        assert_eq!(walk.parent_of(above), None);
        assert_eq!(walk.parent_of(BlockNumHash::new(0, headers[0].hash())), None);
    }

    #[test]
    fn only_a_verdict_on_the_block_itself_is_recorded() {
        let condemned = Condemned::default();
        let block = BlockNumHash::new(5, B256::repeat_byte(5));
        let transient = ConsensusError::TimestampIsInFuture { timestamp: 2, present_timestamp: 1 };
        condemned.record(block, &transient.to_string());
        let inherited = PayloadValidationError::LinksToRejectedPayload.to_string();
        condemned.record(block, &inherited);
        assert!(condemned.0.lock().unwrap().is_empty());

        condemned.record(block, "bad block");
        assert_eq!(condemned.0.lock().unwrap().peek(&block.hash), Some(&Some(5)));
    }

    #[test]
    fn a_block_unwound_on_is_found_in_headers_but_ends_no_walk() {
        let (headers, base_td) = walked();
        let walk = Walk::of(base_td, &headers);
        let condemned = Condemned::default();
        condemned.condemn(headers[2].hash());
        assert_eq!(condemned.lowest_in(&walk), None);
        assert_eq!(condemned.first_in(&headers), Some(&headers[2]));
        assert_eq!(condemned.first_in(&headers[3..]), None);
        // The engine's event adds the number; a later unwind on it does not take it away.
        condemned.record(headers[2].num_hash(), "bad block");
        condemned.condemn(headers[2].hash());
        assert_eq!(condemned.lowest_in(&walk), Some(headers[2].num_hash()));
    }

    #[tokio::test]
    async fn the_listener_records_the_invalid_blocks_of_the_engine_events() {
        let (headers, _) = walked();
        let block = |header: &SealedHeader| {
            let block = reth_ethereum_primitives::Block {
                header: header.clone_header(),
                body: Default::default(),
            };
            Box::new(reth_primitives_traits::SealedBlock::seal_slow(block))
        };
        let inherited = PayloadValidationError::LinksToRejectedPayload.to_string();
        let events = vec![
            ConsensusEngineEvent::InvalidBlock { block: block(&headers[1]), error: inherited },
            ConsensusEngineEvent::InvalidBlock { block: block(&headers[2]), error: "bad".into() },
        ];
        let executor = TaskExecutor::test();
        let condemned = Condemned::listen(&executor, futures::stream::iter(events));
        let walk = Walk::of(U256::ZERO, &headers);
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while condemned.lowest_in(&walk).is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        assert_eq!(condemned.lowest_in(&walk), Some(headers[2].num_hash()));
    }

    #[test]
    fn the_record_forgets_the_oldest_block_first() {
        let condemned = Condemned::default();
        let block = |n: u64| BlockNumHash::new(n, B256::left_padding_from(&(n + 1).to_be_bytes()));
        for n in 0..=INVALID_CAPACITY as u64 {
            condemned.record(block(n), "bad block");
        }
        let record = condemned.0.lock().unwrap();
        assert_eq!(record.len(), INVALID_CAPACITY);
        assert!(record.peek(&block(0).hash).is_none());
        assert!(record.peek(&block(1).hash).is_some());
    }

    #[test]
    fn the_lowest_condemned_block_of_the_walk_is_found() {
        let (headers, base_td) = walked();
        let walk = Walk::of(base_td, &headers);
        let condemned = Condemned::default();
        // A block of another chain is never a block of the walk.
        let other =
            SealedHeader::seal_slow(Header { number: headers[0].number, ..Header::default() });
        condemned.record(other.num_hash(), "bad block");
        assert_eq!(condemned.lowest_in(&walk), None);

        condemned.record(headers[4].num_hash(), "bad block");
        condemned.record(headers[1].num_hash(), "bad block");
        assert_eq!(condemned.lowest_in(&walk), Some(headers[1].num_hash()));
    }
}
