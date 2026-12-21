//! Retc's own hash-keyed total-difficulty table and the background indexer that fills it along the
//! canonical chain. Reth no longer tracks total difficulty, and a proof-of-work node needs it for
//! fork choice, the `eth` `Status`, `NewBlock` and RPC `totalDifficulty`. The queries live in
//! `td.rs`, which reaches this module through [`TdStore::header_td`].
//!
//! Keyed by block hash, so a value is immutable: unwinds and reorgs revert nothing. "Stored" is
//! contiguous along the canonical chain (the indexer and the backfill store in order), because the
//! resume point is found by binary search. Design: `docs/architecture/sync.md`, "Total difficulty
//! store".

use crate::td::TdStore;
use alloy_consensus::BlockHeader;
use alloy_eips::eip2124::Head;
use alloy_primitives::{BlockHash, BlockNumber, Sealable, B256, U256};
use reth_db_api::{
    models::CompactU256,
    table::{Table, TableInfo},
    transaction::{DbTx, DbTxMut},
    TableSet,
};
use reth_primitives_traits::{NodePrimitives, SealedHeader};
use reth_provider::{
    BlockHashReader, BlockNumReader, CanonStateNotifications, DBProvider, DatabaseProviderFactory,
    HeaderProvider, ProviderResult,
};
use reth_tasks::{shutdown::GracefulShutdown, TaskExecutor};
use std::{ops::RangeInclusive, pin::pin, time::Duration};
use tokio::sync::broadcast::error::RecvError;
use tracing::{debug, error, warn};

/// Canonical blocks one indexing transaction covers. Reading them from static files takes
/// milliseconds, and a short write transaction does not hold up the engine's persistence writes.
pub(crate) const INDEX_BATCH: u64 = 10_000;

/// How often the indexer checks for new canonical blocks when no notification arrives: the
/// backfill writes the headers of a chunk (`backfill::write_headers`) without any.
const INDEX_POLL_INTERVAL: Duration = Duration::from_secs(5);

/// Block hash to total difficulty of that block. Defined outside Reth's `Tables`, so `init_db`
/// does not create it; `retc` creates it as part of the [`EtcTables`].
#[derive(Debug, Clone, Copy)]
pub struct EtcHeaderTotalDifficulties;

impl Table for EtcHeaderTotalDifficulties {
    const NAME: &'static str = "EtcHeaderTotalDifficulties";
    const DUPSORT: bool = false;
    type Key = BlockHash;
    type Value = CompactU256;
}

impl TableInfo for EtcHeaderTotalDifficulties {
    fn name(&self) -> &'static str {
        Self::NAME
    }

    fn is_dupsort(&self) -> bool {
        Self::DUPSORT
    }
}

/// The Retc tables that live next to Reth's `Tables` in the node database. Reth's `init_db`
/// creates only its own `Tables`, so `retc` creates these with
/// `DatabaseEnv::create_and_track_tables_for` on the opened database before launching the node.
#[derive(Debug, Clone, Copy)]
pub struct EtcTables;

impl TableSet for EtcTables {
    fn tables() -> Box<dyn Iterator<Item = Box<dyn TableInfo>>> {
        Box::new([Box::new(EtcHeaderTotalDifficulties) as Box<dyn TableInfo>].into_iter())
    }
}

impl<P> TdStore<P>
where
    P: DatabaseProviderFactory + HeaderProvider + BlockHashReader + BlockNumReader,
{
    /// Returns the total difficulty of the block with `hash`, or `None` when it has not been
    /// stored yet: the indexer has not reached the canonical block, or the block is not
    /// canonical.
    pub fn header_td(&self, hash: BlockHash) -> ProviderResult<Option<U256>> {
        Ok(self
            .provider
            .database_provider_ro()?
            .tx_ref()
            .get::<EtcHeaderTotalDifficulties>(hash)?
            .map(|td| td.0))
    }

    /// Stores `td` as the total difficulty of the block with `hash`, in its own transaction.
    /// The driver calls it for every block the engine tree accepted, canonical or not; the
    /// indexer stores the same value again when the block becomes canonical.
    pub fn insert(&self, hash: BlockHash, td: U256) -> ProviderResult<()> {
        let tx = self.provider.database_provider_rw()?.into_tx();
        tx.put::<EtcHeaderTotalDifficulties>(hash, td.into())?;
        tx.commit()?;
        Ok(())
    }

    /// Stores the total difficulty of up to `max_blocks` (at least one) canonical blocks above the
    /// indexed frontier, in one transaction. Returns `None` when there was nothing to store: the
    /// frontier is the head, or the canonical chain changed while it was read. Headers that do
    /// not chain onto the frontier end the run.
    pub fn index_canonical(&self, max_blocks: u64) -> ProviderResult<Option<Indexed>> {
        let best = self.provider.best_block_number()?;
        let (start, parent) = match self.indexed_frontier(best)? {
            Some((number, ..)) if number >= best => return Ok(None),
            Some((number, hash, td)) => (number + 1, Some((hash, td))),
            None => (0, None),
        };
        let end = best.min(start.saturating_add(max_blocks.max(1) - 1));
        let headers = self.provider.sealed_headers_range(start..=end)?;
        let tds = chain_total_difficulties(parent, &headers);
        let Some(&(hash, td)) = tds.last() else { return Ok(None) };
        let tx = self.provider.database_provider_rw()?.into_tx();
        for &(hash, td) in &tds {
            tx.put::<EtcHeaderTotalDifficulties>(hash, td.into())?;
        }
        tx.commit()?;
        let last = &headers[tds.len() - 1];
        let head = (tds.len() == headers.len() && last.number() == best).then(|| Head {
            number: last.number(),
            hash,
            difficulty: last.difficulty(),
            total_difficulty: td,
            timestamp: last.timestamp(),
        });
        Ok(Some(Indexed { blocks: start..=last.number(), head }))
    }

    /// Like [`Self::header_td_or_compute`], but a computed value is stored before it is returned,
    /// so "stored" stays contiguous along the canonical chain (see `indexed_frontier`). For the
    /// driver.
    pub fn header_td_or_store_computed(&self, hash: BlockHash) -> ProviderResult<Option<U256>> {
        if let Some(td) = self.header_td(hash)? {
            return Ok(Some(td));
        }
        if let Some(header) = self.provider.header(hash)? &&
            let Some(td) = self.compute(&header)?
        {
            self.insert(hash, td)?;
            return Ok(Some(td));
        }
        Ok(None)
    }

    /// Returns the highest canonical block up to `best` whose total difficulty is stored, or
    /// `None` when not even genesis's is. "Stored" is monotone along the canonical chain, so a
    /// binary search finds it: this is how the indexer resumes without a cursor of its own.
    fn indexed_frontier(
        &self,
        best: BlockNumber,
    ) -> ProviderResult<Option<(BlockNumber, BlockHash, U256)>> {
        let provider = self.provider.database_provider_ro()?;
        let stored = |number: BlockNumber| -> ProviderResult<Option<(BlockHash, U256)>> {
            let Some(hash) = self.provider.block_hash(number)? else { return Ok(None) };
            Ok(provider.tx_ref().get::<EtcHeaderTotalDifficulties>(hash)?.map(|td| (hash, td.0)))
        };
        let Some(mut frontier) = stored(0)? else { return Ok(None) };
        // `lo` is stored and everything above `hi` is not.
        let (mut lo, mut hi) = (0, best);
        while lo < hi {
            let mid = lo + (hi - lo).div_ceil(2);
            if let Some(entry) = stored(mid)? {
                (lo, frontier) = (mid, entry);
            } else {
                hi = mid - 1;
            }
        }
        Ok(Some((lo, frontier.0, frontier.1)))
    }
}

/// What one [`TdStore::index_canonical`] run stored.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Indexed {
    /// The canonical blocks whose total difficulty was stored.
    pub blocks: RangeInclusive<BlockNumber>,
    /// The chain head with its total difficulty when the run reached it; `None` while canonical
    /// blocks above `blocks` remain to be indexed.
    pub head: Option<Head>,
}

/// Spawns the task that keeps [`EtcHeaderTotalDifficulties`] in step with the canonical chain:
/// batches of `INDEX_BATCH` blocks until the frontier is the head, then a wait for a canonical
/// state notification or `INDEX_POLL_INTERVAL`. A batch that reaches the head passes it to
/// `on_head` once committed (see [`TdStore::head_with_td`]), and so does a poll that finds a new
/// head indexed by another writer (a backfill run).
pub fn spawn_indexer<P, F, Np>(
    executor: &TaskExecutor,
    store: TdStore<P>,
    canonical: CanonStateNotifications<Np>,
    on_head: F,
) where
    P: DatabaseProviderFactory
        + HeaderProvider
        + BlockHashReader
        + BlockNumReader
        + Clone
        + Send
        + Sync
        + 'static,
    F: Fn(Head) + Clone + Send + 'static,
    Np: NodePrimitives,
{
    let blocking_pool = executor.clone();
    executor.spawn_critical_with_graceful_shutdown_signal("etc-td-indexer", |shutdown| {
        run_indexer(blocking_pool, store, canonical, on_head, shutdown)
    });
}

/// Running total difficulties of `headers`, consecutive canonical headers chaining onto `parent`
/// (`None` when `headers` starts at genesis). Stops before the first header whose parent is not
/// the previous one: the canonical chain changed between reading the frontier and the headers.
fn chain_total_difficulties<H: BlockHeader + Sealable>(
    parent: Option<(B256, U256)>,
    headers: &[SealedHeader<H>],
) -> Vec<(B256, U256)> {
    let mut tds = Vec::with_capacity(headers.len());
    let (mut parent_hash, mut td) =
        parent.map_or((None, U256::ZERO), |(hash, td)| (Some(hash), td));
    for header in headers {
        if parent_hash.is_some_and(|parent| header.parent_hash() != parent) {
            break;
        }
        td += header.difficulty();
        tds.push((header.hash(), td));
        parent_hash = Some(header.hash());
    }
    tds
}

/// Indexes until the node shuts down. Database work runs on `executor`'s blocking pool. Both
/// selects race the shutdown signal and are cancel-safe: a batch in flight is detached, not
/// aborted, and commits as one transaction. A lagged receiver counts as a notification.
async fn run_indexer<P, F, Np>(
    executor: TaskExecutor,
    store: TdStore<P>,
    mut canonical: CanonStateNotifications<Np>,
    on_head: F,
    shutdown: GracefulShutdown,
) where
    P: DatabaseProviderFactory
        + HeaderProvider
        + BlockHashReader
        + BlockNumReader
        + Clone
        + Send
        + Sync
        + 'static,
    F: Fn(Head) + Clone + Send + 'static,
    Np: NodePrimitives,
{
    debug!(target: "etc::td", "total difficulty indexer started");
    let mut shutdown = pin!(shutdown);
    let mut reported = None;
    let guard = loop {
        let (indexer, on_head, mut last) = (store.clone(), on_head.clone(), reported);
        let batch = move || (index_batch(&indexer, &on_head, &mut last), last);
        let indexed = tokio::select! {
            guard = &mut shutdown => break guard,
            result = executor.spawn_blocking(batch) => match result {
                Ok((indexed, last)) => {
                    reported = last;
                    indexed
                }
                Err(err) => {
                    error!(target: "etc::td", %err, "total difficulty indexer panicked");
                    false
                }
            },
        };
        if indexed {
            continue;
        }
        tokio::select! {
            guard = &mut shutdown => break guard,
            () = wait_for_blocks(&mut canonical) => {}
        }
    };
    debug!(target: "etc::td", "total difficulty indexer stopped");
    drop(guard);
}

/// Indexes one batch and, when it reaches the chain head, reports the head with its total
/// difficulty to `on_head`, after the commit. Returns whether anything was stored (another batch
/// may follow at once). A newer head made canonical meanwhile is reported by the next batch. With
/// nothing to index, a head other than `reported` (the last one reported) is reported: a backfill
/// stores the total difficulties it writes, and the engine announces no head after it.
fn index_batch<P, F>(store: &TdStore<P>, on_head: &F, reported: &mut Option<B256>) -> bool
where
    P: DatabaseProviderFactory + HeaderProvider + BlockHashReader + BlockNumReader,
    F: Fn(Head),
{
    match store.index_canonical(INDEX_BATCH) {
        Ok(Some(Indexed { blocks, head })) => {
            debug!(
                target: "etc::td",
                from = blocks.start(),
                to = blocks.end(),
                "indexed total difficulty"
            );
            if let Some(head) = head {
                debug!(
                    target: "etc::td",
                    number = head.number,
                    hash = %head.hash,
                    td = %head.total_difficulty,
                    "reporting the head with its total difficulty"
                );
                *reported = Some(head.hash);
                on_head(head);
            }
            true
        }
        Ok(None) => {
            if let Ok(number) = store.provider.best_block_number() &&
                let Ok(Some(header)) = store.provider.sealed_header(number) &&
                *reported != Some(header.hash()) &&
                let Some(head) = store.head_with_td(Head {
                    number,
                    hash: header.hash(),
                    difficulty: header.difficulty(),
                    total_difficulty: U256::ZERO,
                    timestamp: header.timestamp(),
                })
            {
                *reported = Some(head.hash);
                on_head(head);
            }
            false
        }
        Err(err) => {
            warn!(target: "etc::td", %err, "failed to index total difficulty; retrying");
            false
        }
    }
}

/// Waits for a canonical state notification or [`INDEX_POLL_INTERVAL`], whichever comes first.
/// A lagged receiver counts as a notification; a closed one (the node is shutting down) leaves
/// the interval. Both branches are cancel-safe, so the caller can drop this future at any time.
async fn wait_for_blocks<Np: NodePrimitives>(canonical: &mut CanonStateNotifications<Np>) {
    let notified = async {
        match canonical.recv().await {
            Ok(_) | Err(RecvError::Lagged(_)) => {}
            Err(RecvError::Closed) => std::future::pending().await,
        }
    };
    tokio::select! {
        () = notified => {}
        () = tokio::time::sleep(INDEX_POLL_INTERVAL) => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::{
        chain, head, insert_canonical, test_store, with_etc_tables, TestStore,
    };
    use alloy_consensus::Header;
    use etc_chainspec::MORDOR;
    use etc_consensus::difficulty::{calculate_difficulty, DifficultyParams};
    use reth_chain_state::{CanonicalInMemoryStateWriter, ExecutedBlock, NewCanonicalChain};
    use reth_chainspec::EthChainSpec;
    use reth_ethereum_primitives::Block;
    use reth_primitives_traits::RecoveredBlock;
    use reth_provider::{
        providers::BlockchainProvider,
        test_utils::create_test_provider_factory_with_in_memory_state_writer, BlockWriter,
        CanonStateNotification, Chain,
    };
    use std::sync::{Arc, Mutex};

    /// The heads `on_head` received, each with the total difficulty stored for its hash at the
    /// moment it was reported.
    type Reported = Arc<Mutex<Vec<(Head, Option<U256>)>>>;

    /// An `on_head` that records what it receives and what the store held at that moment.
    fn recorder(store: &TestStore) -> (Reported, impl Fn(Head) + Clone + Send + 'static) {
        let reported = Reported::default();
        let (log, store) = (reported.clone(), store.clone());
        let on_head = move |head: Head| {
            let stored = store.header_td(head.hash).unwrap();
            log.lock().unwrap().push((head, stored));
        };
        (reported, on_head)
    }

    /// Timestamp and difficulty of the first Mordor blocks as `eth_getBlockByNumber` serves them,
    /// and their total difficulty. The headers built from them are otherwise synthetic, so their
    /// hashes are not the chain's.
    const MORDOR_BLOCKS: [(u64, u64, u64); 4] = [
        (0x5d96_76db, 0x20000, 131_072),
        (0x5d96_7731, 0x20000, 262_144),
        (0x5d96_7737, 0x20040, 393_280),
        (0x5d96_773b, 0x20080, 524_480),
    ];

    /// The highest canonical block whose total difficulty is stored.
    fn frontier(store: &TestStore) -> Option<BlockNumber> {
        let best = store.provider.best_block_number().unwrap();
        store.indexed_frontier(best).unwrap().map(|(number, ..)| number)
    }

    /// The stored total difficulty of the canonical block at `number`.
    fn td_by_number(store: &TestStore, number: BlockNumber) -> Option<U256> {
        let hash = store.provider.block_hash(number).unwrap()?;
        store.header_td(hash).unwrap()
    }

    /// Waits until `reported` holds `count` heads and returns them.
    async fn wait_for_heads(reported: &Reported, count: usize) -> Vec<(Head, Option<U256>)> {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let heads = reported.lock().unwrap().clone();
                if heads.len() >= count {
                    return heads;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the indexer did not report the head in time")
    }

    #[test]
    fn mordor_total_difficulties() {
        let (factory, store) = test_store();
        let genesis = SealedHeader::seal_slow(MORDOR.genesis_header().clone());
        assert_eq!(genesis.hash(), MORDOR.genesis_hash());
        assert_eq!(genesis.timestamp, MORDOR_BLOCKS[0].0);
        assert_eq!(genesis.difficulty, U256::from(MORDOR_BLOCKS[0].1));
        // The difficulties are what the ETC formula yields for the real timestamps.
        let params = DifficultyParams::from_chain_spec(&**MORDOR);
        let mut headers = vec![genesis];
        for &(timestamp, difficulty, _) in &MORDOR_BLOCKS[1..] {
            let parent = headers.last().unwrap();
            assert_eq!(calculate_difficulty(&params, parent, timestamp), U256::from(difficulty));
            headers.push(SealedHeader::seal_slow(Header {
                number: parent.number + 1,
                parent_hash: parent.hash(),
                timestamp,
                difficulty: U256::from(difficulty),
                ..Default::default()
            }));
        }
        insert_canonical(&factory, &headers);

        let indexed = store.index_canonical(INDEX_BATCH).unwrap().unwrap();
        assert_eq!(indexed.blocks, 0..=3);
        assert_eq!(
            indexed.head,
            Some(Head { total_difficulty: U256::from(MORDOR_BLOCKS[3].2), ..head(&headers[3]) })
        );
        for (header, (.., td)) in headers.iter().zip(MORDOR_BLOCKS) {
            assert_eq!(store.header_td(header.hash()).unwrap(), Some(U256::from(td)));
        }
    }

    #[test]
    fn indexes_canonical_chain_in_batches() {
        let (factory, store) = test_store();
        let difficulties: Vec<_> = (1..=25u64).map(|n| n * 1000).collect();
        let headers = chain(None, &difficulties, 0);
        insert_canonical(&factory, &headers);

        assert_eq!(frontier(&store), None);
        assert_eq!(td_by_number(&store, 0), None);

        assert_eq!(store.index_canonical(10).unwrap(), Some(Indexed { blocks: 0..=9, head: None }));
        assert_eq!(frontier(&store), Some(9));
        assert_eq!(td_by_number(&store, 10), None);
        assert_eq!(
            store.index_canonical(10).unwrap(),
            Some(Indexed { blocks: 10..=19, head: None })
        );
        // The batch that reaches the head reports it with its total difficulty.
        let indexed = store.index_canonical(10).unwrap().unwrap();
        assert_eq!(indexed.blocks, 20..=24);
        let total = U256::from(difficulties.iter().sum::<u64>());
        assert_eq!(indexed.head, Some(Head { total_difficulty: total, ..head(&headers[24]) }));
        assert_eq!(frontier(&store), Some(24));
        assert_eq!(store.index_canonical(10).unwrap(), None);

        let mut td = U256::ZERO;
        for header in &headers {
            td += header.difficulty;
            assert_eq!(store.header_td(header.hash()).unwrap(), Some(td));
            assert_eq!(td_by_number(&store, header.number), Some(td));
        }
        // Block 25 does not exist.
        assert_eq!(td_by_number(&store, 25), None);
    }

    #[test]
    fn unwind_moves_the_frontier_back_and_keeps_old_hashes() {
        let (factory, store) = test_store();
        let old = chain(None, &[100; 6], 0);
        insert_canonical(&factory, &old);
        assert_eq!(store.index_canonical(INDEX_BATCH).unwrap().map(|i| i.blocks), Some(0..=5));

        // The pipeline unwinds to block 2 and syncs another chain above it.
        let provider = factory.provider_rw().unwrap();
        provider.remove_blocks_above(2).unwrap();
        provider.commit().unwrap();
        assert_eq!(frontier(&store), Some(2));
        let new = chain(Some(&old[2]), &[200; 3], 1);
        assert_ne!(new[0].hash(), old[3].hash());
        insert_canonical(&factory, &new);

        assert_eq!(frontier(&store), Some(2));
        assert_eq!(td_by_number(&store, 3), None);
        assert_eq!(store.index_canonical(INDEX_BATCH).unwrap().map(|i| i.blocks), Some(3..=5));
        assert_eq!(td_by_number(&store, 3), Some(U256::from(500)));
        assert_eq!(td_by_number(&store, 5), Some(U256::from(900)));
        // The replaced blocks keep their total difficulty: it is a property of the block.
        assert_eq!(store.header_td(old[3].hash()).unwrap(), Some(U256::from(400)));
        assert_eq!(store.header_td(old[5].hash()).unwrap(), Some(U256::from(600)));
        assert_eq!(store.index_canonical(INDEX_BATCH).unwrap(), None);
    }

    #[test]
    fn storing_a_computed_value_keeps_stored_contiguous() {
        let (factory, store) = test_store();
        let headers = chain(None, &[100; 4], 0);
        insert_canonical(&factory, &headers);
        assert_eq!(store.index_canonical(2).unwrap().map(|i| i.blocks), Some(0..=1));

        // Block 3's parent is not stored: nothing is computed or stored.
        assert_eq!(store.header_td_or_store_computed(headers[3].hash()).unwrap(), None);
        assert_eq!(store.header_td(headers[3].hash()).unwrap(), None);
        // Block 2's is: its total difficulty is computed and stored, and block 3's can follow.
        assert_eq!(
            store.header_td_or_store_computed(headers[2].hash()).unwrap(),
            Some(U256::from(300))
        );
        assert_eq!(store.header_td(headers[2].hash()).unwrap(), Some(U256::from(300)));
        assert_eq!(
            store.header_td_or_store_computed(headers[3].hash()).unwrap(),
            Some(U256::from(400))
        );
        assert_eq!(frontier(&store), Some(3));
        assert_eq!(store.index_canonical(INDEX_BATCH).unwrap(), None);
        // A stored value is returned as it is; an unknown block has none.
        assert_eq!(
            store.header_td_or_store_computed(headers[1].hash()).unwrap(),
            Some(U256::from(200))
        );
        let unknown = chain(Some(&headers[3]), &[100], 1).remove(0);
        assert_eq!(store.header_td_or_store_computed(unknown.hash()).unwrap(), None);
    }

    #[test]
    fn indexes_in_memory_canonical_blocks() {
        let (factory, in_memory_writer) = create_test_provider_factory_with_in_memory_state_writer(
            reth_chainspec::MAINNET.clone(),
        );
        let factory = with_etc_tables(factory);
        let headers = chain(None, &[100; 5], 0);
        // Blocks 0 to 2 are persisted; 3 and 4 are canonical in memory only, like blocks the
        // engine just validated.
        insert_canonical(&factory, &headers[..3]);
        let mut writer = CanonicalInMemoryStateWriter::new(
            factory.chain_info_headers().unwrap(),
            in_memory_writer,
        );
        let provider = BlockchainProvider::with_canonical_in_memory_state(
            factory,
            writer.canonical_in_memory_state().clone(),
        );
        let in_memory = headers[3..]
            .iter()
            .map(|header| ExecutedBlock {
                recovered_block: Arc::new(RecoveredBlock::new_unhashed(
                    Block { header: header.clone_header(), body: Default::default() },
                    vec![],
                )),
                ..Default::default()
            })
            .collect();
        // As the engine tree does when it makes a chain canonical.
        writer.update_chain(NewCanonicalChain::Commit { new: in_memory });
        let store = TdStore::new(provider);
        // The provider path the indexer relies on: both the best block and the header range
        // include the in-memory blocks.
        assert_eq!(store.provider.best_block_number().unwrap(), 4);
        assert_eq!(store.provider.sealed_headers_range(0..=4).unwrap().len(), 5);

        let indexed = store.index_canonical(INDEX_BATCH).unwrap().unwrap();
        assert_eq!(indexed.blocks, 0..=4);
        assert_eq!(
            indexed.head,
            Some(Head { total_difficulty: U256::from(500), ..head(&headers[4]) })
        );
        assert_eq!(store.header_td(headers[4].hash()).unwrap(), Some(U256::from(500)));
        assert_eq!(store.header_td(headers[2].hash()).unwrap(), Some(U256::from(300)));
    }

    #[tokio::test]
    async fn indexer_follows_the_chain_and_reports_the_head() {
        let (factory, store) = test_store();
        let headers = chain(None, &[100; 3], 0);
        insert_canonical(&factory, &headers);
        let (notifications, canonical) =
            tokio::sync::broadcast::channel::<CanonStateNotification>(1);
        let (reported, on_head) = recorder(&store);
        let executor = TaskExecutor::test();
        spawn_indexer(&executor, store.clone(), canonical, on_head);

        // The first pass indexes the whole chain and reports its head.
        let heads = wait_for_heads(&reported, 1).await;
        assert_eq!(heads[0].0, Head { total_difficulty: U256::from(300), ..head(&headers[2]) });
        assert_eq!(store.header_td(headers[2].hash()).unwrap(), Some(U256::from(300)));

        // New canonical blocks are indexed on notification, without waiting for the poll.
        let more = chain(Some(&headers[2]), &[100; 2], 0);
        insert_canonical(&factory, &more);
        let block = RecoveredBlock::new_unhashed(
            Block { header: more[1].clone_header(), body: Default::default() },
            vec![],
        );
        let new = Arc::new(Chain::new([block], Default::default(), Default::default()));
        notifications.send(CanonStateNotification::Commit { new }).unwrap();
        let heads = wait_for_heads(&reported, 2).await;
        assert_eq!(heads[1].0, Head { total_difficulty: U256::from(500), ..head(&more[1]) });
        assert_eq!(store.header_td(more[1].hash()).unwrap(), Some(U256::from(500)));
        // Nothing is reported before its total difficulty is stored, and in the chain's order.
        for (head, stored) in &heads {
            assert_eq!(*stored, Some(head.total_difficulty));
        }
        assert!(heads.windows(2).all(|pair| pair[0].0.number < pair[1].0.number));

        // Shutdown waits for the indexer to stop.
        let stopped = tokio::task::spawn_blocking(move || {
            executor.graceful_shutdown_with_timeout(Duration::from_secs(10))
        })
        .await
        .unwrap();
        assert!(stopped);
    }

    #[test]
    fn index_batch_reports_the_head_once_after_storing_it() {
        let (factory, store) = test_store();
        let (reported, on_head) = recorder(&store);
        let mut last = None;
        assert!(!index_batch(&store, &on_head, &mut last));
        assert!(reported.lock().unwrap().is_empty());

        let headers = chain(None, &[100; 3], 0);
        insert_canonical(&factory, &headers);
        assert!(index_batch(&store, &on_head, &mut last));
        let expected = Head { total_difficulty: U256::from(300), ..head(&headers[2]) };
        assert_eq!(*reported.lock().unwrap(), [(expected, Some(U256::from(300)))]);
        assert!(!index_batch(&store, &on_head, &mut last));
        assert_eq!(reported.lock().unwrap().len(), 1);

        // A backfill writes blocks with their total difficulties: the indexer finds nothing to
        // store and reports the new head all the same, once.
        let more = chain(Some(&headers[2]), &[100; 2], 0);
        insert_canonical(&factory, &more);
        store.insert(more[0].hash(), U256::from(400)).unwrap();
        store.insert(more[1].hash(), U256::from(500)).unwrap();
        assert!(!index_batch(&store, &on_head, &mut last));
        let expected = Head { total_difficulty: U256::from(500), ..head(&more[1]) };
        assert_eq!(reported.lock().unwrap()[1], (expected, Some(U256::from(500))));
        assert!(!index_batch(&store, &on_head, &mut last));
        assert_eq!(reported.lock().unwrap().len(), 2);
    }

    #[test]
    fn chain_total_difficulties_stop_at_a_broken_link() {
        let headers = chain(None, &[10, 20, 30], 0);
        let tds = chain_total_difficulties(None, &headers);
        assert_eq!(
            tds,
            vec![
                (headers[0].hash(), U256::from(10)),
                (headers[1].hash(), U256::from(30)),
                (headers[2].hash(), U256::from(60))
            ]
        );
        // Resuming above a frontier.
        let tds =
            chain_total_difficulties(Some((headers[0].hash(), U256::from(10))), &headers[1..]);
        assert_eq!(
            tds,
            vec![(headers[1].hash(), U256::from(30)), (headers[2].hash(), U256::from(60))]
        );
        // The frontier is not the parent of the first header: nothing is derived from it.
        assert!(
            chain_total_difficulties(Some((B256::ZERO, U256::from(10))), &headers[1..]).is_empty()
        );
        // The chain changed under the indexer after the first header.
        let mut reorged = headers.clone();
        reorged[2] = chain(Some(&headers[0]), &[1, 2], 1).remove(1);
        let tds = chain_total_difficulties(None, &reorged);
        assert_eq!(
            tds,
            vec![(headers[0].hash(), U256::from(10)), (headers[1].hash(), U256::from(30))]
        );
    }
}
