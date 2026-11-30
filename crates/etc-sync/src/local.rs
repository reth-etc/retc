//! The node's own blocks reach the driver through [`pair`]'s [`LocalInput`]; the producer's
//! [`LocalBlocks`] reads back the sync phase, uncle candidates and counters, and the RPC the
//! driver's view and the engine's recent blocks ([`RecentBlocks`]). Design:
//! `docs/architecture/sync.md`, "Following the tip".

use crate::report::{SyncView, SyncViewTx};
use alloy_consensus::BlockHeader;
use alloy_primitives::{
    map::{AddressSet, B256Map},
    Address, B256,
};
use etc_consensus::uncles::MAX_UNCLE_DEPTH;
use reth_ethereum_primitives::Block;
use reth_primitives_traits::{RecoveredBlock, SealedBlock, SealedHeader};
use std::{
    collections::VecDeque,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex, MutexGuard, PoisonError,
    },
};
use tokio::sync::{futures::Notified, mpsc, watch, Notify};

/// Makes the two ends of the local-block input, whose queue holds at most `capacity` blocks (at
/// least one).
pub fn pair(capacity: usize) -> (LocalBlocks, LocalInput) {
    let (blocks, received) = mpsc::channel(capacity.max(1));
    let (phase, phase_rx) = watch::channel(SyncPhase::default());
    let candidates = UncleCandidates::default();
    let stats = Arc::new(LocalStats::default());
    let (view, recent) = (SyncViewTx::default(), RecentBlocks::default());
    let producer = LocalBlocks {
        blocks,
        phase: phase_rx,
        candidates: candidates.clone(),
        stats: stats.clone(),
        view: view.subscribe(),
        recent: recent.clone(),
    };
    let local_authors = AddressSet::default();
    let input =
        LocalInput { blocks: received, phase, candidates, stats, local_authors, view, recent };
    (producer, input)
}

/// What the driver says about its sync, for the mining gate.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SyncPhase {
    /// Resolving a peer's head or following a sync target.
    Syncing,
    /// Not syncing, and no sync has finished yet.
    #[default]
    Idle,
    /// A sync reached its target or a peer's block became the head: only a backfill run pauses
    /// mining from now on.
    Latched,
}

/// The producer's end: submits sealed blocks to the driver and reads what it shares.
#[derive(Debug, Clone)]
pub struct LocalBlocks {
    blocks: mpsc::Sender<SealedBlock<Block>>,
    phase: watch::Receiver<SyncPhase>,
    candidates: UncleCandidates,
    stats: Arc<LocalStats>,
    view: watch::Receiver<SyncView>,
    recent: RecentBlocks,
}

impl LocalBlocks {
    /// Queues `block` for the driver. `false` when the queue is full or the driver is gone: the
    /// block is not imported.
    pub fn submit(&self, block: SealedBlock<Block>) -> bool {
        self.blocks.try_send(block).is_ok()
    }

    /// The driver's sync phase.
    pub fn sync_phase(&self) -> watch::Receiver<SyncPhase> {
        self.phase.clone()
    }

    /// The blocks a template may include as uncles.
    pub const fn uncle_candidates(&self) -> &UncleCandidates {
        &self.candidates
    }

    /// What became of the submitted blocks so far.
    pub fn stats(&self) -> LocalCounts {
        self.stats.counts()
    }

    /// The driver's view of its sync.
    pub fn sync_view(&self) -> watch::Receiver<SyncView> {
        self.view.clone()
    }

    /// The blocks the engine executed last.
    pub const fn recent_blocks(&self) -> &RecentBlocks {
        &self.recent
    }
}

/// The driver's end. A driver without one, or whose producers are all dropped, imports no local
/// block and goes on.
#[derive(Debug)]
pub struct LocalInput {
    blocks: mpsc::Receiver<SealedBlock<Block>>,
    phase: watch::Sender<SyncPhase>,
    candidates: UncleCandidates,
    stats: Arc<LocalStats>,
    local_authors: AddressSet,
    view: SyncViewTx,
    recent: RecentBlocks,
}

impl LocalInput {
    /// Sets the local authors, the configured etherbase and `--txpool.locals`: the driver's fork
    /// choice keeps or takes their blocks at a full tie.
    #[must_use]
    pub fn with_local_authors(mut self, authors: impl IntoIterator<Item = Address>) -> Self {
        self.local_authors = authors.into_iter().collect();
        self
    }

    /// Whether `author` is one of the local authors.
    pub fn is_local_author(&self, author: &Address) -> bool {
        self.local_authors.contains(author)
    }

    /// The next submitted block; `None` once every producer is dropped and the queue is empty.
    /// Cancel-safe.
    pub(crate) async fn recv(&mut self) -> Option<SealedBlock<Block>> {
        self.blocks.recv().await
    }

    /// Publishes `Syncing` or `Idle` unless the phase has latched. Receivers see a change only
    /// when the phase differs.
    pub(crate) fn follow_sync(&self, syncing: bool) {
        let next = if syncing { SyncPhase::Syncing } else { SyncPhase::Idle };
        self.phase.send_if_modified(|phase| {
            let changed = *phase != SyncPhase::Latched && *phase != next;
            if changed {
                *phase = next;
            }
            changed
        });
    }

    /// Latches the phase for good.
    pub(crate) fn latch(&self) {
        self.phase.send_if_modified(|phase| {
            let changed = *phase != SyncPhase::Latched;
            *phase = SyncPhase::Latched;
            changed
        });
    }

    /// The blocks a template may include as uncles.
    pub const fn uncle_candidates(&self) -> &UncleCandidates {
        &self.candidates
    }

    /// Counts one submitted block's `outcome`.
    pub(crate) fn record(&self, outcome: LocalOutcome) {
        self.stats.record(outcome);
    }

    /// Where the driver publishes its view.
    pub(crate) const fn view(&self) -> &SyncViewTx {
        &self.view
    }

    /// Where the engine's executed blocks are kept.
    pub(crate) const fn recent_blocks(&self) -> &RecentBlocks {
        &self.recent
    }
}

/// How many executed blocks [`RecentBlocks`] keeps.
pub const RECENT_BLOCKS: usize = 128;

/// The last [`RECENT_BLOCKS`] blocks the engine executed, canonical or not, oldest first: Reth's
/// provider does not see the side blocks the engine holds, and RPC serves them from here.
#[derive(Debug, Clone, Default)]
pub struct RecentBlocks(Arc<Mutex<VecDeque<Arc<RecoveredBlock<Block>>>>>);

impl RecentBlocks {
    /// Keeps `block`, dropping the oldest beyond [`RECENT_BLOCKS`].
    pub fn insert(&self, block: Arc<RecoveredBlock<Block>>) {
        let mut blocks = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        if blocks.len() == RECENT_BLOCKS {
            blocks.pop_front();
        }
        blocks.push_back(block);
    }

    /// The kept block `hash`.
    pub fn get(&self, hash: B256) -> Option<Arc<RecoveredBlock<Block>>> {
        let blocks = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        blocks.iter().rev().find(|block| block.hash() == hash).cloned()
    }
}

/// Headers a template may include as uncles, by hash, shared between the driver and the miner.
/// A [`Notify`] wakes the one waiter when a header is added.
#[derive(Debug, Clone, Default)]
pub struct UncleCandidates(Arc<Candidates>);

#[derive(Debug, Default)]
struct Candidates {
    headers: Mutex<B256Map<SealedHeader>>,
    added: Notify,
}

impl UncleCandidates {
    /// Adds `headers`, and wakes the waiter when one of them is new.
    pub fn insert_many(&self, headers: impl IntoIterator<Item = SealedHeader>) {
        let mut added = false;
        {
            let mut held = self.lock();
            for header in headers {
                added |= held.insert(header.hash(), header).is_none();
            }
        }
        if added {
            self.0.added.notify_one();
        }
    }

    /// The candidates, lowest number first (ties by hash), so a selection over them is
    /// deterministic.
    pub fn snapshot(&self) -> Vec<SealedHeader> {
        let mut headers: Vec<_> = self.lock().values().cloned().collect();
        headers.sort_unstable_by_key(|header| (header.number(), header.hash()));
        headers
    }

    /// Drops every candidate with `number + 7 <= head_number`, where `head_number` is the head's
    /// number (not the next block's, as uncle selection uses): a coarse bound on the store.
    pub fn prune(&self, head_number: u64) {
        self.lock().retain(|_, header| header.number() + MAX_UNCLE_DEPTH + 1 > head_number);
    }

    /// Completes after the next addition, or at once when one happened since the last wake-up.
    pub fn notified(&self) -> Notified<'_> {
        self.0.added.notified()
    }

    // A panic while the lock was held leaves a map that is still well formed.
    fn lock(&self) -> MutexGuard<'_, B256Map<SealedHeader>> {
        self.0.headers.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// What became of a submitted block, as [`LocalStats`] counts it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum LocalOutcome {
    /// Imported and made the head.
    Head,
    /// Imported and kept as a side block.
    Side,
    /// The engine held it already.
    AlreadyHeld,
    /// Dropped because a backfill run was active.
    DroppedBackfill,
    /// Dropped because its parent or the parent's total difficulty is unknown.
    MissingParent,
    /// Dropped as invalid or on an error.
    Failed,
}

/// The driver's counters of submitted blocks, shared by both ends of the [`pair`]: one per
/// [`LocalOutcome`], at its discriminant, in the order of [`LocalCounts`].
#[derive(Debug, Default)]
struct LocalStats([AtomicU64; 6]);

impl LocalStats {
    fn record(&self, outcome: LocalOutcome) {
        self.0[outcome as usize].fetch_add(1, Ordering::Relaxed);
    }

    fn counts(&self) -> LocalCounts {
        let [head, side, already_held, dropped_backfill, missing_parent, failed] =
            self.0.each_ref().map(|counter| counter.load(Ordering::Relaxed));
        LocalCounts { head, side, already_held, dropped_backfill, missing_parent, failed }
    }
}

/// How many submitted blocks ended each way, since the [`pair`] was made.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct LocalCounts {
    /// Imported and made the head.
    pub head: u64,
    /// Imported and kept as a side block (including a better block the engine did not make the
    /// head at once).
    pub side: u64,
    /// Dropped because the engine held them already.
    pub already_held: u64,
    /// Dropped because a backfill run was active when the driver took them, or the engine
    /// buffered them while syncing.
    pub dropped_backfill: u64,
    /// Dropped because the parent or its total difficulty is unknown.
    pub missing_parent: u64,
    /// Dropped as invalid or on an error.
    pub failed: u64,
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_consensus::Header;
    use alloy_primitives::B256;
    use std::time::Duration;
    use tokio::time::timeout;

    fn hashes(headers: &[SealedHeader]) -> Vec<B256> {
        headers.iter().map(SealedHeader::hash).collect()
    }

    fn header(number: u64) -> SealedHeader {
        SealedHeader::seal_slow(Header { number, ..Default::default() })
    }

    #[test]
    fn recent_blocks_keep_the_newest_and_find_them_by_hash() {
        let recent = RecentBlocks::default();
        let blocks: Vec<_> = (0..=RECENT_BLOCKS as u64)
            .map(|number| {
                let header = Header { number, ..Default::default() };
                let block = Block { header, body: Default::default() };
                Arc::new(RecoveredBlock::new_unhashed(block, vec![]))
            })
            .collect();
        for block in &blocks {
            recent.insert(block.clone());
        }
        let number = |block: &RecoveredBlock<Block>| recent.get(block.hash()).map(|b| b.number);
        assert_eq!(number(&blocks[0]), None);
        assert_eq!(number(&blocks[1]), Some(1));
        assert_eq!(number(&blocks[RECENT_BLOCKS]), Some(RECENT_BLOCKS as u64));
    }

    #[test]
    fn uncle_candidates_prune_at_head_number_plus_seven() {
        let head = 20;
        let candidates = UncleCandidates::default();
        let (dropped, kept) = (header(head - 7), header(head - 6));
        candidates.insert_many([dropped, kept.clone()]);

        candidates.prune(head);

        assert_eq!(hashes(&candidates.snapshot()), [kept.hash()]);
    }

    #[tokio::test]
    async fn inserting_candidates_notifies() {
        let (blocks, input) = pair(1);
        let candidates = blocks.uncle_candidates();
        let woken = candidates.notified();
        input.uncle_candidates().insert_many([header(1)]);
        timeout(Duration::from_secs(5), woken).await.expect("the waiter was not woken");
        assert_eq!(candidates.snapshot().len(), 1);

        // A header already held wakes nobody.
        input.uncle_candidates().insert_many([header(1)]);
        let again = timeout(Duration::from_millis(50), candidates.notified()).await;
        assert!(again.is_err(), "a known header woke the waiter");
    }

    #[test]
    fn sync_phase_starts_idle() {
        let (blocks, input) = pair(1);
        assert_eq!(*blocks.sync_phase().borrow(), SyncPhase::Idle);
        input.latch();
        assert_eq!(*blocks.sync_phase().borrow(), SyncPhase::Latched);
    }

    #[test]
    fn a_latched_phase_ignores_the_sync() {
        let (blocks, input) = pair(1);
        let mut phase = blocks.sync_phase();
        input.follow_sync(false);
        assert!(!phase.has_changed().unwrap(), "an unchanged phase notified");
        input.follow_sync(true);
        assert_eq!(*phase.borrow_and_update(), SyncPhase::Syncing);
        input.latch();
        input.follow_sync(true);
        input.follow_sync(false);
        assert_eq!(*phase.borrow_and_update(), SyncPhase::Latched);
    }

    #[test]
    fn a_full_local_queue_refuses_submit() {
        let (blocks, _input) = pair(1);
        let block = SealedBlock::seal_slow(Block::default());
        assert!(blocks.submit(block.clone()));
        assert!(!blocks.submit(block), "a full queue took a block");
    }

    #[test]
    fn a_dropped_driver_refuses_submit() {
        let (blocks, input) = pair(1);
        drop(input);
        assert!(!blocks.submit(SealedBlock::seal_slow(Block::default())));
    }
}
