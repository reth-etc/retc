//! The link between the proof-of-work driver and the engine's backfill ([`crate::backfill`]), and
//! the distance rules they share ([`is_far`], [`min_chunk`], [`CHUNK`]) over the engine's
//! threshold ([`etc_engine::BACKFILL_THRESHOLD`]).
//!
//! [`pair`] makes the two ends over shared state; the tasks never call each other. The
//! [`DriverEnd`] offers the chunk (at most one verified [`Chunk`]), registers the local chain,
//! subscribes to the verdicts and reads the active flag; the [`BackfillEnd`] begins
//! and finishes runs ([`ActiveRun`]: the verdict is sent before the flag goes down, and both
//! before the engine hears the run finished) and takes the chunk.
//!
//! Design: `docs/architecture/sync.md`, sections "One chunk", "The backfill" and "Verdicts".

use alloy_primitives::{B256, U256};
use etc_consensus::RequiredBlocks;
use reth_primitives_traits::SealedHeader;
use reth_provider::ProviderResult;
use reth_stages_api::PipelineTarget;
#[cfg(any(test, feature = "test-utils"))]
use std::sync::atomic::AtomicU64;
use std::{
    fmt,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, OnceLock, RwLock,
    },
};
use tokio::sync::broadcast;
use tracing::debug;

#[cfg(any(test, feature = "test-utils"))]
mod registry;
#[cfg(any(test, feature = "test-utils"))]
pub use registry::LinkRegistry;

/// Whether a head numbered `head` is far from a local head numbered `local`: whether the engine
/// will start a backfill for it (its parent is more than `threshold` above `local`). The exact
/// complement of a near head.
pub const fn is_far(local: u64, head: u64, threshold: u64) -> bool {
    head > local.saturating_add(threshold).saturating_add(1)
}

/// Headers a far sync moves at a time, the most a chunk extending the local chain holds. The
/// driver advances in chunks anchored to the local chain, so no number a peer chose decides what
/// is downloaded, held or checked.
pub const CHUNK: u64 = 100_000;

/// The deepest below the local head, in blocks, a far chain may fork and still be followed (five
/// chunks). It bounds the far walk's memory and what a lying claimant can make the node
/// download; a deeper fork needs the operator. Design: `docs/architecture/sync.md`, "The
/// common-ancestor search".
pub const MAX_FORK_DEPTH: u64 = 500_000;

/// How many blocks below the local head a near fork may attach and still have its work verified:
/// about two weeks of blocks on Ethereum Classic. A deliberate bound on what the walk downloads
/// to rank one claim; a deeper valid reorg needs operator action. It is also the history a
/// pruned node keeps (`etc_node::pruning_defaults`): the deepest unwind Retc performs on its own.
pub const FORK_VERIFY_DEPTH: u64 = 90_000;

/// The smallest chunk, in headers, that still makes the engine start a backfill for its tip
/// whatever its `threshold` ([`is_far`]); a smaller one the engine downloads live, with no total
/// difficulty check.
pub const fn min_chunk(threshold: u64) -> u64 {
    threshold.saturating_add(2)
}

/// The local chain as the driver sees it: the canonical head including the blocks the engine
/// holds in memory, and its total difficulty. The driver registers one
/// ([`DriverEnd::register_local_chain`]).
pub trait LocalChain: Send + Sync + fmt::Debug {
    /// The canonical head and its total difficulty, which is `None` while the indexer has not
    /// reached it.
    fn head_td(&self) -> ProviderResult<(SealedHeader, Option<U256>)>;
}

/// Why a backfill ended without doing anything for its target, or what it did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VerdictKind {
    /// No chunk was handed over for the target (or the one handed over is for another tip).
    NoChunk,
    /// The chunk is not what its checks say it is (a header does not link to the one below it, its
    /// top is not the target). Declined before the database is touched.
    Inconsistent,
    /// The chunk does not connect to the database: a gap between the database tip and its lowest
    /// header, or it attaches to a chain the database no longer has.
    Unattached,
    /// The run rolled the node back to an interrupted fork's base (`recover_fork`) and the chunk
    /// was anchored above it: it no longer attaches, through nobody's fault.
    RolledBack,
    /// The chunk holds a block with another hash than the one required at its number
    /// ([`etc_consensus::RequiredBlocks`]): the backfill's own defence, nothing is written.
    RequiredBlock {
        /// The required number the chunk breaks.
        number: u64,
    },
    /// The chunk's covered prefix, or a block the database holds, is another than the one required
    /// at its number: the node's own chain, not the peer's, so nobody is blamed. Nothing is
    /// written.
    RequiredBlockLocal {
        /// The required number the local chain breaks.
        number: u64,
    },
    /// The chunk does not beat the local head any more (or by now never did).
    Lighter,
    /// The local head or its total difficulty could not be read.
    LocalUnknown,
    /// The pipeline refused the unwind to the attachment (pruned history, a stage that cannot).
    UnwindRefused(String),
    /// Reading the database failed before anything was written.
    Io(String),
    /// The pipeline met an invalid block while syncing the chunk and unwound, also after a stall.
    /// The node rests below it, on the block the chunk was cut to, or on Finish.
    Unwound {
        /// The block that made the pipeline unwind.
        bad_block: B256,
    },
    /// No stage of the pipeline moved for `BACKFILL_STALL` while it synced the chunk (a body
    /// nobody served): the headers above the last stored body went, and the node rests on that
    /// body or on Finish. Not a proof of fault: nothing is marked invalid.
    Stalled {
        /// The first block the Bodies stage had not stored: the body that did not come is at or
        /// above it (the downloader hands bodies over in batches, in order).
        block: u64,
    },
    /// The target was reached. Not a failure: it lets the driver send its update at once.
    Reached,
}

/// The block below a [`Chunk`]'s first header: a block of the local chain, with its total
/// difficulty.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ChunkBase {
    /// The block's number.
    pub number: u64,
    /// The block's hash, the parent hash of the chunk's first header.
    pub hash: B256,
    /// The block's total difficulty: what the chunk's work is added to.
    pub td: U256,
}

/// Why a [`Chunk`] could not be built.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ChunkError {
    /// No headers.
    #[error("a chunk has no headers")]
    Empty,
    /// The first header is not the child of the base.
    #[error("the first header does not build on the chunk's base")]
    NotOnBase,
    /// The header at this number does not build on the one below it.
    #[error("the header at {0} does not build on the one below it")]
    NotLinked(u64),
}

/// Seconds since the Unix epoch.
pub fn unix_now() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |elapsed| elapsed.as_secs())
}

/// A run of consecutive headers of a far chain, linked to the local chain and seal-verified, handed
/// from the driver to the backfill ([`DriverEnd::offer_chunk`]). "Sealed" is a type invariant:
/// only the driver's `chain::anchor_chunk` makes one, after the seals were verified. Not `Clone`:
/// ownership moves.
pub struct Chunk {
    base: ChunkBase,
    headers: Vec<SealedHeader>,
    work: U256,
    /// How many of the first headers are the local chain's own, not the peer's.
    covered: usize,
}

/// The sum of the difficulties of `headers`, saturating.
pub(crate) fn work_of(headers: &[SealedHeader]) -> U256 {
    headers.iter().fold(U256::ZERO, |sum, header| sum.saturating_add(header.difficulty))
}

impl Chunk {
    /// Builds a chunk over `base` from `headers` (ascending). They must be consecutive, linked by
    /// parent hash, and the first must build on `base`. The seals are the caller's: see the type's
    /// documentation.
    pub(crate) fn new(base: ChunkBase, headers: Vec<SealedHeader>) -> Result<Self, ChunkError> {
        let first = headers.first().ok_or(ChunkError::Empty)?;
        if first.number != base.number.saturating_add(1) || first.parent_hash != base.hash {
            return Err(ChunkError::NotOnBase);
        }
        for [parent, child] in headers.array_windows() {
            if child.number != parent.number.saturating_add(1) || child.parent_hash != parent.hash()
            {
                return Err(ChunkError::NotLinked(child.number));
            }
        }
        let work = work_of(&headers);
        Ok(Self { base, headers, work, covered: 0 })
    }

    /// Marks the first `covered` headers as the local chain's own blocks (the engine held them in
    /// memory and the driver put them below the peer's headers). Only [`Self::headers`] past them
    /// are the peer's. At most the chunk's length.
    pub(crate) fn with_covered(mut self, covered: usize) -> Self {
        self.covered = covered.min(self.headers.len());
        self
    }

    /// How many of the first headers are the local chain's own, see `Self::with_covered`.
    pub const fn covered(&self) -> usize {
        self.covered
    }

    /// The block below the first header.
    pub const fn base(&self) -> &ChunkBase {
        &self.base
    }

    /// The headers, ascending.
    pub fn headers(&self) -> &[SealedHeader] {
        &self.headers
    }

    /// The highest header: the target of the chunk.
    pub fn tip(&self) -> &SealedHeader {
        self.headers.last().expect("a chunk has headers")
    }

    /// How many headers.
    pub const fn len(&self) -> usize {
        self.headers.len()
    }

    /// Never: a chunk has at least one header.
    pub const fn is_empty(&self) -> bool {
        self.headers.is_empty()
    }

    /// The sum of the difficulties of the headers (saturating).
    pub const fn work(&self) -> U256 {
        self.work
    }

    /// The total difficulty of the tip: the base's plus the work.
    pub const fn tip_td(&self) -> U256 {
        self.base.td.saturating_add(self.work)
    }

    /// The header numbered `number`, if the chunk has it.
    pub fn header(&self, number: u64) -> Option<&SealedHeader> {
        let first = self.headers.first()?.number;
        let index = usize::try_from(number.checked_sub(first)?).ok()?;
        self.headers.get(index)
    }

    /// The total difficulty of the block numbered `number`, for `number` from the base up to the
    /// tip: the base's for the base itself, else the base's plus the difficulties of the headers
    /// up to it.
    pub fn td_through(&self, number: u64) -> Option<U256> {
        if number == self.base.number {
            return Some(self.base.td);
        }
        let last = self.header(number)?.number;
        Some(
            self.headers
                .iter()
                .take_while(|header| header.number <= last)
                .fold(self.base.td, |sum, header| sum.saturating_add(header.difficulty)),
        )
    }
}

impl fmt::Debug for Chunk {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Chunk")
            .field("len", &self.len())
            .field("base", &self.base.number)
            .field("tip", &self.tip().number)
            .finish()
    }
}

/// What a backfill run says about its target, to the driver ([`ActiveRun::finish`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Verdict {
    /// The head the engine asked the backfill to sync to.
    pub target: B256,
    /// What happened.
    pub kind: VerdictKind,
}

/// Capacity of the verdict channel: a run sends one verdict; a driver that lags gives its target
/// up.
const VERDICT_CAPACITY: usize = 16;

#[derive(Debug)]
struct Inner {
    verdicts: broadcast::Sender<Verdict>,
    local: OnceLock<Arc<dyn LocalChain>>,
    /// Steps the backfill took, which the tests count to tell which route a run took.
    #[cfg(any(test, feature = "test-utils"))]
    progress: AtomicU64,
    /// Whether a run is outstanding: raised by [`BackfillEnd::begin`], lowered only by
    /// [`ActiveRun::finish`]. See [`ActiveRun`].
    active: AtomicBool,
    /// The verified chunk the driver handed over and the backfill has not taken. Never held across
    /// an await.
    chunk: std::sync::Mutex<Option<Chunk>>,
    /// Set by [`pair`]; only `DriverEnd::replace_required` (tests) writes it again.
    required: RwLock<RequiredBlocks>,
}

impl Inner {
    fn new(required: RequiredBlocks) -> Arc<Self> {
        Arc::new(Self {
            verdicts: broadcast::channel(VERDICT_CAPACITY).0,
            local: OnceLock::new(),
            #[cfg(any(test, feature = "test-utils"))]
            progress: AtomicU64::new(0),
            active: AtomicBool::new(false),
            chunk: std::sync::Mutex::new(None),
            required: RwLock::new(required),
        })
    }

    fn slot(&self) -> std::sync::MutexGuard<'_, Option<Chunk>> {
        // A panic while held leaves a whole `Option`, never a half-written chunk: a poisoned lock
        // is as good as a healthy one.
        self.chunk.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn required(&self) -> RequiredBlocks {
        self.required.read().unwrap_or_else(std::sync::PoisonError::into_inner).clone()
    }
}

/// The two ends of one link over `required`, the node's one set of required blocks: fixed here,
/// for the driver, the backfill and the consensus alike.
pub fn pair(required: RequiredBlocks) -> (DriverEnd, BackfillEnd) {
    let inner = Inner::new(required);
    (DriverEnd { inner: inner.clone() }, BackfillEnd { inner })
}

/// The chunk slot already holds a chunk: the offer is refused and the held chunk stays.
#[derive(Debug, thiserror::Error)]
#[error("the link holds the chunk for {held}; the offer of {offered} is refused")]
pub struct OfferRefused {
    /// The tip of the chunk in the slot.
    pub held: B256,
    /// The tip of the chunk offered.
    pub offered: B256,
    /// The chunk offered, given back.
    pub chunk: Chunk,
}

/// A different local chain is registered in the link already.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("a local chain is registered in this link already")]
pub struct LocalChainRegistered;

/// The driver's end of the link: it offers chunks, registers the local chain, and reads the
/// verdicts and the active flag. Clones share the state (the resolver tasks are
/// part of the driver).
#[derive(Debug, Clone)]
pub struct DriverEnd {
    inner: Arc<Inner>,
}

impl DriverEnd {
    /// Puts `chunk` in the slot. The slot holds one chunk: when it is occupied, whatever the tips
    /// are, the offer is refused and the chunk comes back in the error. It does not look at the
    /// active flag; that is the driver's check.
    pub fn offer_chunk(&self, chunk: Chunk) -> Result<(), OfferRefused> {
        let mut slot = self.inner.slot();
        if let Some(held) = slot.as_ref().map(|held| held.tip().hash()) {
            return Err(OfferRefused { held, offered: chunk.tip().hash(), chunk });
        }
        *slot = Some(chunk);
        Ok(())
    }

    /// Drops whatever chunk the slot holds.
    pub fn drop_chunk(&self) {
        *self.inner.slot() = None;
    }

    /// The tip hash of the chunk in the slot, if there is one.
    pub fn chunk_tip(&self) -> Option<B256> {
        self.inner.slot().as_ref().map(|chunk| chunk.tip().hash())
    }

    /// Registers the local chain the backfill compares against. `Ok` when nothing is registered
    /// or `chain` is the registered handle itself (same address); another chain is refused and the
    /// first stays.
    pub fn register_local_chain(
        &self,
        chain: Arc<dyn LocalChain>,
    ) -> Result<(), LocalChainRegistered> {
        let Err(chain) = self.inner.local.set(chain) else { return Ok(()) };
        match self.inner.local.get() {
            Some(held) if std::ptr::addr_eq(Arc::as_ptr(held), Arc::as_ptr(&chain)) => Ok(()),
            _ => Err(LocalChainRegistered),
        }
    }

    /// The required blocks, fixed when the link was made.
    pub fn required(&self) -> RequiredBlocks {
        self.inner.required()
    }

    /// A receiver of the verdicts sent from now on. The driver subscribes once, when it starts.
    pub fn subscribe(&self) -> broadcast::Receiver<Verdict> {
        self.inner.verdicts.subscribe()
    }

    /// The count of steps the backfill took. It only grows.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn progress(&self) -> u64 {
        self.inner.progress.load(Ordering::SeqCst)
    }

    /// Whether a backfill run is queued or running: the driver starts no resolution then.
    pub fn is_active(&self) -> bool {
        self.inner.active.load(Ordering::SeqCst)
    }
}

/// The backfill's end of the link: it begins and finishes runs, takes the chunk, reads the local
/// chain and the required blocks. One backfill holds it.
#[derive(Debug)]
pub struct BackfillEnd {
    inner: Arc<Inner>,
}

impl BackfillEnd {
    /// The engine asked for a run: the link is active until the token is finished. Idempotent on
    /// the flag (a second `begin` before a `finish` leaves it up).
    pub fn begin(&self, target: PipelineTarget) -> ActiveRun {
        if self.inner.active.swap(true, Ordering::SeqCst) {
            debug!(target: "etc::backfill", "a run began while the link was active already");
        }
        ActiveRun { inner: self.inner.clone(), target }
    }

    /// Takes the chunk out of the slot when its tip is `tip`: ownership moves to the caller. A
    /// chunk for another tip stays where it is.
    pub fn take_chunk(&self, tip: B256) -> Option<Chunk> {
        let mut slot = self.inner.slot();
        slot.take_if(|chunk| chunk.tip().hash() == tip)
    }

    /// Reads the chunk in the slot with `f` when its tip is `tip`, without taking it.
    pub fn peek_chunk<R>(&self, tip: B256, f: impl FnOnce(&Chunk) -> R) -> Option<R> {
        self.inner.slot().as_ref().filter(|chunk| chunk.tip().hash() == tip).map(f)
    }

    /// Drops the chunk in the slot when its tip is `tip` (the run condemned it); another stays.
    pub fn discard_chunk(&self, tip: B256) {
        let mut slot = self.inner.slot();
        if slot.as_ref().is_some_and(|chunk| chunk.tip().hash() == tip) {
            *slot = None;
        }
    }

    /// The registered local chain, if the driver has started.
    pub fn local_chain(&self) -> Option<&Arc<dyn LocalChain>> {
        self.inner.local.get()
    }

    /// The required blocks, fixed when the link was made.
    pub fn required(&self) -> RequiredBlocks {
        self.inner.required()
    }

    /// Counts one step of the backfill (an unwind done, a chunk written, a chunk indexed). The
    /// count exists only for the tests; it does nothing otherwise.
    #[cfg_attr(not(any(test, feature = "test-utils")), allow(clippy::missing_const_for_fn))]
    pub fn record_progress(&self) {
        #[cfg(any(test, feature = "test-utils"))]
        self.inner.progress.fetch_add(1, Ordering::SeqCst);
    }
}

/// One run of the backfill, from the engine's `Start` to its end; the only way to raise the
/// link's active flag is [`BackfillEnd::begin`] and the only way to publish a verdict and lower it
/// is [`Self::finish`].
///
/// ```text
/// Idle --begin(target)--> Queued --task spawned--> Running --finish(kind)--> Idle
/// ```
///
/// At most one run is outstanding (Reth emits `Start` only while its backfill is idle). There is
/// no `Drop`: a token dropped without `finish` (a pending `Start` replaced by another, a dropped
/// run, a panicked task) leaves the flag as it was, and a lowering `Drop` would break the
/// replaced-pending case.
#[derive(Debug)]
#[must_use = "a run ends only through `finish`"]
pub struct ActiveRun {
    inner: Arc<Inner>,
    target: PipelineTarget,
}

impl ActiveRun {
    /// What the engine asked the run to do.
    pub const fn target(&self) -> PipelineTarget {
        self.target
    }

    /// Ends the run: publishes `Verdict { target: head, kind }` (only for a `Sync(head)` target
    /// and `Some(kind)`), then lowers the flag, so a driver that sees the flag down can already
    /// receive it. Never blocks.
    pub fn finish(self, kind: Option<VerdictKind>) {
        debug_assert!(kind.is_none() || matches!(self.target, PipelineTarget::Sync(_)));
        if let (PipelineTarget::Sync(head), Some(kind)) = (self.target, kind) {
            // Lost when nobody listens, which is the case only before the driver exists.
            let _ = self.inner.verdicts.send(Verdict { target: head, kind });
        }
        self.inner.active.store(false, Ordering::SeqCst);
    }
}

#[cfg(test)]
impl Chunk {
    /// A chunk that was not checked, for the tests of what the backfill does with a malformed one.
    pub(crate) fn unchecked(base: ChunkBase, headers: Vec<SealedHeader>) -> Self {
        let work = work_of(&headers);
        Self { base, headers, work, covered: 0 }
    }
}

#[cfg(test)]
impl DriverEnd {
    /// Reads the chunk in the slot with `f` when its tip is `tip`, without taking it.
    pub(crate) fn peek_chunk<R>(&self, tip: B256, f: impl FnOnce(&Chunk) -> R) -> Option<R> {
        self.inner.slot().as_ref().filter(|chunk| chunk.tip().hash() == tip).map(f)
    }

    /// Replaces the required blocks.
    pub(crate) fn replace_required(&self, required: RequiredBlocks) {
        *self.inner.required.write().unwrap_or_else(std::sync::PoisonError::into_inner) = required;
    }

    /// The other end, for tests that play the engine's backfill.
    pub(crate) fn backfill_end(&self) -> BackfillEnd {
        BackfillEnd { inner: self.inner.clone() }
    }
}

#[cfg(test)]
impl BackfillEnd {
    /// Raises or lowers the flag with no run behind it: driver tests that play a backfill
    /// starting.
    pub(crate) fn force_active(&self, active: bool) {
        self.inner.active.store(active, Ordering::SeqCst);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_eips::BlockNumHash;
    use etc_engine::BACKFILL_THRESHOLD;
    use std::{assert_matches, path::Path};

    #[test]
    fn far_is_the_complement_of_what_the_engine_downloads_live() {
        let threshold = BACKFILL_THRESHOLD;
        // The engine backfills when the parent is more than `threshold` above its tip.
        assert!(!is_far(100, 100, threshold));
        assert!(!is_far(100, 100 + threshold + 1, threshold));
        assert!(is_far(100, 100 + threshold + 2, threshold));
        // A head below the local head is never far.
        assert!(!is_far(100, 0, threshold));
        assert!(!is_far(u64::MAX, u64::MAX, threshold));
    }

    #[tokio::test]
    async fn the_two_ends_share_verdicts_steps_and_activity() {
        let (driver, backfill) = pair(RequiredBlocks::none());
        let mut verdicts = driver.subscribe();
        let target = B256::repeat_byte(1);
        backfill.begin(PipelineTarget::Sync(target)).finish(Some(VerdictKind::NoChunk));
        assert_eq!(verdicts.recv().await.unwrap(), Verdict { target, kind: VerdictKind::NoChunk });
        assert_eq!(driver.progress(), 0);
        backfill.record_progress();
        backfill.record_progress();
        assert_eq!(driver.progress(), 2);
        assert!(!driver.is_active());
        let run = backfill.begin(PipelineTarget::Sync(target));
        assert!(driver.is_active());
        run.finish(None);
        assert!(!driver.is_active());
    }

    #[test]
    fn a_registry_pairs_the_two_sides_of_one_node_only() {
        let registry = LinkRegistry::default();
        let a = registry.driver_end(Path::new("/node-a/static_files"));
        let same = registry.backfill_end(Path::new("/node-a/static_files"));
        let b = registry.driver_end(Path::new("/node-b/static_files"));
        same.record_progress();
        assert_eq!(a.progress(), 1);
        assert_eq!(b.progress(), 0);
        // Each node has a chunk slot of its own, and the backfill end of a node sees its chunk.
        let (_, chunk) = a_chunk(3, 4);
        let tip = chunk.tip().hash();
        a.offer_chunk(chunk).unwrap();
        assert_eq!(a.chunk_tip(), Some(tip));
        assert_eq!(b.chunk_tip(), None);
        assert!(same.take_chunk(tip).is_some());
        assert_eq!(a.chunk_tip(), None);
        // Asking again, from either end, is the same link.
        assert_eq!(registry.driver_end(Path::new("/node-a/static_files")).progress(), 1);
    }

    use crate::test_utils::total_difficulty;
    use etc_consensus::test_utils::{valid_chain, STEADY_BLOCK_TIME};

    /// A chunk of `len` headers over a base of `base_len` blocks of a chain.
    fn a_chunk(base_len: usize, len: usize) -> (Vec<SealedHeader>, Chunk) {
        let all = valid_chain(None, base_len + len, STEADY_BLOCK_TIME, 0);
        let base = &all[base_len - 1];
        let base = ChunkBase {
            number: base.number,
            hash: base.hash(),
            td: total_difficulty(&all[..base_len]),
        };
        let chunk = Chunk::new(base, all[base_len..].to_vec()).unwrap();
        (all, chunk)
    }

    #[test]
    fn a_chunk_is_consecutive_linked_and_built_on_its_base() {
        let (all, chunk) = a_chunk(3, 5);
        assert_eq!((chunk.base().number, chunk.len(), chunk.tip().number), (2, 5, 7));
        assert_eq!(chunk.headers().len(), 5);
        assert_eq!(chunk.work(), total_difficulty(&all[3..]));
        assert_eq!(chunk.tip_td(), total_difficulty(&all));
        assert_eq!(chunk.header(2), None);
        assert_eq!(chunk.header(3).map(|h| h.hash()), Some(all[3].hash()));
        assert_eq!(chunk.header(8), None);
        // The total difficulty of every block from the base up, the base's own included.
        for number in 2..=7u64 {
            assert_eq!(
                chunk.td_through(number),
                Some(total_difficulty(&all[..=number as usize])),
                "{number}"
            );
        }
        assert_eq!(chunk.td_through(1), None);
        assert_eq!(chunk.td_through(8), None);
        assert!(format!("{chunk:?}").contains("tip: 7"));

        let base = *chunk.base();
        assert_eq!(Chunk::new(base, vec![]).unwrap_err(), ChunkError::Empty);
        // Not the child of the base: wrong hash, wrong number.
        let other = valid_chain(None, 8, STEADY_BLOCK_TIME, 9);
        assert_eq!(Chunk::new(base, other[3..].to_vec()).unwrap_err(), ChunkError::NotOnBase);
        assert_eq!(Chunk::new(base, all[4..].to_vec()).unwrap_err(), ChunkError::NotOnBase);
        // A gap, and a header of another chain in the middle.
        let mut gap = all[3..].to_vec();
        gap.remove(2);
        assert_eq!(Chunk::new(base, gap).unwrap_err(), ChunkError::NotLinked(6));
        let mut swapped = all[3..].to_vec();
        swapped[2] = other[5].clone();
        assert_eq!(Chunk::new(base, swapped).unwrap_err(), ChunkError::NotLinked(5));
    }

    #[test]
    fn the_slot_holds_one_chunk_by_its_tip_and_ownership_moves() {
        let (link, backfill) = pair(RequiredBlocks::none());
        assert_eq!(link.chunk_tip(), None);
        // A clone of the driver end (the resolver's) shares the slot and the flag.
        let clone = link.clone();
        let (_, shared) = a_chunk(3, 4);
        let shared_tip = shared.tip().hash();
        clone.offer_chunk(shared).unwrap();
        assert_eq!(link.chunk_tip(), Some(shared_tip));
        backfill.discard_chunk(shared_tip);
        assert_eq!(clone.chunk_tip(), None);
        let _run = backfill.begin(PipelineTarget::Sync(shared_tip));
        assert!(clone.is_active());
        let (_, first) = a_chunk(3, 4);
        let first_tip = first.tip().hash();
        link.offer_chunk(first).unwrap();
        assert_eq!(link.chunk_tip(), Some(first_tip));
        // Peeking reads without taking, for the right tip only.
        assert_eq!(backfill.peek_chunk(first_tip, |chunk| chunk.len()), Some(4));
        assert_eq!(backfill.peek_chunk(B256::repeat_byte(1), |chunk| chunk.len()), None);
        // A wrong tip takes nothing and leaves the chunk in place.
        assert!(backfill.take_chunk(B256::repeat_byte(1)).is_none());
        assert_eq!(link.chunk_tip(), Some(first_tip));
        // The right one moves it out: the slot is empty and a second take finds nothing.
        let taken = backfill.take_chunk(first_tip).unwrap();
        assert_eq!(taken.len(), 4);
        assert_eq!(link.chunk_tip(), None);
        assert!(backfill.take_chunk(first_tip).is_none());

        // A drop empties the slot, and dropping an empty one is a no-op.
        let (_, one) = a_chunk(3, 4);
        link.offer_chunk(one).unwrap();
        link.drop_chunk();
        assert_eq!(link.chunk_tip(), None);
        link.drop_chunk();
        // The backfill end drops a chunk only by its tip.
        let (_, two) = a_chunk(5, 6);
        let two_tip = two.tip().hash();
        link.offer_chunk(two).unwrap();
        backfill.discard_chunk(B256::repeat_byte(1));
        assert_eq!(link.chunk_tip(), Some(two_tip));
        backfill.discard_chunk(two_tip);
        assert_eq!(link.chunk_tip(), None);
    }

    #[test]
    fn an_offer_into_an_occupied_slot_is_refused_and_the_held_chunk_stays() {
        let (link, backfill) = pair(RequiredBlocks::none());
        let (_, a) = a_chunk(3, 4);
        let (_, b) = a_chunk(5, 6);
        let (a_tip, b_tip) = (a.tip().hash(), b.tip().hash());
        let (_, same_as_a) = a_chunk(3, 4);
        link.offer_chunk(a).unwrap();
        let refused = link.offer_chunk(b).unwrap_err();
        assert_eq!((refused.held, refused.offered), (a_tip, b_tip));
        assert_eq!(refused.chunk.tip().hash(), b_tip);
        assert!(refused.to_string().contains("refused"));
        assert_eq!(link.chunk_tip(), Some(a_tip));
        // The same tip again is refused too: nothing offers twice.
        let refused = link.offer_chunk(same_as_a).unwrap_err();
        assert_eq!((refused.held, refused.offered), (a_tip, a_tip));
        // Once the backfill took the chunk, the slot is free.
        assert!(backfill.take_chunk(a_tip).is_some());
        link.offer_chunk(refused.chunk).unwrap();
        assert_eq!(link.chunk_tip(), Some(a_tip));
    }

    #[derive(Debug)]
    struct NoChain;

    impl LocalChain for NoChain {
        fn head_td(&self) -> ProviderResult<(SealedHeader, Option<U256>)> {
            Err(reth_provider::ProviderError::HeaderNotFound(0.into()))
        }
    }

    #[test]
    fn a_second_local_chain_is_refused_and_the_same_one_is_accepted() {
        let (link, backfill) = pair(RequiredBlocks::none());
        assert!(backfill.local_chain().is_none());
        let x: Arc<dyn LocalChain> = Arc::new(NoChain);
        let y: Arc<dyn LocalChain> = Arc::new(NoChain);
        link.register_local_chain(x.clone()).unwrap();
        link.register_local_chain(x.clone()).unwrap();
        assert_eq!(link.register_local_chain(y), Err(LocalChainRegistered));
        assert!(Arc::ptr_eq(backfill.local_chain().unwrap(), &x));
    }

    #[test]
    fn a_run_publishes_its_verdict_then_goes_idle() {
        let (link, backfill) = pair(RequiredBlocks::none());
        let mut verdicts = link.subscribe();
        let head = B256::repeat_byte(7);
        let run = backfill.begin(PipelineTarget::Sync(head));
        assert_eq!(run.target(), PipelineTarget::Sync(head));
        assert!(link.is_active());
        run.finish(Some(VerdictKind::Lighter));
        assert_eq!(
            verdicts.try_recv().unwrap(),
            Verdict { target: head, kind: VerdictKind::Lighter }
        );
        assert!(!link.is_active());
        // No verdict, nothing sent.
        backfill.begin(PipelineTarget::Sync(head)).finish(None);
        assert_matches!(verdicts.try_recv(), Err(broadcast::error::TryRecvError::Empty));
        // An unwind target goes idle too.
        backfill.begin(PipelineTarget::Unwind(1)).finish(None);
        assert!(!link.is_active());
        assert_matches!(verdicts.try_recv(), Err(broadcast::error::TryRecvError::Empty));
    }

    #[test]
    fn a_dropped_run_leaves_the_link_active() {
        let (link, backfill) = pair(RequiredBlocks::none());
        let first = backfill.begin(PipelineTarget::Sync(B256::repeat_byte(1)));
        let second = backfill.begin(PipelineTarget::Sync(B256::repeat_byte(2)));
        drop(first);
        assert!(link.is_active());
        second.finish(None);
        assert!(!link.is_active());
    }

    #[test]
    fn the_smallest_chunk_makes_the_engine_backfill() {
        for threshold in [1u64, 5, BACKFILL_THRESHOLD] {
            // A chunk of `min_chunk` blocks from the local head is far; one block fewer is not.
            assert!(is_far(100, 100 + min_chunk(threshold), threshold));
            assert!(!is_far(100, 100 + min_chunk(threshold) - 1, threshold));
        }
    }

    fn num_hash(number: u64, byte: u8) -> BlockNumHash {
        BlockNumHash::new(number, B256::repeat_byte(byte))
    }

    #[test]
    fn required_blocks_are_fixed_when_the_link_is_made() {
        let (driver, backfill) = pair(RequiredBlocks::new([num_hash(1, 1)]).unwrap());
        assert_eq!(driver.required().as_slice(), [num_hash(1, 1)]);
        assert_eq!(backfill.required().as_slice(), [num_hash(1, 1)]);
        let (driver, backfill) = pair(RequiredBlocks::none());
        assert!(driver.required().is_empty() && backfill.required().is_empty());
        // The links of a registry get the registry's set, and a default one requires nothing.
        let registry = LinkRegistry::new(RequiredBlocks::new([num_hash(2, 2)]).unwrap());
        let path = Path::new("/node/static_files");
        assert_eq!(registry.driver_end(path).required().as_slice(), [num_hash(2, 2)]);
        assert_eq!(registry.backfill_end(path).required().as_slice(), [num_hash(2, 2)]);
        assert!(LinkRegistry::default().driver_end(path).required().is_empty());
    }

    /// Reth's flag, as `retc node` parses it.
    #[derive(Debug, clap::Parser)]
    struct Cmd {
        #[command(flatten)]
        network: reth_node_core::args::NetworkArgs,
    }

    fn parsed(args: &[&str]) -> Result<Vec<BlockNumHash>, clap::Error> {
        use clap::Parser;
        Cmd::try_parse_from(std::iter::once("retc").chain(args.iter().copied()))
            .map(|cmd| cmd.network.required_block_hashes)
    }

    #[test]
    fn required_blocks_parse_from_reths_flag() {
        let one = format!("{:#x}", B256::repeat_byte(1));
        let two = format!("{:#x}", B256::repeat_byte(2));
        // Valid pairs, comma separated and repeated.
        let blocks = parsed(&["--required-block-hashes", &format!("100={one},200={two}")]).unwrap();
        assert_eq!(blocks, [num_hash(100, 1), num_hash(200, 2)]);
        let repeated = parsed(&[
            "--required-block-hashes",
            &format!("100={one}"),
            "--required-block-hashes",
            &format!("200={two}"),
        ])
        .unwrap();
        assert_eq!(repeated, [num_hash(100, 1), num_hash(200, 2)]);
        // No flag, no blocks, and nothing required.
        assert!(parsed(&[]).unwrap().is_empty());
        assert!(RequiredBlocks::new(parsed(&[]).unwrap()).unwrap().is_empty());
        // Malformed input is an error: a number that is not one, a hash that is not one.
        assert!(parsed(&["--required-block-hashes", &format!("x={one}")]).is_err());
        assert!(parsed(&["--required-block-hashes", "100=0x1234"]).is_err());
        assert!(parsed(&["--required-block-hashes", "100="]).is_err());
        // Conflicting duplicates parse (Reth does not look) and `RequiredBlocks` refuses them,
        // where `retc` builds it, before anything is opened.
        let conflicting =
            parsed(&["--required-block-hashes", &format!("100={one},100={two}")]).unwrap();
        assert_eq!(conflicting.len(), 2);
        assert!(RequiredBlocks::new(conflicting).is_err());
        // The same pair twice is fine.
        let same = parsed(&["--required-block-hashes", &format!("100={one},100={one}")]).unwrap();
        assert_eq!(RequiredBlocks::new(same).unwrap().len(), 1);
    }
}
