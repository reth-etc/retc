//! The live import path (announced blocks, their fetches, the engine insert, postponed and
//! deferred blocks); design in `docs/architecture/sync.md`, "The driver".

use super::{
    blocking,
    catch_up::unpredictable_index,
    engine_holds, is_better_head,
    origin::Origin,
    peers::{FetchKind, Fetched},
    ChainProvider, Driver, SyncProvider, FETCH_TIMEOUT,
};
use crate::{link::unix_now, local::LocalOutcome};
use alloy_consensus::{BlockHeader, Header};
use alloy_eips::{merge::ALLOWED_FUTURE_BLOCK_TIME_SECONDS, BlockNumHash};
use alloy_primitives::{
    map::{B256Map, B256Set},
    Address, B256, U128, U256,
};
use alloy_rpc_types_engine::PayloadStatusEnum;
use etc_consensus::{
    header_range_error, is_transient_validation_error, uncles::MAX_UNCLE_DEPTH,
    MAX_QUEUED_FUTURE_BLOCK_TIME_SECONDS,
};
use etc_engine::{td::TdStore, EtcExecutionData, BACKFILL_THRESHOLD};
use etc_network::{in_relay_window, EtcBlockAnnouncement};
use reth_consensus::{Consensus, ConsensusError, HeaderConsensusError, HeaderValidator};
use reth_ethereum_primitives::{Block, BlockBody};
use reth_network::{
    import::{BlockImportError, BlockImportEvent, BlockImportOutcome, BlockValidation},
    message::NewBlockMessage,
    types::{BlockHashNumber, NewBlock},
};
use reth_network_api::PeerId;
use reth_network_p2p::{BlockClient, FullBlockClient};
use reth_primitives_traits::{SealedBlock, SealedHeader};
use reth_provider::{ProviderError, ProviderResult};
use reth_tasks::TaskExecutor;
use schnellru::{ByLength, LruMap};
use std::sync::Arc;
use tokio::{sync::mpsc::error::TrySendError, time::timeout};
use tracing::{debug, error, info, trace, warn};

/// Ancestors fetched per request when connecting an announced block to a known one.
pub(super) const ANCESTOR_BATCH: u64 = 64;

/// Most ancestors the driver connects itself before an announced block becomes a catch-up target:
/// [`BACKFILL_THRESHOLD`], also the half-width of the precheck window. Farther is a far head
/// ([`crate::link::is_far`]) and goes to the backfill.
pub(super) const MAX_ANCESTORS: u64 = BACKFILL_THRESHOLD;

/// Hashes of one `NewBlockHashes` message the driver fetches; the rest waits for the peer's next
/// announcement.
pub(super) const MAX_ANNOUNCED_HASHES: usize = 16;

/// Hashes remembered as invalid ([`InvalidHashes`]), so they are neither fetched nor targeted
/// again. A full cache forgets the oldest hash first, so a flood of invalid blocks cannot flush
/// the earlier ones.
pub(super) const INVALID_CAPACITY: usize = 1024;

/// Most blocks held back by [`LiveState::postpone`] at once, and most one peer may have held back
/// (whole blocks in memory).
pub(super) const MAX_POSTPONED: usize = 16;

/// See [`MAX_POSTPONED`].
pub(super) const MAX_POSTPONED_PER_PEER: usize = 4;

/// Ticks ([`super::TICK`], 5 s: a minute in all) a postponed block is tried again before it is
/// dropped without penalty or cache entry: a peer that has it announces it again.
pub(super) const MAX_POSTPONE_RETRIES: u32 = 12;

/// How many ticks ([`super::TICK`], 5 s: five minutes in all) [`Driver::reconsider_deferred`]
/// keeps a heavier side block the engine did not answer `VALID` for (`SYNCING` during a backfill,
/// or a failed call) before it gives it up.
pub(super) const MAX_DEFERRED_ATTEMPTS: u32 = 60;

/// Most blocks held until their time ([`LiveState::future`]), oldest out first.
pub(super) const MAX_FUTURE_BLOCKS: usize = 256;

/// Whether a block numbered `number` is inside the window around a local head numbered `head`:
/// at most [`MAX_ANCESTORS`] below it and at most [`MAX_ANCESTORS`] + 1 above it. See
/// [`Driver::precheck`].
pub(super) const fn window_contains(head: u64, number: u64) -> bool {
    number <= head.saturating_add(MAX_ANCESTORS + 1) && number.saturating_add(MAX_ANCESTORS) >= head
}

/// Fetches the block with `hash`, which `peer` announced at `number`, from the network.
pub(super) async fn fetch_block<C: BlockClient<Block = Block> + 'static>(
    blocks: FullBlockClient<C>,
    peer: PeerId,
    hash: B256,
    number: u64,
) -> FetchOutcome {
    match timeout(FETCH_TIMEOUT, blocks.get_full_block(hash)).await {
        Ok(block) => FetchOutcome::Block(block),
        Err(_) => {
            debug!(target: "etc::driver", %peer, %hash, number, "no peer served the announced block");
            FetchOutcome::Unavailable
        }
    }
}

/// Fetches the ancestors of `block`, whose parent is unknown, newest first, [`ANCESTOR_BATCH`] at a
/// time, until one whose parent the engine holds (`held`) and whose total difficulty is known, at
/// most [`MAX_ANCESTORS`] of them. Never requests the genesis block nor an ancestor below
/// `floor`, the window's lowest number: such a block is a catch-up candidate
/// ([`FetchOutcome::TooDeep`]). Reth's validation of a batch runs inside its fetch futures, on
/// this task, because it decides which response the client retries.
pub(super) async fn fetch_ancestors<P, C>(
    executor: TaskExecutor,
    blocks: FullBlockClient<C>,
    floor: u64,
    td: TdStore<P>,
    held: Arc<dyn Fn(B256) -> ProviderResult<bool> + Send + Sync>,
    peer: PeerId,
    block: SealedBlock<Block>,
) -> FetchOutcome
where
    P: ChainProvider,
    C: BlockClient<Block = Block> + 'static,
{
    let mut ancestors = Vec::new();
    let mut missing = block.parent_hash();
    loop {
        let count = ancestors.len() as u64;
        if count >= MAX_ANCESTORS {
            debug!(target: "etc::driver", number = block.number(), hash = %block.hash(), count, "announced block is too far from a known block; syncing to it");
            return FetchOutcome::TooDeep;
        }
        let missing_number = block.number().saturating_sub(1 + count);
        if missing_number == 0 {
            debug!(target: "etc::driver", %peer, number = block.number(), hash = %block.hash(), "announced block does not descend from the genesis block");
            return FetchOutcome::Unavailable;
        }
        if missing_number < floor {
            debug!(target: "etc::driver", number = block.number(), hash = %block.hash(), floor, "ancestors of an announced block run below the window; syncing to it");
            return FetchOutcome::TooDeep;
        }
        let batch = ANCESTOR_BATCH
            .min(MAX_ANCESTORS - count)
            .min(missing_number)
            .min(missing_number - floor + 1);
        let start = BlockNumHash::new(missing_number, missing);
        let batch = match timeout(FETCH_TIMEOUT, blocks.get_full_block_range(start, batch)).await {
            Ok(Ok(batch)) => batch,
            // The parent hash names a header at another height: the announced chain is invalid.
            Ok(Err(mismatch)) => {
                debug!(target: "etc::driver", %peer, %missing, expected = missing_number, actual = mismatch.header.number(), "an ancestor of an announced block is at the wrong height");
                return FetchOutcome::Unavailable;
            }
            Err(_) => {
                debug!(target: "etc::driver", %peer, %missing, "no peer served the ancestors of an announced block");
                return FetchOutcome::Unavailable;
            }
        };
        // One blocking task for the whole batch, not one per ancestor: the lookup stores a
        // computed total difficulty, which is a write.
        let parents: Vec<B256> = batch.iter().map(|ancestor| ancestor.parent_hash()).collect();
        let (store, held) = (td.clone(), held.clone());
        let lookup = move || -> ProviderResult<_> {
            for (index, parent) in parents.into_iter().enumerate() {
                if held(parent)? &&
                    let Some(parent_td) = store.header_td_or_store_computed(parent)?
                {
                    return Ok(Some((index, parent_td)));
                }
            }
            Ok(None)
        };
        match blocking(&executor, lookup).await {
            Some(Ok(Some((index, parent_td)))) => {
                // The ancestors down to the one whose parent is known.
                ancestors.extend(batch.into_iter().take(index + 1));
                return FetchOutcome::Connected { block, ancestors, parent_td };
            }
            Some(Ok(None)) => {
                if let Some(oldest) = batch.last() {
                    missing = oldest.parent_hash();
                }
                ancestors.extend(batch);
            }
            Some(Err(err)) => return FetchOutcome::Failed(err),
            // The blocking task failed, which was logged: nothing is imported.
            None => return FetchOutcome::Unavailable,
        }
    }
}

/// The hashes the driver remembers as invalid, at most [`INVALID_CAPACITY`], oldest forgotten
/// first. An LRU whose recency is never refreshed (lookups `peek`, a hash recorded again is not
/// inserted again), so the order is the order the hashes came in, as in Reth's invalid header
/// cache.
#[derive(Debug)]
pub(super) struct InvalidHashes(LruMap<B256, (), ByLength>);

impl InvalidHashes {
    /// An empty cache for [`INVALID_CAPACITY`] hashes.
    pub(super) fn new() -> Self {
        Self::with_capacity(INVALID_CAPACITY)
    }

    /// An empty cache for `capacity` hashes, at least one.
    pub(super) fn with_capacity(capacity: usize) -> Self {
        let capacity = u32::try_from(capacity).unwrap_or(u32::MAX);
        Self(LruMap::new(ByLength::new(capacity)))
    }

    /// Whether `hash` is remembered as invalid.
    pub(super) fn contains(&self, hash: &B256) -> bool {
        self.0.peek(hash).is_some()
    }

    /// Whether no hash is remembered.
    #[cfg(test)]
    pub(super) fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    /// Remembers `hash`, forgetting the oldest hash first when the cache is full. A hash that is
    /// there already keeps its place.
    pub(super) fn insert(&mut self, hash: B256) {
        if !self.contains(&hash) {
            self.0.insert(hash, ());
        }
    }
}

/// The rules of the ancestor fetch ([`fetch_ancestors`]): `inner`'s behind a number gate that runs
/// first. A range hangs from a hash a peer announced, so its links fix its numbers to each other,
/// not to the head; the gate refuses a header outside the window ([`Driver::precheck`]) first.
#[derive(Debug)]
pub(super) struct WindowRules {
    /// The rules applied to the headers inside the window and to the bodies.
    pub(super) inner: Arc<dyn Consensus<Block>>,
    /// The number of the local head the fetch started from.
    pub(super) head: u64,
}

impl WindowRules {
    fn check_window(&self, header: &SealedHeader) -> Result<(), ConsensusError> {
        let number = header.number();
        if !window_contains(self.head, number) {
            return Err(ConsensusError::other(RejectReason::OutsideWindow {
                number,
                head: self.head,
            }));
        }
        Ok(())
    }
}

impl HeaderValidator<Header> for WindowRules {
    fn validate_header(&self, header: &SealedHeader) -> Result<(), ConsensusError> {
        self.check_window(header)?;
        self.inner.validate_header(header)
    }

    fn validate_header_against_parent(
        &self,
        header: &SealedHeader,
        parent: &SealedHeader,
    ) -> Result<(), ConsensusError> {
        self.inner.validate_header_against_parent(header, parent)
    }

    fn validate_header_range(
        &self,
        headers: &[SealedHeader],
    ) -> Result<(), HeaderConsensusError<Header>> {
        // The gate on every number first, then the inner order: links before seals.
        for header in headers {
            self.check_window(header).map_err(|err| header_range_error(err, header, None))?;
        }
        self.inner.validate_header_range(headers)
    }
}

impl Consensus<Block> for WindowRules {
    fn validate_body_against_header(
        &self,
        body: &BlockBody,
        header: &SealedHeader,
    ) -> Result<(), ConsensusError> {
        self.inner.validate_body_against_header(body, header)
    }

    fn validate_block_pre_execution(
        &self,
        block: &SealedBlock<Block>,
    ) -> Result<(), ConsensusError> {
        self.inner.validate_block_pre_execution(block)
    }
}

/// A block the driver holds back to try again on a later tick ([`LiveState::postpone`]).
#[derive(Debug)]
pub(super) struct Postponed {
    /// Where it came from; never [`Origin::Local`].
    pub(super) peer: Origin,
    /// The block.
    pub(super) block: SealedBlock<Block>,
    /// The `NewBlock` message it came in, if any, reused for the relay.
    pub(super) announced: Option<Arc<NewBlock<Block>>>,
    /// How many times it was held back again after the first.
    pub(super) retries: u32,
}

/// A block held until its timestamp is within the allowed skew ([`Driver::queue_future`]).
#[derive(Debug)]
pub(super) struct FutureBlock {
    /// The peer that sent it.
    peer: PeerId,
    /// The block.
    block: SealedBlock<Block>,
    /// Whether it is relayed once imported: not when it was future on arrival.
    relay: bool,
}

/// What a fetch produced.
pub(super) enum FetchOutcome {
    /// The block of an announced hash, to be imported like an announced block: when its parent
    /// turns out to be unknown, its ancestors are fetched next.
    Block(SealedBlock<Block>),
    /// The announced block with its unknown ancestors, newest first, the oldest of which is a
    /// child of a block with total difficulty `parent_td`.
    Connected { block: SealedBlock<Block>, ancestors: Vec<SealedBlock<Block>>, parent_td: U256 },
    /// The announced block has more than [`MAX_ANCESTORS`] unknown ancestors, or its ancestors
    /// run below the window around the head: a catch-up candidate to weigh, not a block to
    /// connect.
    TooDeep,
    /// No peer served the block or one of its ancestors within [`FETCH_TIMEOUT`].
    Unavailable,
    /// The database failed while the ancestors' total difficulties were looked up.
    Failed(ProviderError),
}

/// Why the driver rejected a block.
#[derive(Debug, thiserror::Error)]
pub(super) enum RejectReason {
    /// The engine tree reported the block invalid, with its message.
    #[error("{0}")]
    Engine(String),
    /// An ancestor of the block is known to be invalid.
    #[error("descends from an invalid block")]
    InvalidAncestor,
    /// The header fails the consensus rules.
    #[error(transparent)]
    Header(ConsensusError),
    /// The block's number is too far from the local head's to check its seal safely
    /// ([`Driver::precheck`]). A property of the local head, not of the block: never recorded as
    /// invalid and its peer is not reported ([`Driver::outside_window`]).
    #[error("block {number} is outside the window around the head {head}")]
    OutsideWindow {
        /// The block's number.
        number: u64,
        /// The local head's number.
        head: u64,
    },
    /// The block is at a number a required block names another hash for
    /// ([`etc_consensus::RequiredBlocks`]). A property of the block the header commits to, so the
    /// hash is recorded as invalid and the peer is penalised.
    #[error("block {number} is not the block required there ({required})")]
    RequiredBlock {
        /// The required number.
        number: u64,
        /// The hash required there.
        required: B256,
    },
    /// The body does not match the header. The delivery is bad, not the block the header commits
    /// to: this reason only reports the peer ([`Driver::penalise`]) and never makes the hash
    /// invalid ([`Driver::reject`]).
    #[error("the body does not match the header: {0}")]
    BodyMismatch(ConsensusError),
}

/// A block the driver rejected, reported to the network manager as the import error that
/// penalises the peer.
#[derive(Debug, thiserror::Error)]
#[error("invalid block {hash}: {reason}")]
pub(super) struct InvalidBlock {
    pub(super) hash: B256,
    pub(super) reason: RejectReason,
}

/// What [`Driver::takes_head`] decides about a block and the head.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum HeadChoice {
    /// The block is better and replaces the head.
    Better,
    /// A full tie the block won against the head with this hash.
    WonTie(B256),
    /// The head stays.
    Stays,
}

/// What the live import path keeps between ticks: the deferred block, the postponed blocks and the
/// hashes judged invalid. Its fields are private to this module; the other concerns of the driver
/// reach them through the methods below.
pub(super) struct LiveState {
    /// The heaviest block kept until the engine makes it the head (hash, total difficulty,
    /// number): a side block while the head's total difficulty is not indexed yet, or a better
    /// head the engine did not answer `VALID` for ([`Driver::reconsider_deferred`], every tick).
    deferred: Option<(B256, U256, u64)>,
    /// Whether [`Self::deferred`], made the head, latches the sync phase.
    deferred_latches: bool,
    /// The author of [`Self::deferred`], if known, and the head it won a full tie against, if any:
    /// a retry against that head does not toss the coin again ([`Driver::takes_head`]).
    deferred_tie: (Option<Address>, Option<B256>),
    /// The coin of a full tie between two blocks of other authors: random in production
    /// ([`unpredictable_index`]), injected by tests.
    coin: Box<dyn Fn() -> bool + Send + Sync>,
    /// How many ticks [`Driver::reconsider_deferred`] has tried [`Self::deferred`] without the
    /// engine answering `VALID`; reset whenever a new block is deferred. Bounded by
    /// [`MAX_DEFERRED_ATTEMPTS`].
    deferred_attempts: u32,
    /// Hashes of blocks whose header the engine or the driver judged invalid, at most
    /// [`INVALID_CAPACITY`]. Never a hash whose block was merely delivered wrongly, failed
    /// transiently ([`Self::postpone`]) or was kept out by the head's position
    /// ([`Driver::outside_window`]): a hash commits only to the header. Written only by
    /// [`Driver::reject`].
    invalid: InvalidHashes,
    /// Blocks held back to be tried again on the next ticks, by hash, see [`Self::postpone`].
    postponed: B256Map<Postponed>,
    /// Hashes the engine answered `VALID` for in this process: the engine tree's blocks, which the
    /// provider does not see when they are side blocks. Lost at restart and forgotten when a
    /// backfill run ends (forgetting all at worst fetches a block again). At most
    /// [`MAX_ANCESTORS`], oldest out first.
    inserted: LruMap<B256, (), ByLength>,
    /// The last head [`Driver::announce_synced_head`] announced, so a head is announced once.
    synced_announced: Option<B256>,
    /// Blocks dated beyond the allowed skew but within [`MAX_QUEUED_FUTURE_BLOCK_TIME_SECONDS`],
    /// held until their time ([`Driver::retry_future`]). At most [`MAX_FUTURE_BLOCKS`].
    future: LruMap<B256, FutureBlock, ByLength>,
    /// The hash of the last block a peer sent that the engine answered `SYNCING` or `ACCEPTED` to,
    /// taken by [`Driver::retry_future`].
    buffered: Option<B256>,
    /// The clock in seconds: the system's in production, injected by tests.
    clock: Box<dyn Fn() -> u64 + Send + Sync>,
}

impl LiveState {
    pub(super) fn new() -> Self {
        Self {
            deferred: None,
            deferred_latches: false,
            deferred_tie: (None, None),
            coin: Box::new(|| unpredictable_index(2) == 0),
            deferred_attempts: 0,
            invalid: InvalidHashes::new(),
            postponed: B256Map::default(),
            inserted: LruMap::new(ByLength::new(MAX_ANCESTORS as u32)),
            synced_announced: None,
            future: LruMap::new(ByLength::new(MAX_FUTURE_BLOCKS as u32)),
            buffered: None,
            clock: Box::new(unix_now),
        }
    }

    /// Whether `block`'s timestamp is beyond the allowed clock skew. Such a block is valid moments
    /// later: never insert it or cache it as invalid.
    pub(super) fn is_future(&self, block: &SealedBlock<Block>) -> bool {
        block.timestamp() > (self.clock)() + ALLOWED_FUTURE_BLOCK_TIME_SECONDS
    }

    /// Records that the engine answered `VALID` for `hash`.
    pub(super) fn record_inserted(&mut self, hash: B256) {
        if self.inserted.peek(&hash).is_none() {
            self.inserted.insert(hash, ());
        }
    }

    /// Whether the engine answered `VALID` for `hash` in this process, since the last backfill.
    pub(super) fn was_inserted(&self, hash: &B256) -> bool {
        self.inserted.peek(hash).is_some()
    }

    /// Forgets the recorded hashes: a backfill run ended and the engine pruned the side chains
    /// below its height.
    pub(super) fn forget_inserted(&mut self) {
        self.inserted.clear();
    }

    /// A copy of the recorded hashes, for a task that cannot borrow the driver.
    pub(super) fn inserted_hashes(&self) -> B256Set {
        self.inserted.iter().map(|(hash, ())| *hash).collect()
    }

    /// The hashes judged invalid.
    pub(super) const fn invalid(&self) -> &InvalidHashes {
        &self.invalid
    }

    /// Defers `block` (hash, total difficulty, number) until the engine makes it the head
    /// ([`Driver::reconsider_deferred`]), if better than the one deferred. `tie` is its author and
    /// the head it tied with; `latches` whether becoming the head latches the sync phase.
    pub(super) fn defer(
        &mut self,
        latches: bool,
        (hash, td, number): (B256, U256, u64),
        tie: (Option<Address>, Option<B256>),
    ) {
        if self.deferred.is_none_or(|(_, d_td, d_num)| is_better_head((td, number), (d_td, d_num)))
        {
            self.deferred = Some((hash, td, number));
            self.deferred_latches = latches;
            self.deferred_tie = tie;
            self.deferred_attempts = 0;
        }
    }

    /// Holds `block` back to be imported again on a later tick ([`Driver::retry_postponed`])
    /// because it cannot be judged yet and the engine's verdict would be final: its uncles'
    /// ancestors are not found, or the engine answered with a transient error. Nothing is cached
    /// as invalid, nobody is penalised. Bounded by [`MAX_POSTPONED`], [`MAX_POSTPONED_PER_PEER`]
    /// and [`MAX_POSTPONE_RETRIES`]; a block beyond them is dropped and its peers announce it
    /// again.
    fn postpone(
        &mut self,
        peer: Origin,
        block: SealedBlock<Block>,
        announced: Option<Arc<NewBlock<Block>>>,
    ) {
        let hash = block.hash();
        // The node's own block cannot wait for a peer to announce it again: a reason to postpone
        // it is a bug in the template.
        if peer == Origin::Local {
            error!(target: "etc::driver", number = block.number(), %hash, "the node's own block cannot be imported yet; dropping it");
            return;
        }
        if let Some(entry) = self.postponed.get_mut(&hash) {
            entry.retries += 1;
            if entry.retries > MAX_POSTPONE_RETRIES {
                debug!(target: "etc::driver", %hash, "postponed block is still not ready; dropping it");
                self.postponed.remove(&hash);
            }
            return;
        }
        let from_peer = self.postponed.values().filter(|entry| entry.peer == peer).count();
        if self.postponed.len() >= MAX_POSTPONED || from_peer >= MAX_POSTPONED_PER_PEER {
            debug!(target: "etc::driver", %peer, %hash, "too many postponed blocks; dropping the block");
            return;
        }
        debug!(target: "etc::driver", %peer, number = block.number(), %hash, "postponing the block");
        self.postponed.insert(hash, Postponed { peer, block, announced, retries: 0 });
    }

    /// Test access to `deferred`.
    #[cfg(test)]
    pub(super) const fn deferred(&self) -> &Option<(B256, U256, u64)> {
        &self.deferred
    }

    /// Test access to `deferred`.
    #[cfg(test)]
    pub(super) const fn deferred_mut(&mut self) -> &mut Option<(B256, U256, u64)> {
        &mut self.deferred
    }

    /// Test access to `coin`.
    #[cfg(test)]
    pub(super) const fn coin_mut(&mut self) -> &mut Box<dyn Fn() -> bool + Send + Sync> {
        &mut self.coin
    }

    /// Test access to `deferred_attempts`.
    #[cfg(test)]
    pub(super) const fn deferred_attempts(&self) -> &u32 {
        &self.deferred_attempts
    }

    /// Test access to `deferred_attempts`.
    #[cfg(test)]
    pub(super) const fn deferred_attempts_mut(&mut self) -> &mut u32 {
        &mut self.deferred_attempts
    }

    /// Whether the block `hash` is held in the future queue.
    pub(super) fn is_queued(&self, hash: &B256) -> bool {
        self.future.peek(hash).is_some()
    }

    /// Test access to `future`.
    #[cfg(test)]
    pub(super) const fn future(&self) -> &LruMap<B256, FutureBlock, ByLength> {
        &self.future
    }

    /// Test access to `clock`.
    #[cfg(test)]
    pub(super) const fn clock_mut(&mut self) -> &mut Box<dyn Fn() -> u64 + Send + Sync> {
        &mut self.clock
    }

    /// Test access to `postponed`.
    #[cfg(test)]
    pub(super) const fn postponed(&self) -> &B256Map<Postponed> {
        &self.postponed
    }
}

impl<P, C> Driver<P, C>
where
    P: SyncProvider,
    C: BlockClient<Block = Block> + 'static,
{
    /// Imports an announced block, or starts fetching announced hashes.
    pub(crate) async fn on_announcement(&mut self, announcement: EtcBlockAnnouncement) {
        match announcement {
            EtcBlockAnnouncement::Block { peer, hash, block } => {
                let td = block.td.to::<U256>();
                self.peer_state.raise_claim(peer, td, hash, block.block.header.number);
                let sealed = SealedBlock::new_unchecked(block.block.clone(), hash);
                if let Err(err) = self.import_announced(peer, sealed, Some(block), true).await {
                    error!(target: "etc::driver", %err, %hash, "failed to import an announced block");
                }
            }
            EtcBlockAnnouncement::Hashes { peer, hashes } => {
                // Drop announced hashes outside the range a fetch could ever serve: they would
                // only fill fetch slots with blocks nobody has. At most `MAX_ANNOUNCED_HASHES`
                // database reads, however many the peer announced.
                let head = match self.local_head() {
                    Ok(head) => head.number,
                    Err(err) => {
                        error!(target: "etc::driver", %err, "failed to read the local head for a hash announcement");
                        return;
                    }
                };
                for BlockHashNumber { hash, number } in
                    hashes.0.into_iter().take(MAX_ANNOUNCED_HASHES)
                {
                    if number < head.saturating_sub(MAX_UNCLE_DEPTH) ||
                        number > head.saturating_add(MAX_ANCESTORS + 1)
                    {
                        continue;
                    }
                    match self.is_wanted(hash) {
                        Ok(true) => {
                            let fetch = fetch_block(self.blocks.clone(), peer, hash, number);
                            self.fetch(peer, hash, None, FetchKind::Block, fetch);
                        }
                        Ok(false) => {}
                        Err(err) => {
                            error!(target: "etc::driver", %err, %hash, "failed to look up an announced hash")
                        }
                    }
                }
            }
        }
    }

    /// Imports what a fetch produced: a block like an announced one, a block with its ancestors
    /// oldest first, or, for a block too far from a known one, its claimed total difficulty as its
    /// peer's head ([`Self::on_too_deep`]).
    pub(crate) async fn on_fetched(&mut self, fetched: Fetched) {
        let Fetched { peer, hash, announced, kind, outcome } = fetched;
        self.fetch_state.release_fetch(peer, hash, kind);
        let result = match outcome {
            FetchOutcome::Block(block) => self.import_announced(peer, block, announced, true).await,
            FetchOutcome::Connected { block, ancestors, parent_td } => {
                self.import_connected(peer, block, ancestors, parent_td, announced).await
            }
            FetchOutcome::TooDeep => {
                self.on_too_deep(peer, hash, announced).await;
                Ok(())
            }
            FetchOutcome::Unavailable => Ok(()),
            FetchOutcome::Failed(err) => Err(err),
        };
        if let Err(err) = result {
            error!(target: "etc::driver", %err, %hash, "failed to import a fetched block");
        }
    }

    /// Handles `hash`, announced by `peer`, a block too far from a known one to connect: a
    /// `NewBlock`'s claimed total difficulty becomes the peer's head when higher, and
    /// [`Self::catch_up`] weighs it. Only a connected peer has its head replaced (a result after
    /// its session closed must not bring it back as a sync source). An announced hash has no claim.
    pub(super) async fn on_too_deep(
        &mut self,
        peer: PeerId,
        hash: B256,
        announced: Option<Arc<NewBlock<Block>>>,
    ) {
        if let Some(announced) = announced {
            let td = announced.td.to::<U256>();
            self.peer_state.raise_claim(peer, td, hash, announced.block.header.number);
            self.catch_up().await;
        }
    }

    /// Promotes the heaviest block kept in [`LiveState::deferred`] once the head's total difficulty
    /// is indexed. It stays until the engine answers `VALID` or `INVALID` or it no longer beats the
    /// head; any other answer is retried on the next tick, up to [`MAX_DEFERRED_ATTEMPTS`],
    /// because nothing else would send it again.
    pub(super) async fn reconsider_deferred(&mut self) {
        let Some((hash, td, number)) = self.live.deferred else { return };
        match self.local_head_td() {
            Ok((head, Some(head_td))) => {
                let (author, won_over) = self.live.deferred_tie;
                match self.takes_head((hash, td, number), author, &head, head_td, won_over) {
                    HeadChoice::Stays => {
                        self.live.deferred = None;
                        return;
                    }
                    HeadChoice::WonTie(over) => self.live.deferred_tie.1 = Some(over),
                    HeadChoice::Better => {}
                }
                match self.send_forkchoice(hash).await {
                    Some(PayloadStatusEnum::Valid) => {
                        info!(target: "etc::driver", number, %hash, %td, "deferred block is heavier; making it the head");
                        self.live.deferred = None;
                        if self.live.deferred_latches {
                            self.latch_sync_phase();
                        }
                    }
                    Some(PayloadStatusEnum::Invalid { validation_error }) => {
                        warn!(target: "etc::driver", number, %hash, %validation_error, "the engine refused to make the deferred block the head");
                        self.live.deferred = None;
                    }
                    answer => {
                        self.live.deferred_attempts += 1;
                        if self.live.deferred_attempts >= MAX_DEFERRED_ATTEMPTS {
                            warn!(
                                target: "etc::driver",
                                number,
                                %hash,
                                attempts = self.live.deferred_attempts,
                                ?answer,
                                "giving up on the deferred block"
                            );
                            self.live.deferred = None;
                        } else {
                            debug!(target: "etc::driver", number, %hash, ?answer, "the engine did not make the deferred block the head; keeping it");
                        }
                    }
                }
            }
            Ok((_, None)) => {} // still not indexed
            Err(err) => {
                error!(target: "etc::driver", %err, "failed to read the local head's total difficulty")
            }
        }
    }

    /// Imports the postponed blocks again, one try each. A block that is not postponed again by
    /// the try (it was imported, rejected, dropped, found known, or its ancestors are being
    /// fetched) is forgotten; one that is has its count raised by [`LiveState::postpone`].
    pub(super) async fn retry_postponed(&mut self) {
        let hashes: Vec<B256> = self.live.postponed.keys().copied().collect();
        for hash in hashes {
            let Some(entry) = self.live.postponed.get(&hash) else { continue };
            let (origin, block, announced, retries) =
                (entry.peer, entry.block.clone(), entry.announced.clone(), entry.retries);
            let Origin::Peer(peer) = origin else {
                self.live.postponed.remove(&hash);
                continue;
            };
            if let Err(err) = self.import_announced(peer, block, announced, true).await {
                error!(target: "etc::driver", %err, %hash, "failed to import a postponed block");
            }
            if self.live.postponed.get(&hash).is_some_and(|entry| entry.retries == retries) {
                self.live.postponed.remove(&hash);
            }
        }
    }

    /// Imports `block`, announced by `peer`, when its parent is held by the engine and its total
    /// difficulty is known, and starts fetching its unknown ancestors otherwise.
    /// `announced` is the `NewBlock` message the block came in, reused for the relay, which
    /// `relay` can turn off.
    pub(super) async fn import_announced(
        &mut self,
        peer: PeerId,
        block: SealedBlock<Block>,
        announced: Option<Arc<NewBlock<Block>>>,
        relay: bool,
    ) -> ProviderResult<()> {
        let hash = block.hash();
        if !self.is_wanted(hash)? {
            trace!(target: "etc::driver", %hash, "block is already known");
            return Ok(());
        }
        // A child of a queued block waits with it, without an ancestor fetch.
        if let Some(parent) = self.live.future.peek(&block.parent_hash()) {
            let parent = parent.block.clone_sealed_header();
            if let Err(reason) = self.precheck(&block, Some(&parent))? {
                self.refuse(Origin::Peer(peer), hash, reason);
                return Ok(());
            }
            // Relayed on import only if it was valid on arrival.
            let relay = relay && !self.live.is_future(&block);
            self.queue_future(Origin::Peer(peer), block, announced, relay).await;
            return Ok(());
        }
        let parent = block.parent_hash();
        let store = self.td.clone();
        let Some(parent_td) =
            blocking(&self.executor, move || store.header_td_or_store_computed(parent)).await
        else {
            return Ok(());
        };
        if let Some(parent_td) = parent_td? &&
            self.has_block(parent)?
        {
            let parent_header = self.provider.sealed_header_by_hash(parent)?;
            let origin = Origin::Peer(peer);
            self.import(origin, block, parent_td, parent_header, announced, relay).await?;
            return Ok(());
        }
        if self.provider.header(parent)?.is_some() {
            debug!(target: "etc::driver", number = block.number(), %hash, "parent is canonical but its total difficulty is not indexed yet");
            return Ok(());
        }
        // A block outside the window is a catch-up candidate, never the start of a fetch: the
        // ancestors of one above the head would be downloaded only to be dropped, and the headers
        // fetched with one below it would be seal-checked at epochs the peer chose before
        // `import_connected` could check their window.
        let head = self.local_head()?.number;
        if !window_contains(head, block.number()) {
            debug!(target: "etc::driver", number = block.number(), %hash, head, "announced block with an unknown parent is outside the window around the head; syncing to it");
            self.on_too_deep(peer, hash, announced).await;
            return Ok(());
        }
        // Its parent may be future too: Reth's range fetch would fail the clock and penalise the
        // peer serving it, again on every retry.
        if self.live.is_future(&block) {
            debug!(target: "etc::driver", number = block.number(), %hash, "block is in the future and its parent is unknown; dropping it");
            return Ok(());
        }
        let (provider, inserted) = (self.provider.clone(), self.live.inserted_hashes());
        let held =
            Arc::new(move |hash: B256| engine_holds(inserted.contains(&hash), &provider, hash));
        let fetch = fetch_ancestors(
            self.executor.clone(),
            self.ancestors_client(head),
            head.saturating_sub(MAX_ANCESTORS),
            self.td.clone(),
            held,
            peer,
            block,
        );
        self.fetch(peer, hash, announced, FetchKind::Ancestors, fetch);
        Ok(())
    }

    /// Holds `block`, dated beyond the allowed skew, until its time ([`Self::retry_future`]);
    /// dropped when over [`MAX_QUEUED_FUTURE_BLOCK_TIME_SECONDS`] ahead. A block the edge did
    /// not seal-check (`announced` is `None`) is checked here. `relay` as for [`Self::import`].
    async fn queue_future(
        &mut self,
        peer: Origin,
        block: SealedBlock<Block>,
        announced: Option<Arc<NewBlock<Block>>>,
        relay: bool,
    ) {
        let (hash, number) = (block.hash(), block.number());
        let Some(peer_id) = peer.peer() else { return };
        if block.timestamp() > (self.live.clock)() + MAX_QUEUED_FUTURE_BLOCK_TIME_SECONDS {
            debug!(target: "etc::driver", number, %hash, "block is too far in the future; dropping it");
            return;
        }
        if self.live.future.peek(&hash).is_some() {
            return;
        }
        // A `NewBlock` passed the edge's seal check; a hash-fetched block has not.
        if announced.is_none() {
            let (consensus, header) = (self.consensus.clone(), block.clone_sealed_header());
            let check = move || consensus.validate_header_ignoring_clock(&header);
            match blocking(&self.executor, check).await {
                Some(Ok(())) => {}
                Some(Err(err)) => {
                    self.reject(peer, hash, RejectReason::Header(err));
                    return;
                }
                None => return,
            }
        }
        debug!(target: "etc::driver", number, %hash, "block is in the future; holding it until its time");
        self.live.future.insert(hash, FutureBlock { peer: peer_id, block, relay });
    }

    /// Imports the held future blocks whose time has come, lowest number first so that a parent
    /// precedes its child. Kept through a backfill run and tried after it; a block whose parent
    /// is still held waits for it.
    pub(super) async fn retry_future(&mut self) {
        if self.live.future.is_empty() || self.link.is_active() {
            return;
        }
        let mut due: Vec<(u64, B256)> =
            self.live.future.iter().map(|(hash, held)| (held.block.number(), *hash)).collect();
        due.sort_unstable();
        for (_, hash) in due {
            let Some(held) = self.live.future.peek(&hash) else { continue };
            if self.live.is_future(&held.block) ||
                self.live.future.peek(&held.block.parent_hash()).is_some()
            {
                continue;
            }
            let Some(FutureBlock { peer, block, relay }) = self.live.future.remove(&hash) else {
                continue;
            };
            let copy = block.clone();
            if let Err(err) = self.import_announced(peer, block, None, relay).await {
                error!(target: "etc::driver", %err, %hash, "failed to import a held future block");
            }
            // The engine, still syncing after a run, will prune a block it only buffered.
            if self.live.buffered.take() == Some(hash) {
                self.live.future.insert(hash, FutureBlock { peer, block: copy, relay });
            }
        }
    }

    /// Imports the node's own sealed `block`. It is dropped when the engine holds it, while a
    /// backfill run is active (the engine would buffer it and prune it after the run) and when its
    /// parent or the parent's total difficulty is unknown; nothing is fetched for it.
    pub(crate) async fn import_local(&mut self, block: SealedBlock<Block>) {
        let (hash, number) = (block.hash(), block.number());
        match self.prepare_local(&block).await {
            Ok(Some((parent_td, parent))) => {
                // Kept whatever the clock says, by the driver and by the engine.
                self.consensus.exempt_own_block(hash);
                let imported = self.import(Origin::Local, block, parent_td, parent, None, true);
                if let Err(err) = imported.await {
                    error!(target: "etc::driver", %err, number, %hash, "failed to import the node's own block");
                    self.record_local(Origin::Local, LocalOutcome::Failed);
                }
            }
            Ok(None) => {}
            Err(err) => {
                error!(target: "etc::driver", %err, number, %hash, "failed to look up the parent of the node's own block");
                self.record_local(Origin::Local, LocalOutcome::Failed);
            }
        }
    }

    /// The parent's total difficulty and header (when canonical) for the node's own `block`, or
    /// `None` when the block is dropped, which was logged and counted.
    async fn prepare_local(
        &self,
        block: &SealedBlock<Block>,
    ) -> ProviderResult<Option<(U256, Option<SealedHeader>)>> {
        let (hash, number, parent) = (block.hash(), block.number(), block.parent_hash());
        if self.has_block(hash)? {
            debug!(target: "etc::driver", number, %hash, "the node's own block is already held");
            self.record_local(Origin::Local, LocalOutcome::AlreadyHeld);
            return Ok(None);
        }
        if self.link.is_active() {
            warn!(target: "etc::driver", number, %hash, "a backfill run is active; dropping the node's own block");
            self.record_local(Origin::Local, LocalOutcome::DroppedBackfill);
            return Ok(None);
        }
        if !self.has_block(parent)? {
            warn!(target: "etc::driver", number, %hash, %parent, "the parent of the node's own block is not held; dropping it");
            self.record_local(Origin::Local, LocalOutcome::MissingParent);
            return Ok(None);
        }
        let store = self.td.clone();
        let Some(parent_td) =
            blocking(&self.executor, move || store.header_td_or_store_computed(parent)).await
        else {
            self.record_local(Origin::Local, LocalOutcome::Failed);
            return Ok(None);
        };
        let Some(parent_td) = parent_td? else {
            warn!(target: "etc::driver", number, %hash, %parent, "the total difficulty of the parent of the node's own block is not indexed yet; dropping it");
            self.record_local(Origin::Local, LocalOutcome::MissingParent);
            return Ok(None);
        };
        Ok(Some((parent_td, self.provider.sealed_header_by_hash(parent)?)))
    }

    /// Imports `block` after `ancestors` (newest first, connected to a block of total difficulty
    /// `parent_td`): ancestors oldest first, then the block. One that descends from an invalid
    /// block is rejected; if the batch stops below `block`, its last accepted ancestor is offered.
    pub(super) async fn import_connected(
        &mut self,
        peer: PeerId,
        block: SealedBlock<Block>,
        ancestors: Vec<SealedBlock<Block>>,
        parent_td: U256,
        announced: Option<Arc<NewBlock<Block>>>,
    ) -> ProviderResult<()> {
        let mut last = None;
        let result = self.connect(peer, block, ancestors, parent_td, announced, &mut last).await;
        // The blocks below whatever stopped the batch are valid and the engine holds them: the
        // last is held to the head as the tip would have been.
        if let Some((ancestor, author)) = last {
            self.offer_head(ancestor, Some(author), true).await?;
        }
        result
    }

    /// The body of [`Self::import_connected`]. `last` is set to the last ancestor the engine
    /// answered `VALID` for (hash, total difficulty, number) with its author, and cleared when
    /// the block becomes the head.
    async fn connect(
        &mut self,
        peer: PeerId,
        block: SealedBlock<Block>,
        ancestors: Vec<SealedBlock<Block>>,
        parent_td: U256,
        announced: Option<Arc<NewBlock<Block>>>,
        last: &mut Option<((B256, U256, u64), Address)>,
    ) -> ProviderResult<()> {
        let origin = Origin::Peer(peer);
        if self.has_block(block.hash())? {
            trace!(target: "etc::driver", hash = %block.hash(), "fetched block is already held");
            return Ok(());
        }
        debug!(target: "etc::driver", count = ancestors.len(), from = ancestors.last().map(|b| b.number()), to = ancestors.first().map(|b| b.number()), "connecting ancestors of an announced block");
        let mut td = parent_td;
        // The header each block is checked against before it reaches the engine: the oldest
        // ancestor's parent is a known block when the provider has it, every later block's is the
        // one inserted before it.
        let oldest_parent =
            ancestors.last().map_or_else(|| block.parent_hash(), |a| a.parent_hash());
        let mut parent = self.provider.sealed_header_by_hash(oldest_parent)?;
        // No database read inside this loop (up to `MAX_ANCESTORS` iterations): the head the window
        // is measured from is read once, an engine insert does not move it.
        let head = self.local_head()?.number;
        for ancestor in ancestors.into_iter().rev() {
            // The ancestors below a known invalid one are in, and the last of them is offered.
            if self.live.invalid.contains(&ancestor.hash()) {
                self.reject(origin, block.hash(), RejectReason::InvalidAncestor);
                return Ok(());
            }
            td += ancestor.difficulty();
            if self.live.is_future(&ancestor) {
                debug!(target: "etc::driver", number = ancestor.number(), "ancestor is in the future; skipping it without rejecting");
                return Ok(());
            }
            if let Err(reason) = self.precheck_with(|| Ok(head), &ancestor, parent.as_ref())? {
                self.refuse(origin, ancestor.hash(), reason);
                return Ok(());
            }
            if let Some(missing) = self.missing_uncle_ancestor(&ancestor).await {
                debug!(target: "etc::driver", number = ancestor.number(), %missing, "ancestors for the uncles of an ancestor are not available yet");
                self.live.postpone(origin, block, announced);
                return Ok(());
            }
            match self.insert(origin, &ancestor).await {
                Some(PayloadStatusEnum::Valid) => {
                    self.live.record_inserted(ancestor.hash());
                    self.record_candidate(ancestor.sealed_header());
                    if !self.store_td(ancestor.hash(), td).await? {
                        return Ok(());
                    }
                    let accepted = (ancestor.hash(), td, ancestor.number());
                    *last = Some((accepted, ancestor.beneficiary()));
                }
                Some(PayloadStatusEnum::Invalid { validation_error }) => {
                    if is_transient_validation_error(&validation_error) {
                        debug!(target: "etc::driver", number = ancestor.number(), %validation_error, "engine answered a transient error for an ancestor");
                        self.live.postpone(origin, block, announced);
                    } else {
                        let reason = RejectReason::Engine(validation_error);
                        self.reject(origin, ancestor.hash(), reason);
                    }
                    return Ok(());
                }
                Some(PayloadStatusEnum::Syncing | PayloadStatusEnum::Accepted) => {
                    debug!(target: "etc::driver", number = ancestor.number(), "engine buffered an ancestor while syncing");
                    return Ok(());
                }
                None => return Ok(()),
            }
            parent = Some(ancestor.sealed_header().clone());
        }
        if self.live.invalid.contains(&block.hash()) {
            self.reject(origin, block.hash(), RejectReason::InvalidAncestor);
            return Ok(());
        }
        if self.import(origin, block, td, parent, announced, true).await? {
            *last = None;
        }
        Ok(())
    }

    /// Inserts `block` (parent total difficulty `parent_td`) into the engine tree, stores its total
    /// difficulty, makes it the head if it beats the current one and relays it. `parent` is for
    /// [`Self::precheck`], `announced` the `NewBlock` it came in. `relay` says whether a valid
    /// block is reported for relay. Returns whether it is the head.
    pub(super) async fn import(
        &mut self,
        peer: Origin,
        block: SealedBlock<Block>,
        parent_td: U256,
        parent: Option<SealedHeader>,
        announced: Option<Arc<NewBlock<Block>>>,
        relay: bool,
    ) -> ProviderResult<bool> {
        let hash = block.hash();
        let td = parent_td + block.difficulty();
        let number = block.number();
        if let Err(reason) = self.precheck(&block, parent.as_ref())? {
            self.refuse(peer, hash, reason);
            return Ok(false);
        }
        if peer != Origin::Local && self.live.is_future(&block) {
            // Without the parent's header (a side parent only the tree holds) its difficulty is
            // not pinned: dropped.
            if parent.is_some() {
                self.queue_future(peer, block, announced, false).await;
            } else {
                debug!(target: "etc::driver", number, %hash, "block is in the future and its parent has no header; dropping it");
            }
            return Ok(false);
        }
        // Not sent before the uncles' ancestors are found: the engine's `INVALID` would be final
        // for the hash (`LiveState::postpone`).
        if let Some(missing) = self.missing_uncle_ancestor(&block).await {
            debug!(target: "etc::driver", number, %hash, %missing, "ancestors for the uncles of the block are not available yet");
            self.record_local(peer, LocalOutcome::Failed);
            self.live.postpone(peer, block, announced);
            return Ok(false);
        }
        match self.insert(peer, &block).await {
            Some(PayloadStatusEnum::Valid) => {
                self.live.record_inserted(hash);
                self.record_candidate(block.sealed_header());
                if !self.store_td(hash, td).await? {
                    self.record_local(peer, LocalOutcome::Failed);
                    return Ok(false);
                }
                let (author, latches) = (Some(block.beneficiary()), peer != Origin::Local);
                let head = self.offer_head((hash, td, number), author, latches).await?;
                let outcome = if head { LocalOutcome::Head } else { LocalOutcome::Side };
                self.record_local(peer, outcome);
                // The edge sent the full block of a `NewBlock` with a known parent; any other
                // block (fetched by hash, on a side parent) goes to sqrt(peers) here, then the
                // hash to the rest, as the reference client does after an import.
                let sent_in_full = announced.is_some() && parent.is_some();
                let message = NewBlockMessage {
                    hash,
                    block: announced.unwrap_or_else(|| {
                        Arc::new(NewBlock {
                            block: block.into_block(),
                            td: td.saturating_to::<U128>(),
                        })
                    }),
                };
                if relay && in_relay_window(number, self.local_head()?.number) {
                    if !sent_in_full {
                        let full = BlockValidation::ValidHeader { block: message.clone() };
                        self.report(peer, Ok(full));
                    }
                    self.report(peer, Ok(BlockValidation::ValidBlock { block: message }));
                }
                return Ok(head);
            }
            Some(PayloadStatusEnum::Syncing | PayloadStatusEnum::Accepted) => {
                if peer == Origin::Local {
                    // A run began after the driver took the block: the engine prunes its buffer.
                    warn!(target: "etc::driver", number, %hash, "engine buffered the node's own block while syncing; it is lost");
                    self.record_local(peer, LocalOutcome::DroppedBackfill);
                } else {
                    debug!(target: "etc::driver", number, %hash, "engine buffered the block while syncing");
                    self.live.buffered = Some(hash);
                }
            }
            Some(PayloadStatusEnum::Invalid { validation_error }) => {
                if is_transient_validation_error(&validation_error) {
                    debug!(target: "etc::driver", number, %hash, %validation_error, "engine answered a transient error");
                    self.record_local(peer, LocalOutcome::Failed);
                    self.live.postpone(peer, block, announced);
                } else {
                    self.reject(peer, hash, RejectReason::Engine(validation_error));
                }
            }
            None => {}
        }
        Ok(false)
    }

    /// Makes `block` (hash, total difficulty, number) the head if it takes it
    /// ([`Self::takes_head`]); an answer that is no verdict defers it. `author` decides a full tie;
    /// `latches` says whether becoming the head latches the sync phase. Returns whether it is.
    pub(super) async fn offer_head(
        &mut self,
        (hash, td, number): (B256, U256, u64),
        author: Option<Address>,
        latches: bool,
    ) -> ProviderResult<bool> {
        let (head, head_td) = self.local_head_td()?;
        // Only a block off the head's branch gets here while the head's total difficulty is
        // unknown, and it may well be lighter.
        let Some(head_td) = head_td else {
            debug!(target: "etc::driver", number, %hash, %td, head = head.number, "head total difficulty is not indexed yet; keeping the block as a side block");
            self.live.defer(latches, (hash, td, number), (author, None));
            return Ok(false);
        };
        let won_over = match self.takes_head((hash, td, number), author, &head, head_td, None) {
            HeadChoice::Better => None,
            HeadChoice::WonTie(over) => Some(over),
            HeadChoice::Stays => {
                debug!(target: "etc::driver", number, %hash, %td, head = head.number, "side block");
                return Ok(false);
            }
        };
        match self.send_forkchoice(hash).await {
            Some(PayloadStatusEnum::Valid) => {
                debug!(target: "etc::driver", number, %hash, %td, "new head");
                if latches {
                    self.latch_sync_phase();
                }
                Ok(true)
            }
            Some(PayloadStatusEnum::Invalid { validation_error }) => {
                warn!(target: "etc::driver", number, %hash, %validation_error, "the engine refused to make the block the head");
                Ok(false)
            }
            // `reconsider_deferred` sends the update again: the hash is known now, so no
            // announcement would bring it back.
            answer => {
                debug!(target: "etc::driver", number, %hash, ?answer, "the engine did not make the block the head; deferring it");
                self.live.defer(latches, (hash, td, number), (author, won_over));
                Ok(false)
            }
        }
    }

    /// The seal-free check every block passes before [`Self::insert`], the only place that sends a
    /// block to the engine, which checks the seal before the parent link (a peer-chosen number
    /// would make it build an Etchash epoch cache). Arithmetic: the parent rules when `parent` is
    /// at hand, the required blocks and the window around the local head. The outer error is a
    /// failed read of the head, the inner the reason to reject for.
    pub(super) fn precheck(
        &self,
        block: &SealedBlock<Block>,
        parent: Option<&SealedHeader>,
    ) -> ProviderResult<Result<(), RejectReason>> {
        self.precheck_with(|| Ok(self.local_head()?.number), block, parent)
    }

    /// [`Self::precheck`] with the local head's number from `head`, which runs only after the
    /// arithmetic checks, so a caller that has read it already passes it back.
    pub(super) fn precheck_with(
        &self,
        head: impl FnOnce() -> ProviderResult<u64>,
        block: &SealedBlock<Block>,
        parent: Option<&SealedHeader>,
    ) -> ProviderResult<Result<(), RejectReason>> {
        if let Some(parent) = parent &&
            let Err(err) =
                self.consensus.validate_header_against_parent(block.sealed_header(), parent)
        {
            return Ok(Err(RejectReason::Header(err)));
        }
        if let Err(reason) = self.check_required(block) {
            return Ok(Err(reason));
        }
        let (number, head) = (block.number(), head()?);
        Ok(if window_contains(head, number) {
            Ok(())
        } else {
            Err(RejectReason::OutsideWindow { number, head })
        })
    }

    /// The required blocks for a block about to reach the engine: another hash than the required
    /// one at a required number is a verdict on the block. Arithmetic, no database access. A block
    /// that follows a required one needs nothing: a chain that holds the wrong one never got in.
    pub(super) fn check_required(&self, block: &SealedBlock<Block>) -> Result<(), RejectReason> {
        match self.required().excludes(block.number(), block.hash()) {
            Some(required) => Err(RejectReason::RequiredBlock { number: block.number(), required }),
            None => Ok(()),
        }
    }

    /// Inserts `block` into the engine tree after checking, on the blocking pool, that its body
    /// matches its header; the only caller of `new_payload`. `None` means the engine is gone or
    /// failed (logged), or the body does not match: the peer was penalised ([`Self::penalise`])
    /// and the hash not cached, because a hash commits only to the header.
    pub(super) async fn insert(
        &self,
        peer: Origin,
        block: &SealedBlock<Block>,
    ) -> Option<PayloadStatusEnum> {
        // The backstop of `Self::check_required`, which gives the verdict: whatever reached here,
        // a block that is not the required one at a required number never reaches the engine.
        if self.check_required(block).is_err() {
            error!(target: "etc::driver", number = block.number(), hash = %block.hash(), "refusing to insert a block that is not the required one at its number");
            self.record_local(peer, LocalOutcome::Failed);
            return None;
        }
        let consensus = self.consensus.clone();
        let owned = block.clone();
        let Some((owned, matches)) = blocking(&self.executor, move || {
            let result =
                consensus.validate_body_against_header(owned.body(), owned.sealed_header());
            (owned, result)
        })
        .await
        else {
            self.record_local(peer, LocalOutcome::Failed);
            return None;
        };
        if let Err(err) = matches {
            self.penalise(peer, block.hash(), RejectReason::BodyMismatch(err));
            return None;
        }
        match self.engine.new_payload(EtcExecutionData::new(owned)).await {
            Ok(status) => {
                trace!(target: "etc::driver", %peer, number = block.number(), hash = %block.hash(), status = %status.status, "inserted block");
                Some(status.status)
            }
            Err(err) => {
                error!(target: "etc::driver", %err, number = block.number(), hash = %block.hash(), "engine failed to process a block");
                self.record_local(peer, LocalOutcome::Failed);
                None
            }
        }
    }

    /// The first ancestor the uncle rules of `block` need that cannot be found yet
    /// ([`etc_consensus::EtcConsensus::missing_uncle_ancestor`]), looked up on the blocking pool,
    /// or `None` when they can run. A block without uncles costs nothing.
    pub(super) async fn missing_uncle_ancestor(&self, block: &SealedBlock<Block>) -> Option<B256> {
        if block.body().ommers.is_empty() {
            return None;
        }
        let consensus = self.consensus.clone();
        let block = block.clone();
        blocking(&self.executor, move || consensus.missing_uncle_ancestor(&block)).await.flatten()
    }

    /// The client that fetches the ancestors of an announced block while the local head is
    /// numbered `head`: [`Self::client`] with [`Self::download_consensus`] behind the
    /// [`WindowRules`] gate.
    pub(super) fn ancestors_client(&self, head: u64) -> FullBlockClient<C> {
        let rules = WindowRules { inner: self.download_consensus.clone(), head };
        FullBlockClient::new(self.client.clone(), Arc::new(rules))
    }

    /// Remembers `hash` as invalid and penalises `peer` for it ([`Self::penalise`]). Only for a
    /// verdict on the block the header commits to: a hash recorded here is never imported again,
    /// so a bad delivery ([`RejectReason::BodyMismatch`]) goes through [`Self::penalise`] alone.
    pub(super) fn reject(&mut self, peer: Origin, hash: B256, reason: RejectReason) {
        self.live.invalid.insert(hash);
        self.penalise(peer, hash, reason);
    }

    /// [`Self::reject`] for the reason of a failed [`Self::precheck`]: a block outside the window
    /// is only dropped ([`Self::outside_window`]).
    pub(super) fn refuse(&mut self, peer: Origin, hash: B256, reason: RejectReason) {
        if matches!(reason, RejectReason::OutsideWindow { .. }) {
            self.outside_window(peer, hash, &reason);
        } else {
            self.reject(peer, hash, reason);
        }
    }

    /// Drops the block `hash` that [`RejectReason::OutsideWindow`] (`reason`) kept from the engine,
    /// without caching it as invalid or reporting `peer`: being outside the window is a property of
    /// the local head at that moment, not of the block, so the peer cost the node nothing.
    pub(super) fn outside_window(&self, peer: Origin, hash: B256, reason: &RejectReason) {
        debug!(target: "etc::driver", %peer, %hash, %reason, "dropping a block outside the window around the head");
        self.record_local(peer, LocalOutcome::Failed);
    }

    /// Penalises `peer` for what it delivered as the block `hash`, through the block import
    /// queue, without remembering the hash as invalid. The node's own block is only logged.
    pub(super) fn penalise(&self, peer: Origin, hash: B256, reason: RejectReason) {
        if peer == Origin::Local {
            error!(target: "etc::driver", %hash, %reason, "the node's own block is invalid");
            self.record_local(peer, LocalOutcome::Failed);
            return;
        }
        warn!(target: "etc::driver", %peer, %hash, %reason, "peer sent an invalid block");
        self.report(peer, Err(BlockImportError::Other(InvalidBlock { hash, reason }.into())));
    }

    /// Reports an import outcome to the network manager: a valid block is relayed as
    /// `NewBlockHashes`, an error costs the peer reputation. The node's own valid block is
    /// announced instead ([`Self::announce_local`]).
    pub(super) fn report(
        &self,
        peer: Origin,
        result: Result<BlockValidation<NewBlock<Block>>, BlockImportError>,
    ) {
        let peer = match peer {
            Origin::Peer(peer) => peer,
            Origin::Local => {
                if let Ok(BlockValidation::ValidBlock { block }) = result {
                    self.announce_local(block);
                }
                return;
            }
        };
        let outcome = BlockImportEvent::Outcome(BlockImportOutcome { peer, result });
        match self.events.try_send(outcome) {
            Ok(()) => {}
            Err(TrySendError::Full(_)) => {
                warn!(target: "etc::driver", "block import outcome queue is full; dropping the outcome")
            }
            Err(TrySendError::Closed(_)) => {
                debug!(target: "etc::driver", "network manager stopped; dropping the outcome")
            }
        }
    }

    /// Announces the node's own block, whose message carries its total difficulty: the full block
    /// to about the square root of the peers, then the hash to the others. Both go on the one
    /// queue, so the network manager sees them in that order.
    pub(super) fn announce_local(&self, block: NewBlockMessage<NewBlock<Block>>) {
        let hash = block.hash;
        let events = [
            BlockImportEvent::Announcement(BlockValidation::ValidHeader { block: block.clone() }),
            BlockImportEvent::Announcement(BlockValidation::ValidBlock { block }),
        ];
        for event in events {
            match self.events.try_send(event) {
                Ok(()) => {}
                Err(TrySendError::Full(_)) => {
                    warn!(target: "etc::driver", %hash, "block import queue is full; dropping an announcement of the node's own block")
                }
                Err(TrySendError::Closed(_)) => {
                    debug!(target: "etc::driver", %hash, "network manager stopped; dropping an announcement");
                    return;
                }
            }
        }
    }

    /// Announces the hash of the head a sync reached, once, to the peers that do not know it: a
    /// head adopted by sync never passes the gossip relay. Only the local head itself, which the
    /// engine answered `VALID` for; the hash announcement needs the number alone, so the block is
    /// the header with an empty body.
    pub(super) fn announce_synced_head(&mut self, hash: B256) {
        if self.live.synced_announced == Some(hash) {
            return;
        }
        let Ok((head, Some(td))) = self.local_head_td() else { return };
        if head.hash() != hash || head.number == 0 {
            return;
        }
        self.live.synced_announced = Some(hash);
        let block = Block { header: head.clone_header(), body: BlockBody::default() };
        let block = Arc::new(NewBlock { block, td: td.saturating_to::<U128>() });
        let event = BlockImportEvent::Announcement(BlockValidation::ValidBlock {
            block: NewBlockMessage { hash, block },
        });
        if let Err(err) = self.events.try_send(event) {
            debug!(target: "etc::driver", %hash, %err, "could not announce the synced head");
        }
    }

    /// Whether `block` (hash, total difficulty, number) by `author` replaces `head`: it is better
    /// ([`is_better_head`]) or wins a full tie, which `won_over` may name as already won. A block
    /// of unknown author never wins a tie.
    pub(super) fn takes_head(
        &self,
        (hash, td, number): (B256, U256, u64),
        author: Option<Address>,
        head: &SealedHeader,
        head_td: U256,
        won_over: Option<B256>,
    ) -> HeadChoice {
        if is_better_head((td, number), (head_td, head.number)) {
            return HeadChoice::Better;
        }
        let full_tie = td == head_td && number == head.number && hash != head.hash();
        if full_tie && (won_over == Some(head.hash()) || self.wins_tie(author, head)) {
            HeadChoice::WonTie(head.hash())
        } else {
            HeadChoice::Stays
        }
    }

    /// The full-tie rule of the reference fork choice: a local author's head stays, a local
    /// author's block wins, and between two others a coin decides.
    fn wins_tie(&self, author: Option<Address>, head: &SealedHeader) -> bool {
        let is_local = |author: &Address| {
            self.local.as_ref().is_some_and(|local| local.is_local_author(author))
        };
        author.is_some_and(|author| {
            !is_local(&head.beneficiary()) && (is_local(&author) || (self.live.coin)())
        })
    }

    /// Offers a block the engine found valid to the miner as an uncle candidate. Canonical ones
    /// too: selection checks every candidate against the template's ancestry.
    fn record_candidate(&self, header: &SealedHeader) {
        if let Some(local) = &self.local {
            local.uncle_candidates().insert_many([header.clone()]);
        }
    }

    /// Whether the driver has anything to do for the block with `hash`: it is neither known
    /// invalid, nor being fetched, nor held by the engine ([`Driver::has_block`]).
    pub(super) fn is_wanted(&self, hash: B256) -> ProviderResult<bool> {
        if self.live.invalid.contains(&hash) ||
            self.fetch_state.is_fetching(&hash) ||
            self.live.future.peek(&hash).is_some()
        {
            return Ok(false);
        }
        Ok(!self.has_block(hash)?)
    }
}
