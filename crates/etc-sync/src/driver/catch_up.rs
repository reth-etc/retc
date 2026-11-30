//! The sync cycle: target selection, resolution, chunk coordination with the link, forkchoice
//! updates to the target and backfill verdicts; design in `docs/architecture/sync.md`.

use super::chain::{self, ChainProbe, Far, ProbeFault, FUTURE_HEAD_MARGIN};
use super::condemned::{Walk, WalkEnd};
use crate::report::{fmt_int, short_hash};
use super::live::RejectReason;
use super::origin::Origin;
use super::peers::PeerHead;
use super::rivals::{self, Rival, MAX_RIVALS};
use super::{
    blocking, forkchoice_state, is_better_head, local_head_of, spawn_work, Driver, SyncProvider,
    FETCH_TIMEOUT, TICK,
};
use crate::report::{SyncViewTx, TargetView};
use crate::link::{
    is_far, min_chunk, unix_now, Chunk, DriverEnd, Verdict, VerdictKind, CHUNK, FORK_VERIFY_DEPTH,
    MAX_FORK_DEPTH,
};
use alloy_consensus::Header;
use alloy_eips::merge::ALLOWED_FUTURE_BLOCK_TIME_SECONDS;
use alloy_primitives::{map::B256Map, B256, U256};
use alloy_rpc_types_engine::PayloadStatusEnum;
use etc_chainspec::EtcChainSpec;
use etc_consensus::{uncles::MAX_UNCLE_DEPTH, EtcConsensus, RequiredBlocks};
use etc_engine::{td::TdStore, BACKFILL_THRESHOLD};
use futures::{
    stream::{FuturesUnordered, Next},
    StreamExt,
};
use reth_consensus::{Consensus, ConsensusError, HeaderValidator};
use reth_ethereum_primitives::Block;
use reth_network_api::PeerId;
use reth_network_p2p::BlockClient;
use reth_primitives_traits::SealedHeader;
use reth_provider::{ProviderError, ProviderResult};
use reth_stages_types::StageId;
use reth_tasks::TaskExecutor;
use std::{
    cmp::Reverse, collections::VecDeque, future::Future, pin::Pin, sync::Arc, time::Duration,
};
use tokio::time::{timeout, Instant};
use tracing::{debug, error, info, trace, warn};

/// Headers per batch the walk of [`chain::collect`] takes from Reth's header downloader (its
/// `stream_batch_size`); the canonical hashes of a batch are read in one blocking task.
pub(super) const WALK_BATCH: usize = 1_000;

/// The longest the walk waits for the next batch of headers (each wait, not the whole walk, which
/// [`WALK_MIN_RATE`] bounds). The downloader retries for ever, so without it a chain nobody serves
/// would hold the only resolution slot.
pub(super) const WALK_STALL: Duration = Duration::from_mins(1);

/// The floor, in headers per second, under which the walk's running rate may not fall: honest
/// peers serve thousands per second, so 200 only cuts off peers far too slow, while a liar serving
/// a batch just inside [`WALK_STALL`] would otherwise hold the one resolution slot for days.
pub(super) const WALK_MIN_RATE: u64 = 200;

/// The grace period of the walk and the length of each window its rate is measured over
/// ([`WALK_MIN_RATE`]): one [`WALK_STALL`], so that a peer is judged on at least as many seconds
/// as it may stay silent for, and a walk that ends inside the first window is never judged.
pub(super) const WALK_RATE_WINDOW: Duration = WALK_STALL;

/// How long a head nobody served is left alone before a peer claiming it is tried again. Such a
/// hash is usually stale (an orphaned uncle, or a head the peer has moved on from), so asking
/// again at once would only wait out [`FETCH_TIMEOUT`] again.
pub(super) const UNAVAILABLE_COOLDOWN: Duration = Duration::from_mins(5);

/// How long the claim, head and peer of a chunk the backfill could not unwind for
/// ([`VerdictKind::UnwindRefused`], pruned history) are left alone: an hour, the longest cooldown,
/// because only the operator ends the refusal and each retry walks and seals up to 600,000 headers.
pub(super) const UNWIND_REFUSED_COOLDOWN: Duration = Duration::from_hours(1);

/// How long a claimant rests, and loses the deep walk for the session, after it showed a common
/// ancestor below the verify depth and the walk failed on headers hash-linked to the target it
/// served ([`ResolveOutcome::DeepWalkFailed`]): an hour, as for [`UNWIND_REFUSED_COOLDOWN`],
/// because its own chain was at fault. Not for a walk that only ran out of headers or of rate.
pub(super) const DEEP_WALK_COOLDOWN: Duration = Duration::from_hours(1);

/// How long the claim, head and peer of a chunk whose backfill run stalled
/// ([`VerdictKind::Stalled`]) are left alone: an hour, as for [`UNWIND_REFUSED_COOLDOWN`], because
/// each retry walks and seals the chunk again and holds the engine for another stall.
pub(super) const STALLED_COOLDOWN: Duration = Duration::from_hours(1);

/// How many sync targets given up are remembered ([`SyncState::cleared`]), so that a `Stalled`
/// verdict that arrives after its target was cleared still finds whom to cool down: the backfill
/// run goes on when the target is cleared, and at most one runs at a time.
pub(super) const RECENTLY_CLEARED: usize = 4;

/// Most dissenters remembered as failed against one claim ([`SyncState::failed_dissent`]), the
/// oldest forgotten first: identities are free, so the list is bounded.
pub(super) const MAX_FAILED_DISSENTERS: usize = 64;

/// A sync target that was given up ([`SyncState::cleared`]): its head, claim and source.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct ClearedTarget {
    /// The head the forkchoice update named, what a verdict is about.
    pub(super) head: B256,
    /// The claimed head the target was resolved from.
    pub(super) claim: B256,
    /// The peer that gave it.
    pub(super) peer: PeerId,
}

/// How long the sync progress ([`Driver::sync_progress`]) may stay where it was before the sync
/// target is given up. It is observed per component because the pipeline commits stage checkpoints
/// per batch, so a long chunk is not a stall.
pub(super) const SYNC_TARGET_STALL: Duration = Duration::from_mins(10);

/// A peer id as its first four bytes in hex: the id is 64 bytes, and four tell a log's peers apart.
pub(super) fn short_peer(peer: &PeerId) -> String {
    alloy_primitives::hex::encode(&peer.as_slice()[..4])
}

/// Picks an index below `len` (not zero) at random, which a peer cannot predict: the keys of the
/// standard library's hasher, different for every call. Tests inject another ([`SyncState::pick`]).
pub(super) fn unpredictable_index(len: usize) -> usize {
    use std::{
        collections::hash_map::RandomState,
        hash::{BuildHasher, Hasher},
    };
    let mut hasher = RandomState::new().build_hasher();
    hasher.write_usize(len);
    // The remainder of a 64-bit hash is uniform enough for the few hundred candidates there are.
    (hasher.finish() % len as u64) as usize
}

/// The head the driver is catching up to, which the forkchoice update names: a near head the
/// engine downloads and executes live, or the tip of a verified chunk of a far chain, handed over
/// in the link ([`crate::link`]) for the engine's backfill ([`crate::backfill`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SyncTarget {
    /// The peer whose claimed head `claim` is the sync source.
    pub(super) peer: PeerId,
    /// The peer's claimed head hash: what [`Driver::catch_up_target`] matches the peers' heads
    /// against, and what cools down when the sync fails. A hint, never what is synced to.
    pub(super) claim: B256,
    /// The total difficulty the peer claims for `claim`: a hint too.
    pub(super) claim_td: U256,
    /// The block the forkchoice update names: the claimed head itself for a near head or the last
    /// chunk, else the tip of the chunk being synced.
    pub(super) head: B256,
    /// `head`'s number.
    pub(super) head_number: u64,
    /// The total difficulty `head` was accepted with: the one the walk verified, or the real one
    /// computed from its parent's. What the re-send of the target is held to
    /// ([`Driver::reconfirm_target`]).
    pub(super) work: U256,
    /// Whether the chunk that ends at `head` is in the link's slot for the backfill; while it is,
    /// no other head is resolved.
    pub(super) has_chunk: bool,
    /// The sync progress ([`Driver::sync_progress`]) as it was at the last observation (the one
    /// that was set with the target, or the last tick), see [`SYNC_TARGET_STALL`].
    pub(super) progress: SyncProgress,
    /// When a component of `progress` was last seen to increase (or the target was set).
    pub(super) progress_at: Instant,
    /// The walked chain of a near head, which gives the valid end of the walk when the engine
    /// condemns one of its blocks ([`super::condemned::Condemned`]); `None` for a far head and
    /// an unwalked one.
    pub(super) walk: Option<Arc<Walk>>,
}

/// How far the node has synced, per component: the best block and the checkpoint of every pipeline
/// stage ([`StageId::ALL`]), because the maximum of the heights stops moving while later stages
/// catch up. A target is given up when no component increased for [`SYNC_TARGET_STALL`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(super) struct SyncProgress {
    /// The number of the best block (the local head).
    pub(super) best: u64,
    /// The checkpoint of each stage of [`StageId::ALL`], in that order; zero for a stage without
    /// one.
    pub(super) stages: [u64; StageId::ALL.len()],
    /// The backfill's own counter ([`DriverEnd::progress`]): the unwind and the writes between
    /// two pipeline runs move no stage checkpoint.
    pub(super) backfill: u64,
}

impl SyncProgress {
    /// Whether any component is greater than in `earlier`. A component that went down (an unwind)
    /// is not progress, and the observation that follows measures against the lower value.
    pub(super) fn advanced_since(&self, earlier: &Self) -> bool {
        self.best > earlier.best
            || self.backfill > earlier.backfill
            || self.stages.iter().zip(&earlier.stages).any(|(now, before)| now > before)
    }
}

/// What a sync resolution (see [`resolve_sync`]) starts from: `peer`'s claimed head `hash`, for
/// which it claims total difficulty `td`. Its header is fetched and checked, and the work behind
/// it is proven by [`chain::resolve_near`] unless its parent's total difficulty is known.
#[derive(Debug, Clone)]
pub(super) struct SyncRequest {
    /// The peer whose claimed head `hash` is the sync source.
    pub(super) peer: PeerId,
    /// The peer's claimed head hash.
    pub(super) hash: B256,
    /// The total difficulty the peer claims for `hash`.
    pub(super) td: U256,
}

/// What a sync resolution produced, handled by [`Driver::on_resolved`].
pub(super) struct Resolved {
    /// The request the resolution answers.
    pub(super) request: SyncRequest,
    /// The head to follow, or why there is none.
    pub(super) outcome: ResolveOutcome,
    /// The claim whose verified chunk lost the comparison at the chunk's tip to the one `outcome`
    /// holds ([`rivals::heavier`]): it rests, and so does its peer.
    pub(super) outweighed: Option<SyncRequest>,
    /// The dissenting claim whose resolution failed ([`rivals::heavier`]), with how it failed:
    /// [`Driver::on_resolved`] gives it the treatment of a failed resolution of its own, and it is
    /// not compared with this claim again ([`SyncState::failed_dissent`]).
    pub(super) dissent_failed: Option<(SyncRequest, ResolveOutcome)>,
}

/// What walking down from a claimed head to the local chain, with the headers Reth's header
/// downloader fetched and linked, proved about it ([`chain`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Descent {
    /// The headers lead from the claimed head down to a block of the local chain, at most the
    /// verify depth below the local head, and obey the parent rules (number, timestamp, gas
    /// limit, difficulty) all the way. The proof says how much work the chain carries.
    Proven(Proof),
    /// The descent could not be proven, for the reason given.
    Refused(&'static str),
    /// The claimed chain forks deeper than the maximum fork depth ([`chain::Far::ForkTooDeep`]).
    ForkTooDeep,
    /// Nothing can be decided yet, for the reason given (a total difficulty is not indexed):
    /// not the claim's doing, so only the hash cools down.
    Deferred(&'static str),
}

/// What a proven descent says about the claimed head ([`Descent::Proven`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct Proof {
    /// Verified total difficulty of the target: the stored total difficulty of the attachment
    /// block plus the difficulties of every walked header above it.
    pub(super) td: U256,
    /// Number of the attachment block: the highest block the target descends from that the walk
    /// could add up from, a block of the local chain.
    pub(super) attached_at: u64,
}

/// How the head of a [`ResolveOutcome::Target`] is weighed by [`Driver::on_head_resolved`].
pub(super) enum Weighing {
    /// No walk: the parent's total difficulty was known and this header, the claimed head, obeys
    /// the parent rules. It is weighed by its real total difficulty.
    Parent(Box<SealedHeader>),
    /// What the walk proved about the claimed head ([`chain::resolve_near`], or the far path), with
    /// the walk of a near head it proved.
    Walked(Descent, Option<Arc<Walk>>),
    /// A far claim's verified chunk, whose tip is the target: offered in the link only if the
    /// target is accepted ([`Driver::on_head_resolved`]) and dropped otherwise.
    Chunk {
        /// The work the chunk's walk proved.
        proof: Proof,
        /// The verified chunk, for the backfill.
        chunk: Chunk,
    },
}

/// What [`Driver::on_head_resolved`] decided.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Decision {
    /// The head became the sync target.
    Targeted,
    /// Decided, with no target.
    NoTarget,
    /// Nothing decided: a backfill started, or a far tip had no chunk to hand over.
    Undecided,
}

/// How a sync resolution ended.
pub(super) enum ResolveOutcome {
    /// Everything needed is at hand: the claimed head `hash`, at `number`, is a valid header
    /// whose seal was checked (unless its parent's total difficulty is known, see
    /// [`resolve_sync`]) and is to be followed.
    Target {
        /// The claimed head.
        hash: B256,
        /// The number of `hash`.
        number: u64,
        /// How the head is weighed, and what came with it.
        weighing: Weighing,
    },
    /// The claimant did not serve its claimed head within [`FETCH_TIMEOUT`], or served none.
    HeadUnavailable,
    /// The header the claimant served for its claimed head hashes to `got`, another hash.
    WrongHeader {
        /// The hash of the header that was served.
        got: B256,
    },
    /// The claimed head fails the header rules.
    HeadInvalid(ConsensusError),
    /// The claimed head fails a header rule that time fixes (a timestamp in the future).
    HeadTransient(ConsensusError),
    /// The local head could not be read.
    LocalHead(ProviderError),
    /// A blocking task failed, which was logged, or the task that ran the resolution panicked
    /// or was stopped by the node's shutdown, or the local chain changed under the walk.
    Aborted,
    /// A backfill started while the resolution ran: nothing was decided, nobody is to blame, and
    /// the claim is resolved again when the backfill is over.
    Busy,
    /// The resolution of a dissenting claim ([`rivals`]) took longer than its budget
    /// ([`rivals::budget`]) and was dropped, its headers with it.
    OverBudget,
    /// The claimant answered the probe for the chunk's target with something no honest peer
    /// sends.
    Misleading(&'static str),
    /// The claimed head's chain, hash-linked to it, carries less work than the claimant said it
    /// has ([`chain::Far::Overclaimed`]): its own lie, provably.
    Overclaimed {
        /// The total difficulty the claimant gave.
        claimed: U256,
        /// What its chain carries: the attachment's plus the walked headers'.
        verified: U256,
    },
    /// The claimant showed a common ancestor below the verify depth and the walk of its chain then
    /// failed on its own chain, for the reason given ([`chain::Far::DeepWalkFailed`]).
    DeepWalkFailed {
        /// Why the walk ended.
        why: &'static str,
        /// The chain does not pass through the ancestor the claimant showed (it was reported).
        misled: bool,
    },
    /// The claimed chain holds a block with another hash than the one required at its number
    /// ([`chain::Far::Excluded`]); or the claimed head is that block.
    Excluded {
        /// The required number.
        number: u64,
        /// The hash required there.
        required: B256,
        /// The hash the chain has there.
        found: B256,
        /// The claimant itself showed the block ([`chain::Far::Excluded::directed`]): the claimed
        /// head, or its answer to a request aimed at it.
        directed: bool,
    },
    /// A header of the claimed chain fails the header rules (a seal, usually): `bad` is the
    /// lowest that does. The claimed head itself is not what is condemned.
    ChunkInvalid {
        /// What the rules said.
        err: ConsensusError,
        /// The number of the failing header.
        number: u64,
        /// The hash of the failing header.
        bad: B256,
    },
}

/// What a sync resolution ([`resolve_sync`]) and its walk ([`chain`]) work with, cloned from the
/// driver by [`Driver::start_resolution`] so that the task owns what it uses.
#[derive(Debug)]
pub(super) struct Resolver<P, C> {
    /// The node's task executor; its blocking pool runs the database reads and the seal checks.
    pub(super) executor: TaskExecutor,
    /// The network client the claimed head and the headers below it are asked of.
    pub(super) client: C,
    /// The consensus whose header rules the claimed head and the walk are held to.
    pub(super) consensus: Arc<EtcConsensus<EtcChainSpec>>,
    /// The provider the local chain is read through.
    pub(super) provider: P,
    /// The store the total difficulties of the local chain are read from.
    pub(super) store: TdStore<P>,
    /// The rules the seals of a chunk's headers are verified with.
    pub(super) seals: Arc<dyn HeaderValidator<Header>>,
    /// The link with the backfill: a resolution stops at its next batch when a backfill is active.
    pub(super) link: DriverEnd,
    /// Headers a far sync moves at a time, see [`SyncState::chunk`].
    pub(super) chunk: u64,
    /// The fewest headers a far chunk may have, `min_chunk(backfill_threshold)`.
    pub(super) min_chunk: u64,
    /// The blocks that vouch for the seals below them, see [`SyncState::trusted`].
    pub(super) trusted: RequiredBlocks,
    /// How deep below the local head a far chain may fork, see [`SyncState::max_fork_depth`]; the
    /// larger of it and the verify depth is what the far path uses.
    pub(super) max_fork_depth: u64,
    /// How the claimant is asked for the header at the chunk's target.
    pub(super) probe: Arc<dyn ChainProbe>,
    /// Where the walk reports its progress and the claim it fetched, for the reporter
    /// ([`crate::report`]).
    pub(super) view: SyncViewTx,
    /// Whether the claimant may be walked below the verify depth: not after a deep walk of its
    /// failed, for the rest of its session (`PeerState::deny_deep_walk`).
    pub(super) deep_walk: bool,
    /// The claimant whose chain is walked: asked alone once another chain answers the walk
    /// ([`chain::Unpenalised`]); `None` leaves the walk to any peer.
    pub(super) claimant: Option<PeerId>,
}

/// The resolutions in flight, see [`SyncState::resolutions`].
pub(super) type ResolutionSet =
    FuturesUnordered<Pin<Box<dyn Future<Output = Resolved> + Send + Sync>>>;

/// What the sync cycle keeps: the sync target, the resolution in flight, the cooldowns of heads
/// and the chunk and fork bounds. Its fields are private to this module; the other concerns of
/// the driver reach them through the methods below.
pub(super) struct SyncState {
    /// The head the driver is catching up to, until the engine reports it valid or
    /// [`SYNC_TARGET_STALL`] passes with no progress ([`SyncTarget`]). Clearing it only
    /// stops the re-sending and the exclusion of other claims: a backfill already running goes on.
    sync_target: Option<SyncTarget>,
    /// How far below the local head a fork may attach and still be followed,
    /// [`FORK_VERIFY_DEPTH`] in production; tests lower it to exercise the bound.
    verify_depth: u64,
    /// How far below the local head a far chain may fork and still be followed, found by the
    /// common-ancestor search ([`chain::find_ancestor`]): [`MAX_FORK_DEPTH`] in production, never
    /// below `verify_depth`; tests lower it to exercise the bound.
    max_fork_depth: u64,
    /// Heads no peer served, with when they may be tried again, see [`UNAVAILABLE_COOLDOWN`].
    unavailable: B256Map<Instant>,
    /// Of the heads in `unavailable` because a run stalled, the peers that stalled on them: only
    /// their claims stay cooled, another peer's claim of the head is tried (it may serve the bodies).
    stalled_by: B256Map<Vec<PeerId>>,
    /// Whether [`Driver::catch_up_target`] picks a random eligible candidate instead of the one
    /// claiming the most work: set when the resolution before produced no target, so whoever
    /// outbids the honest peers cannot keep them from being resolved ([`Driver::on_resolved`]).
    random_next: bool,
    /// The peer that gave the chunk the sync target just finished, until the next resolution
    /// starts: that resolution is of another peer's claim while one is eligible, so one peer is
    /// not the only voice chunk after chunk (`docs/architecture/sync.md`, "Keeping the sync going").
    avoid: Option<PeerId>,
    /// Whether a chunk tip was reached and the claim's next chunk not yet resolved: the phase stays
    /// `Syncing` meanwhile, since the head between chunks is stale ([`Driver::publish_sync_phase`]).
    between_chunks: bool,
    /// Picks the index of the candidate when `random_next` says so: random in production
    /// ([`unpredictable_index`]), injected by tests.
    pick: Box<dyn Fn(usize) -> usize + Send + Sync>,
    /// The sync resolution in flight, if any (at most one, tracked by [`Self::resolving`]), as a
    /// task of its own ([`resolve_sync`]) that [`Driver::on_resolved`] acts on; an aborted
    /// [`Resolved`] if the task dies.
    resolutions: ResolutionSet,
    /// The claimed head the resolution in [`Self::resolutions`] is about, while there is one.
    resolving: Option<B256>,
    /// Headers a far sync moves at a time: [`CHUNK`] in production, never below
    /// `min_chunk(backfill_threshold)`.
    chunk: u64,
    /// The built-in blocks (checkpoint, ladder, pins; never the operator's) that fix the headers
    /// below them: those seals are not verified and a far chunk ends at one. Empty unless the
    /// checkpoint is in force.
    trusted: RequiredBlocks,
    /// The engine's backfill run threshold: a head more than this far above the local head is a
    /// far head ([`is_far`]). [`BACKFILL_THRESHOLD`] in production; tests
    /// lower it to exercise the far path without chains of a thousand blocks.
    backfill_threshold: u64,
    /// The local head when the sync target was set, and when: where the chunk starts and how long
    /// it took, for the lines the node prints ([`crate::report`]). Informational, nothing decides
    /// on them.
    chunk_from: u64,
    chunk_started: Option<Instant>,
    /// The last [`RECENTLY_CLEARED`] sync targets given up or replaced, newest last: a backfill
    /// run goes on when its target is cleared (its source disconnected, say), and its `Stalled`
    /// verdict must still cool the claim, head and peer down ([`Driver::on_verdict`]).
    cleared: VecDeque<ClearedTarget>,
    /// The claim whose chunks are compared at their tip ([`rivals`]) and the dissenters whose
    /// resolution failed against it, at most [`MAX_FAILED_DISSENTERS`]: [`Driver::rivals`] leaves
    /// them out for that claim's later chunks, so a dissent that costs nothing is not repeated.
    failed_dissent: Option<(B256, Vec<PeerId>)>,
    /// The walked head the engine last answered `INVALID` before its record named a block of the
    /// walk, and when: the target is kept for a [`TICK`] meanwhile ([`Driver::awaits_the_record`]).
    invalid_answered: Option<(B256, Instant)>,
}

impl SyncState {
    pub(super) fn new() -> Self {
        Self {
            sync_target: None,
            verify_depth: FORK_VERIFY_DEPTH,
            max_fork_depth: MAX_FORK_DEPTH,
            unavailable: B256Map::default(),
            stalled_by: B256Map::default(),
            random_next: false,
            avoid: None,
            between_chunks: false,
            pick: Box::new(unpredictable_index),
            resolutions: FuturesUnordered::new(),
            resolving: None,
            chunk: CHUNK,
            trusted: RequiredBlocks::none(),
            backfill_threshold: BACKFILL_THRESHOLD,
            chunk_from: 0,
            chunk_started: None,
            cleared: VecDeque::with_capacity(RECENTLY_CLEARED),
            failed_dissent: None,
            invalid_answered: None,
        }
    }

    /// Remembers that `peer`'s dissent with the chunks of `claim` failed
    /// ([`Self::failed_dissent`]).
    fn remember_failed_dissent(&mut self, claim: B256, peer: PeerId) {
        if self.failed_dissent.as_ref().is_none_or(|(failed, _)| *failed != claim) {
            self.failed_dissent = Some((claim, Vec::new()));
        }
        let Some((_, peers)) = self.failed_dissent.as_mut() else { return };
        if !peers.contains(&peer) {
            if peers.len() == MAX_FAILED_DISSENTERS {
                peers.remove(0);
            }
            peers.push(peer);
        }
    }

    /// Whether `peer`'s dissent with the chunks of `claim` failed ([`Self::failed_dissent`]).
    pub(super) fn dissent_failed(&self, claim: &B256, peer: &PeerId) -> bool {
        self.failed_dissent
            .as_ref()
            .is_some_and(|(failed, peers)| failed == claim && peers.contains(peer))
    }

    /// Remembers `target`, given up or replaced, in [`Self::cleared`].
    fn remember_cleared(&mut self, target: &SyncTarget) {
        let cleared = ClearedTarget { head: target.head, claim: target.claim, peer: target.peer };
        self.cleared.retain(|old| old.head != cleared.head);
        if self.cleared.len() == RECENTLY_CLEARED {
            self.cleared.pop_front();
        }
        self.cleared.push_back(cleared);
    }

    /// Takes the sync target given up whose head is `head` out of [`Self::cleared`], if any.
    fn take_cleared(&mut self, head: B256) -> Option<ClearedTarget> {
        let index = self.cleared.iter().position(|cleared| cleared.head == head)?;
        self.cleared.remove(index)
    }

    /// The sync target as the reporter shows it ([`crate::report::TargetView`]).
    pub(super) fn target_view(&self) -> Option<TargetView> {
        self.sync_target.as_ref().map(|target| TargetView {
            head: target.head_number,
            from: self.chunk_from,
            chunk: target.has_chunk,
        })
    }

    /// The next finished resolution; cancel-safe.
    pub(super) fn next_resolved(&mut self) -> Next<'_, ResolutionSet> {
        self.resolutions.next()
    }

    /// The head and the claim of the sync target when `peer` is its source.
    pub(super) fn target_of(&self, peer: &PeerId) -> Option<(B256, B256)> {
        self.sync_target
            .as_ref()
            .filter(|target| target.peer == *peer)
            .map(|target| (target.head, target.claim))
    }

    /// Sets how many headers a far sync moves at a time, never fewer than the engine needs to
    /// start a backfill for the tip of a chunk (`min_chunk` of the backfill threshold).
    pub(super) fn set_chunk(&mut self, chunk: u64) {
        self.chunk = chunk.max(min_chunk(self.backfill_threshold));
    }

    /// Sets the blocks that vouch for the seals below them ([`Self::trusted`]).
    pub(super) fn set_trusted(&mut self, trusted: RequiredBlocks) {
        self.trusted = trusted;
    }

    /// Sets how deep below the local head a far chain may fork and still be followed, never less
    /// than the verify depth.
    pub(super) fn set_max_fork_depth(&mut self, depth: u64) {
        self.max_fork_depth = depth.max(self.verify_depth);
    }

    /// Cools the claimed head `claim` down, and `head`, the block named for it when it is not the
    /// same one: the claim is what the peers' heads are matched against, so it is what has to stop
    /// being picked.
    pub(super) fn cool_down(&mut self, claim: B256, head: B256) {
        self.cool_down_for(claim, head, UNAVAILABLE_COOLDOWN);
    }

    /// Like [`Self::cool_down`], for `length`.
    fn cool_down_for(&mut self, claim: B256, head: B256, length: Duration) {
        self.cooldown_for(claim, length);
        if head != claim {
            self.cooldown_for(head, length);
        }
    }

    /// Like [`Self::cool_down_for`], for a head `peer` stalled on: only `peer`'s claims of it wait.
    pub(super) fn cool_down_stalled(
        &mut self,
        claim: B256,
        head: B256,
        peer: PeerId,
        length: Duration,
    ) {
        let now = Instant::now();
        self.stalled_by.retain(|hash, _| self.unavailable.get(hash).is_some_and(|t| *t > now));
        for hash in [claim, head] {
            // A hash already cooling for every peer stays so.
            let for_all = self.unavailable.get(&hash).is_some_and(|until| *until > now)
                && !self.stalled_by.contains_key(&hash);
            self.extend_unavailable(hash, length);
            if for_all {
                continue;
            }
            let peers = self.stalled_by.entry(hash).or_default();
            if !peers.contains(&peer) {
                peers.push(peer);
            }
        }
    }

    /// Remembers `hash` as not served for [`UNAVAILABLE_COOLDOWN`], dropping entries whose
    /// cooldown has elapsed.
    fn cooldown(&mut self, hash: B256) {
        self.cooldown_for(hash, UNAVAILABLE_COOLDOWN);
    }

    /// Like [`Self::cooldown`], for `length`, and for every peer even if the hash was cooling only
    /// for the peers that stalled on it. Never shortens one that is running.
    fn cooldown_for(&mut self, hash: B256, length: Duration) {
        self.extend_unavailable(hash, length);
        self.stalled_by.remove(&hash);
    }

    /// Keeps `hash` in `unavailable` for at least `length`, dropping entries whose time is up.
    fn extend_unavailable(&mut self, hash: B256, length: Duration) {
        let now = Instant::now();
        self.unavailable.retain(|_, until| *until > now);
        let until = self.unavailable.get(&hash).map_or(now + length, |old| (*old).max(now + length));
        self.unavailable.insert(hash, until);
    }
}

impl<P, C> Driver<P, C>
where
    P: SyncProvider,
    C: BlockClient<Block = Block> + 'static,
{
    /// Keeps the sync going: re-sends the target's forkchoice update, unless the engine condemned
    /// a block of its walk ([`Self::give_up_invalid`]); then resolves the next candidate unless a
    /// resolution, backfill or chunk is pending ([`Self::on_verdict`] continues). Never waits.
    pub(super) async fn catch_up(&mut self) {
        self.start_checks();
        self.note_caught_up();
        if let Some((peer, hash)) =
            self.sync.sync_target.as_ref().map(|target| (target.peer, target.head))
        {
            match self.walk_end() {
                // The engine named a block of the walk: no update for a head that descends from it.
                Some(end) => {
                    let reason = RejectReason::InvalidAncestor;
                    self.give_up_invalid(peer, hash, reason, Some(end)).await;
                }
                None => {
                    self.forkchoice_to_target(peer, hash).await;
                }
            }
        }
        self.drop_orphan_chunk();
        match self.catch_up_target() {
            Ok(Some((peer, head))) => {
                let syncing_to_it = self
                    .sync
                    .sync_target
                    .as_ref()
                    .is_some_and(|target| target.head == head.hash || target.claim == head.hash);
                let has_chunk =
                    self.sync.sync_target.as_ref().is_some_and(|target| target.has_chunk);
                if !syncing_to_it
                    && !has_chunk
                    && self.sync.resolving.is_none()
                    && self.backfill_idle()
                    && self.link.chunk_tip().is_none()
                {
                    self.start_resolution(SyncRequest { peer, hash: head.hash, td: head.td });
                }
            }
            Ok(None) => self.end_between_chunks(),
            Err(err) => {
                error!(target: "etc::driver", %err, "failed to compare the peers with the head")
            }
        }
    }

    /// Ends the wait for a claim's next chunk when nothing is left to resolve: no backfill, no
    /// chunk and no eligible claim while the head's total difficulty is indexed.
    fn end_between_chunks(&mut self) {
        if !self.sync.between_chunks
            || self.sync.sync_target.is_some()
            || !self.backfill_idle()
            || self.link.chunk_tip().is_some()
            || !matches!(self.local_head_td(), Ok((_, Some(_))))
        {
            return;
        }
        self.sync.between_chunks = false;
        self.publish_sync_phase();
    }

    /// Tells the network the node has caught up when a peer is connected, none claims more work
    /// than the local head and no backfill run is active: the network then takes transaction
    /// gossip at an equal head.
    fn note_caught_up(&self) {
        let peers = self.peer_state.peers();
        if !peers.is_empty()
            && self.backfill_idle()
            && let Ok((_, Some(head_td))) = self.local_head_td()
            && peers.values().all(|peer| peer.td <= head_td)
        {
            (self.caught_up)();
        }
    }

    /// The handles a resolution works with, cloned from the driver.
    pub(super) fn resolver(&self) -> Resolver<P, C> {
        Resolver {
            executor: self.executor.clone(),
            client: self.client.clone(),
            consensus: self.consensus.clone(),
            provider: self.provider.clone(),
            store: self.td.clone(),
            seals: self.seals.clone(),
            link: self.link.clone(),
            chunk: self.sync.chunk,
            min_chunk: min_chunk(self.sync.backfill_threshold),
            trusted: self.sync.trusted.clone(),
            max_fork_depth: self.sync.max_fork_depth,
            probe: self.probe.clone(),
            view: self.view.clone(),
            deep_walk: true,
            claimant: None,
        }
    }

    /// Drops a chunk in the link that no sync target owns, when no backfill is about to take it:
    /// the safety net behind every path that clears the target, because a stray chunk (tens of
    /// megabytes) would stop the far sync for good.
    pub(super) fn drop_orphan_chunk(&self) {
        let Some(tip) = self.link.chunk_tip() else { return };
        if self.link.is_active()
            || self.sync.sync_target.as_ref().is_some_and(|target| target.head == tip)
        {
            return;
        }
        warn!(target: "etc::driver", %tip, "a chunk no sync target owns was left in the link; dropping it");
        self.link.drop_chunk();
    }

    /// Whether no backfill is queued or running: a resolution may start.
    pub(super) fn backfill_idle(&self) -> bool {
        !self.link.is_active()
    }

    /// Starts the sync resolution `request` as a task of its own on the executor
    /// ([`spawn_work`]); [`Self::on_resolved`] acts on its outcome. The caller has checked that
    /// none is in flight.
    pub(super) fn start_resolution(&mut self, request: SyncRequest) {
        debug_assert!(self.sync.resolving.is_none(), "a sync resolution is in flight");
        self.sync.resolving = Some(request.hash);
        self.publish_sync_phase();
        self.sync.avoid = None;
        let mut resolver = self.resolver();
        resolver.deep_walk = !self.peer_state.deep_walk_denied(&request.peer);
        resolver.claimant = Some(request.peer);
        let rivals = self.rivals(&request);
        let work = spawn_work(
            &self.executor,
            resolve_sync(
                resolver,
                self.sync.verify_depth,
                self.sync.backfill_threshold,
                request.clone(),
                rivals,
            ),
        );
        self.sync.resolutions.push(Box::pin(async move {
            // A resolution task that panicked or was stopped resolved nothing, which `on_resolved`
            // treats like a failed blocking task: nothing is decided, the next tick tries again.
            work.await.unwrap_or_else(|| {
                debug!(target: "etc::driver", "sync resolution task ended without a result");
                Resolved {
                    request,
                    outcome: ResolveOutcome::Aborted,
                    outweighed: None,
                    dissent_failed: None,
                }
            })
        }));
    }

    /// Whether `peer`'s claim for `hash` may be resolved at `now`: not cached as invalid and not
    /// cooling down as unavailable, or cooling only for other peers that stalled on it.
    pub(super) fn is_claimable(&self, hash: &B256, peer: &PeerId, now: Instant) -> bool {
        let cooling = self.sync.unavailable.get(hash).is_some_and(|until| *until > now);
        let others_only = self.sync.stalled_by.get(hash).is_some_and(|by| !by.contains(peer));
        !self.live.invalid().contains(hash) && (!cooling || others_only)
    }

    /// The other claimants a chunk of `request`'s claim is compared with at its tip
    /// ([`rivals::dissenter`]), at most [`MAX_RIVALS`]: the peers other than the claimant eligible
    /// for [`Self::catch_up_target`] with another head of more total difficulty than the local
    /// head, trusted peers first, the others in an order a peer cannot predict. A snapshot: a
    /// peer gone by the time of the round does not answer.
    pub(super) fn rivals(&self, request: &SyncRequest) -> Vec<Rival> {
        use std::{collections::hash_map::RandomState, hash::BuildHasher};
        let Ok((_, Some(head_td))) = self.local_head_td() else { return Vec::new() };
        let now = Instant::now();
        let mut rivals: Vec<_> = self
            .peer_state
            .peers()
            .iter()
            .filter(|(id, peer)| {
                **id != request.peer && peer.hash != request.hash && peer.td > head_td
            })
            .filter(|(id, _)| !self.peer_state.is_peer_cooling(id))
            .filter(|(id, _)| !self.sync.dissent_failed(&request.hash, id))
            .filter(|(id, _)| self.needed_checks(id).is_none())
            .filter(|(id, peer)| {
                self.is_claimable(&peer.hash, id, now)
                    && self.has_block(peer.hash).is_ok_and(|held| !held)
            })
            .map(|(&peer, best)| Rival {
                request: SyncRequest { peer, hash: best.hash, td: best.td },
                deep_walk: !self.peer_state.deep_walk_denied(&peer),
            })
            .collect();
        // A peer cannot predict where it falls among the untrusted ones: identities are free, and
        // claiming the most work costs a liar nothing.
        let order = RandomState::new();
        rivals.sort_by_cached_key(|rival| {
            let peer = rival.request.peer;
            (Reverse(self.peer_state.is_trusted(&peer)), order.hash_one(peer))
        });
        rivals.truncate(MAX_RIVALS);
        rivals
    }

    /// The peer to catch up with: of those claiming more total difficulty than the local head has
    /// for a head the engine does not hold, the one claiming the most (a random eligible one after
    /// a resolution that produced no target, or after a chunk, [`SyncState::avoid`]); with a sync
    /// target set, only peers claiming more than it or having it as their head. Skips peers on
    /// cooldown and peers that owe a required block; `None` while the local head's total difficulty
    /// is not indexed. One database point read per candidate, inline on purpose: bounded by the
    /// session limit.
    ///
    /// The operator's trusted peers are preferred: when any is eligible the pick is made among
    /// them alone, whatever the others claim, and held to every rule of the others.
    pub(super) fn catch_up_target(&self) -> ProviderResult<Option<(PeerId, PeerHead)>> {
        let (head, head_td) = self.local_head_td()?;
        let Some(head_td) = head_td else {
            debug!(target: "etc::driver", head = head.number, "head total difficulty is not indexed yet; not catching up");
            return Ok(None);
        };
        // While a sync target is set, only a heavier head replaces it and its own peers resend
        // it: a running backfill ignores new targets, so the lighter or stale heads of other
        // peers would only cost a header fetch each and flip the target back and forth.
        let mut candidates: Vec<_> = self
            .peer_state
            .peers()
            .iter()
            .filter(|(_, peer)| peer.td > head_td)
            .filter(|(id, _)| !self.peer_state.is_peer_cooling(id))
            .filter(|(id, _)| self.needed_checks(id).is_none())
            .filter(|(_, peer)| {
                self.sync.sync_target
                    .as_ref()
                    .is_none_or(|target| {
                        peer.hash == target.head
                            || peer.hash == target.claim
                            || peer.td > target.claim_td
                    })
            })
            .collect();
        // Trusted peers first, each group by claimed work, highest first.
        candidates.sort_by_key(|(id, peer)| {
            (Reverse(self.peer_state.is_trusted(id)), Reverse(peer.td))
        });
        // The best acceptable claim, or a random acceptable one when the resolution before produced
        // no target or after a chunk (`SyncState::avoid`): claiming the most work costs a liar
        // nothing.
        let spread = self.sync.random_next || self.sync.avoid.is_some();
        let mut eligible = Vec::new();
        for (&peer, &best) in candidates {
            // A queued block is imported by its own tick: its hash is not resolved meanwhile.
            if self.is_claimable(&best.hash, &peer, Instant::now())
                && !self.live.is_queued(&best.hash)
                && !self.has_block(best.hash)?
            {
                eligible.push((peer, best));
                if !spread {
                    break;
                }
            }
        }
        if eligible.iter().any(|(peer, _)| self.peer_state.is_trusted(peer)) {
            eligible.retain(|(peer, _)| self.peer_state.is_trusted(peer));
        }
        if let Some(avoided) = self.sync.avoid
            && eligible.iter().any(|(peer, _)| *peer != avoided)
        {
            eligible.retain(|(peer, _)| *peer != avoided);
        }
        if eligible.is_empty() {
            return Ok(None);
        }
        let index = if spread { (self.sync.pick)(eligible.len()) % eligible.len() } else { 0 };
        Ok(Some(eligible[index]))
    }

    /// Acts on what a sync resolution produced. A head nobody serves is stale more often than not
    /// and its peer healthy, so the hash cools down ([`UNAVAILABLE_COOLDOWN`]) and the peer keeps
    /// its claim; a peer that serves another header for its head, or a head that fails the header
    /// rules, is dropped as a source; any other failure that is the claim's doing puts the peer on
    /// cooldown too. Otherwise the target is installed and the first update sent.
    pub(super) async fn on_resolved(&mut self, resolved: Resolved) {
        self.act_on_resolved(resolved).await;
        // Once, at the end: the phase stays `Syncing` from the resolution to the target it sets.
        self.publish_sync_phase();
    }

    async fn act_on_resolved(&mut self, resolved: Resolved) {
        let Resolved { request, outcome, outweighed, dissent_failed } = resolved;
        self.sync.resolving = None;
        self.view.update(|view| view.walk = None);
        // A dissenter whose own claim then failed to resolve pays as if it had been picked: the
        // same cooldowns, reports and removals, and it is not compared with this claim again.
        if let Some((dissent, failed)) = dissent_failed {
            debug!(target: "etc::driver", peer = %dissent.peer, claim = %dissent.hash, "the resolution of a dissenting claim failed; treating it as its own");
            self.sync.remember_failed_dissent(request.hash, dissent.peer);
            let SyncRequest { peer, hash, td } = dissent;
            self.on_head_resolved(peer, hash, td, failed).await;
        }
        // A claim whose verified chunk another claimant's outweighed at the same tip number is not
        // proven false (its work is real), but resolving it again at once would only lose again:
        // its head and its peer rest for the usual time, so the next chunks come from the others.
        if let Some(loser) = outweighed {
            debug!(target: "etc::driver", peer = %loser.peer, claim = %loser.hash, "a claim's chunk was outweighed at its tip by another claimant's; resting it");
            self.sync.cooldown(loser.hash);
            self.peer_state.cooldown_peer(loser.peer);
        }
        let SyncRequest { peer, hash, td } = request;
        // A claim that came to a target tells how far above the built-in checkpoint the network
        // is: warn the operator when the release's checkpoint is old.
        if matches!(outcome, ResolveOutcome::Target { .. })
            && let Some((_, number)) = self.view.get().claim.filter(|(claim, _)| *claim == hash)
        {
            self.note_claimed_head(number);
        }
        // A target makes the next pick the best claim, no target toggles a random pick
        // (`SyncState::random_next`) and ends a far sync; a resolution that decided nothing (a
        // backfill started) changes neither.
        match self.on_head_resolved(peer, hash, td, outcome).await {
            Decision::Targeted => {
                self.sync.random_next = false;
                self.sync.between_chunks = false;
            }
            Decision::NoTarget => {
                self.sync.random_next = !self.sync.random_next;
                self.sync.between_chunks = false;
            }
            Decision::Undecided => {}
        }
    }

    /// Handles the resolution of `peer`'s claimed head `claim` (claimed total difficulty
    /// `claimed`); `outcome` is how it ended. A head with no walk is weighed by its real total
    /// difficulty while the local head's is indexed; any other is followed only when the verified
    /// work beats the local head ([`Self::follow`]). The one forkchoice update names the head (a
    /// far claim's chunk tip) after the chunk is offered in the link. Returns what was decided.
    pub(super) async fn on_head_resolved(
        &mut self,
        peer: PeerId,
        claim: B256,
        claimed: U256,
        outcome: ResolveOutcome,
    ) -> Decision {
        let (hash, number, weighing) = match outcome {
            ResolveOutcome::Target { hash, number, weighing } => (hash, number, weighing),
            ResolveOutcome::HeadUnavailable => {
                debug!(target: "etc::driver", %peer, %claim, "the claimant did not serve its own head; skipping the hash");
                self.sync.cooldown(claim);
                self.peer_state.cooldown_peer(peer);
                return Decision::NoTarget;
            }
            ResolveOutcome::WrongHeader { got } => {
                warn!(target: "etc::driver", %peer, %claim, %got, "peer served another header for its head");
                self.peer_state.remove_peer(&peer);
                self.peer_state.cooldown_peer(peer);
                return Decision::NoTarget;
            }
            ResolveOutcome::HeadTransient(err) => {
                // Not cached as invalid (time fixes it) but not free: the clock check precedes the
                // seal. The claim and its peer rest until the clock can pass it.
                debug!(target: "etc::driver", %peer, %claim, %err, "best peer's head is transiently invalid; cooling it down");
                let wait = clock_wait(&err);
                self.sync.cooldown_for(claim, wait);
                self.peer_state.cooldown_peer_for(peer, wait);
                return Decision::NoTarget;
            }
            ResolveOutcome::HeadInvalid(err) => {
                warn!(target: "etc::driver", %peer, %claim, %err, "best peer's head is invalid");
                self.peer_state.remove_peer(&peer);
                self.peer_state.cooldown_peer(peer);
                self.reject(Origin::Peer(peer), claim, RejectReason::Header(err));
                return Decision::NoTarget;
            }
            ResolveOutcome::Misleading(why) => {
                // The claimant answered a request aimed at it with something no honest peer sends.
                warn!(target: "etc::driver", %peer, %claim, why, "best peer misled the probe or the walk of its ancestor");
                self.peer_state.remove_peer(&peer);
                self.peer_state.cooldown_peer(peer);
                self.sync.cooldown(claim);
                return Decision::NoTarget;
            }
            ResolveOutcome::Overclaimed { claimed, verified } => {
                // The headers hash-link to the head the claimant named and carry less work than it
                // said: nobody else can have made that claim false. Reported and dropped as a
                // source like any lie the claimant told to a request aimed at it.
                warn!(target: "etc::driver", %peer, %claim, %claimed, %verified, "best peer claimed more total difficulty than its chain carries");
                self.probe.report_bad(peer);
                self.peer_state.remove_peer(&peer);
                self.peer_state.cooldown_peer(peer);
                self.sync.cool_down(claim, claim);
                return Decision::NoTarget;
            }
            ResolveOutcome::DeepWalkFailed { why, misled } => {
                // The claimant chose a deep attachment and its own chain failed the walk: it rests
                // for an hour and is not walked below the verify depth again this session; one that
                // showed an ancestor its chain does not pass through is also dropped as a source
                // (reported). The claim rests for the usual time only: other peers claim the same head.
                warn!(target: "etc::driver", %peer, %claim, why, misled, "the walk of a deep fork the best peer showed failed on its chain; resting the peer");
                if misled {
                    self.peer_state.remove_peer(&peer);
                }
                self.peer_state.cooldown_peer_for(peer, DEEP_WALK_COOLDOWN);
                self.peer_state.deny_deep_walk(peer);
                self.sync.cool_down(claim, claim);
                return Decision::NoTarget;
            }
            ResolveOutcome::Excluded { number, required, found, directed } => {
                // The chain holds a block a required block excludes: nothing is cached as invalid,
                // the claimant is handled like one that misleads (`refuse_excluded_claim`).
                warn!(target: "etc::driver", %peer, %claim, number, %required, %found, directed, "best peer's chain holds a block a required block excludes");
                self.refuse_excluded_claim(peer, claim, claim, directed);
                return Decision::NoTarget;
            }
            ResolveOutcome::ChunkInvalid { err, number, bad } => {
                // A header of the claimed chunk fails the rules (usually its seal): its hash is
                // rejected.
                warn!(target: "etc::driver", %peer, %claim, %bad, number, %err, "a header of the best peer's chain is invalid");
                self.peer_state.remove_peer(&peer);
                self.peer_state.cooldown_peer(peer);
                self.sync.cooldown(claim);
                self.reject(Origin::Peer(peer), bad, RejectReason::Header(err));
                return Decision::NoTarget;
            }
            ResolveOutcome::LocalHead(err) => {
                error!(target: "etc::driver", %err, "failed to read the local head for a sync target");
                return Decision::NoTarget;
            }
            ResolveOutcome::Aborted => {
                // Not the peer's doing, but not to be retried on every tick either: the hash
                // cools down, and the next best claim is tried meanwhile.
                debug!(target: "etc::driver", %peer, %claim, "the resolution of the best peer's head was aborted; skipping the hash");
                self.sync.cooldown(claim);
                return Decision::NoTarget;
            }
            ResolveOutcome::Busy => return Decision::Undecided,
            ResolveOutcome::OverBudget => {
                // A dissent the dissenter's own chain could not back in time: its claim and its
                // peer rest, as for a walk that was too slow.
                debug!(target: "etc::driver", %peer, %claim, "the resolution of a dissenting claim took longer than its budget; resting it");
                self.sync.cooldown(claim);
                self.peer_state.cooldown_peer(peer);
                return Decision::NoTarget;
            }
        };
        // The path the resolution took decides how the head is weighed, not what the store holds
        // by now (a walk lasts minutes): `Weighing::Parent` is only for a head `resolve_sync` made
        // no walk for. Every walked head goes through `follow`; a head never checked against its
        // parent must not get a parent total difficulty that turned up later.
        let (proven, chunk, walk) = match weighing {
            Weighing::Parent(header) => {
                let parent_td = match self.td.header_td_or_compute(header.parent_hash) {
                    Ok(parent_td) => parent_td,
                    Err(err) => {
                        error!(target: "etc::driver", %err, "failed to look up the head's parent total difficulty");
                        return Decision::NoTarget;
                    }
                };
                match parent_td {
                    // A peer's total difficulty is only a hint: compute the head's real one from
                    // the parent's and require it to beat the local head before any update, so a
                    // lighter sibling or an old uncle cannot be claimed into canonicality.
                    Some(parent_td) => {
                        let td = parent_td + header.difficulty;
                        match self.local_head_td() {
                            Ok((head, Some(head_td)))
                                if !is_better_head((td, header.number), (head_td, head.number)) =>
                            {
                                // The same verdict as `follow`'s: the hash does not beat the local
                                // head (a property of the hash, so another peer claiming it is not
                                // resolved every tick) and the claim was false.
                                debug!(target: "etc::driver", %peer, %claim, %td, %head_td, head = head.number, "peer's head is not actually heavier; not syncing");
                                self.sync.cooldown(claim);
                                self.peer_state.cooldown_peer(peer);
                                return Decision::NoTarget;
                            }
                            Ok((_, Some(_))) => {}
                            // The comparison cannot be made and a head is never named without it:
                            // the hash cools down, not the peer, as in `follow`; it is resolved
                            // again once the indexer reaches the head.
                            Ok((head, None)) => {
                                debug!(target: "etc::driver", %peer, %claim, %td, head = head.number, "the local head's total difficulty is not indexed; not syncing");
                                self.sync.cooldown(claim);
                                return Decision::NoTarget;
                            }
                            Err(err) => {
                                error!(target: "etc::driver", %err, "failed to read the local head's total difficulty");
                                return Decision::NoTarget;
                            }
                        }
                        (td, None, None)
                    }
                    // The parent's total difficulty is gone since the resolution: nothing is
                    // verified, `follow` refuses the head.
                    None => {
                        let Some(proven) =
                            self.follow(peer, claim, hash, number, claimed, None, false)
                        else {
                            return Decision::NoTarget;
                        };
                        (proven, None, None)
                    }
                }
            }
            // A disconnected head's claim proves nothing: the head is followed only when the walk
            // proved enough work (`follow`).
            Weighing::Walked(descent, walk) => {
                let Some(proven) =
                    self.follow(peer, claim, hash, number, claimed, Some(descent), false)
                else {
                    return Decision::NoTarget;
                };
                (proven, None, walk)
            }
            Weighing::Chunk { proof, chunk } => {
                // A chunk through a block known invalid is refused before anything is unwound. Not
                // cached nor reported: the record may hold a valid block the pipeline unwound on.
                if let Some(bad) = self.condemned.first_in(chunk.headers()) {
                    let (bad, number) = (bad.hash(), bad.number);
                    warn!(target: "etc::driver", %peer, %claim, %bad, number, "the best peer's chain holds a block known to be invalid");
                    self.peer_state.remove_peer(&peer);
                    self.peer_state.cooldown_peer(peer);
                    self.sync.cool_down(claim, hash);
                    return Decision::NoTarget;
                }
                let descent = Some(Descent::Proven(proof));
                let Some(proven) = self.follow(peer, claim, hash, number, claimed, descent, true)
                else {
                    // The local head moved while the seals were verified: nothing will consume the
                    // chunk.
                    return Decision::NoTarget;
                };
                (proven, Some(chunk), None)
            }
        };
        // Events were handled while the resolution ran: do not target the head of a peer that has
        // disconnected since (the claim is resolved again).
        if !self.peer_state.peers().contains_key(&peer) {
            debug!(target: "etc::driver", %peer, %claim, "sync source disconnected while its head was resolved; not syncing");
            return Decision::NoTarget;
        }
        // The chunk is offered here and nowhere else. A far tip with no chunk to hand over (a
        // backfill started meanwhile) is not named, or the engine would start a backfill that finds
        // nothing: the claim is resolved again afterwards. A tip no longer far is named without a
        // chunk and executed live.
        let local_now = match self.local_head() {
            Ok(local) => local,
            Err(err) => {
                error!(target: "etc::driver", %err, "failed to read the local head for a sync target");
                return Decision::NoTarget;
            }
        };
        let far = is_far(local_now.number, number, self.sync.backfill_threshold);
        let (mut has_chunk, mut walk) = (false, walk);
        if far {
            match chunk {
                Some(chunk) if !self.link.is_active() => {
                    // The slot is empty here in practice; if not, nothing is named, and the
                    // orphan held is dropped by the next `catch_up`.
                    if let Err(refused) = self.link.offer_chunk(chunk) {
                        warn!(
                            target: "etc::driver",
                            held = %refused.held,
                            offered = %refused.offered,
                            "the link holds another chunk; not naming the far tip"
                        );
                        return Decision::Undecided;
                    }
                    has_chunk = true;
                }
                // No chunk to hand over (a backfill is running, or the local head moved away from a
                // head that was resolved as near): naming the tip would start a backfill that finds
                // nothing.
                _ => {
                    debug!(target: "etc::driver", %peer, %claim, number, "no chunk can be handed over for a far tip; not naming it");
                    return Decision::Undecided;
                }
            }
        } else if let Some(chunk) = chunk {
            // Executed live: the chunk's walk stays with the target, as a near walk's does.
            walk = Some(Arc::new(Walk::of(chunk.base().td, chunk.headers())));
        }
        // Makes the head the sync target; the stall clock starts from the progress now
        // (`SYNC_TARGET_STALL`), and one that cannot be read counts as zero until the next tick.
        let progress = self.sync_progress().unwrap_or_default();
        self.sync.chunk_from = local_now.number;
        self.sync.chunk_started = Some(Instant::now());
        self.set_target(SyncTarget {
            peer,
            claim,
            claim_td: claimed,
            head: hash,
            head_number: number,
            work: proven,
            has_chunk,
            progress,
            progress_at: Instant::now(),
            walk,
        });
        let from = self.sync.chunk_from;
        let (tip, start) = (fmt_int(number), fmt_int(from + 1));
        let (hash_short, peer_short) = (short_hash(hash), short_peer(&peer));
        if has_chunk {
            info!(target: "etc::sync", "Sync target #{tip} ({hash_short}) | chunk #{start}..#{tip} | peer {peer_short}");
        } else {
            info!(target: "etc::sync", "Sync target #{tip} ({hash_short}) | live, from #{start} | peer {peer_short}");
        }
        debug!(target: "etc::driver", number, head = %hash, %claim, %proven, %peer, has_chunk, "syncing to the best peer's head");
        self.forkchoice_to_target(peer, hash).await;
        Decision::Targeted
    }

    /// Whether the descent lets the driver follow `head` (at `number`), the claimed head `claim` or
    /// the tip of a chunk of its chain, for which `peer` claims `claimed`. The verified work must
    /// be known, the local head's total difficulty indexed (else only the hash cools down), reach
    /// the claim when `head` is the claim, and beat the local head as it is now
    /// ([`is_better_head`]); a failure cools the claim, head and peer down. Returns the verified
    /// total difficulty; for an intermediate chunk the claim is only a hint.
    #[expect(clippy::too_many_arguments, reason = "each argument is a separate fact of the claim")]
    pub(super) fn follow(
        &mut self,
        peer: PeerId,
        claim: B256,
        head: B256,
        number: u64,
        claimed: U256,
        descent: Option<Descent>,
        chunk: bool,
    ) -> Option<U256> {
        let reason = match descent {
            Some(Descent::Proven(Proof { td, attached_at })) => {
                let (local, local_td) = match self.local_head_td() {
                    Ok((local, Some(local_td))) => (local, local_td),
                    Ok((_, None)) => {
                        debug!(target: "etc::driver", %head, number, "the local head's total difficulty is not indexed; not syncing");
                        self.sync.cool_down(claim, head);
                        return None;
                    }
                    Err(err) => {
                        error!(target: "etc::driver", %err, "failed to read the local head's total difficulty");
                        return None;
                    }
                };
                if head == claim && td < claimed {
                    debug!(target: "etc::driver", %peer, %head, number, %td, %claimed, "claimed total difficulty exceeds the verified work; not syncing");
                    self.sync.cool_down(claim, head);
                    self.peer_state.cooldown_peer(peer);
                    return None;
                }
                if !is_better_head((td, number), (local_td, local.number)) {
                    debug!(target: "etc::driver", %peer, %head, number, %td, %local_td, local = local.number, "verified chain is not heavier than the local head; not syncing");
                    self.sync.cool_down(claim, head);
                    self.peer_state.cooldown_peer(peer);
                    return None;
                }
                debug!(target: "etc::driver", %head, number, %td, attached_at, chunk, "the walk proved the work of the head");
                return Some(td);
            }
            Some(Descent::Deferred(reason)) => {
                debug!(target: "etc::driver", %head, number, reason, "catch-up target cannot be weighed yet; not syncing");
                self.sync.cool_down(claim, head);
                return None;
            }
            Some(Descent::ForkTooDeep) => {
                // Nothing changes until the operator acts, so the claim rests as long as for an
                // unwind refusal (`UNWIND_REFUSED_COOLDOWN`); this is the one place it warns.
                warn!(target: "etc::driver", %peer, %head, number, "the chain of a peer forks more than the maximum fork depth below the local head; not following it. If it is the chain you want, rewind the node to a block below its fork point (the unwind needs the history of the blocks it removes)");
                self.sync.cool_down_for(claim, head, UNWIND_REFUSED_COOLDOWN);
                self.peer_state.cooldown_peer_for(peer, UNWIND_REFUSED_COOLDOWN);
                return None;
            }
            Some(Descent::Refused(reason)) => reason,
            None => "the descent was not verified",
        };
        debug!(target: "etc::driver", %head, number, reason, "catch-up target is not proven to outweigh the local chain; not syncing");
        self.sync.cool_down(claim, head);
        self.peer_state.cooldown_peer(peer);
        None
    }

    /// Makes `target` the sync target. Every assignment goes through here: the chunk in the link
    /// belongs to the target whose head is its tip, so any other target drops it.
    pub(super) fn set_target(&mut self, target: SyncTarget) {
        if self.link.chunk_tip() != Some(target.head) {
            self.link.drop_chunk();
        }
        if let Some(old) = self.sync.sync_target.take().filter(|old| old.head != target.head) {
            self.sync.remember_cleared(&old);
        }
        self.sync.sync_target = Some(target);
        self.publish_sync_phase();
    }

    /// Publishes the sync phase for the mining gate: `Syncing` while a resolution is in flight, a
    /// target is set or a far sync is between chunks, `Idle` otherwise, until it latches
    /// ([`crate::local::SyncPhase`]).
    pub(super) fn publish_sync_phase(&self) {
        if let Some(local) = &self.local {
            local.follow_sync(
                self.sync.resolving.is_some()
                    || self.sync.sync_target.is_some()
                    || self.sync.between_chunks,
            );
        }
    }

    /// Latches the sync phase: a sync reached its target or a peer's block became the head.
    pub(super) fn latch_sync_phase(&self) {
        if let Some(local) = &self.local {
            local.latch();
        }
    }

    /// Whether [`Self::catch_up_target`] finds a claim heavier than `claim_td`. A failed read
    /// counts as one: the latch is for good, so it must not rest on a guess; the next call retries.
    fn heavier_claim_than(&self, claim_td: U256) -> bool {
        match self.catch_up_target() {
            Ok(found) => found.is_some_and(|(_, head)| head.td > claim_td),
            Err(err) => {
                error!(target: "etc::driver", %err, "failed to compare the peers with the head");
                true
            }
        }
    }

    /// The treatment of a peer whose claimed chain holds a block a required block excludes:
    /// reported (`BadMessage`), dropped as a source and cooled, with `claim` and `head` cooling
    /// down; nothing is cached as invalid. With `disconnect` it is also disconnected
    /// ([`ChainProbe::disconnect`]) when the proof came from the peer itself.
    pub(super) fn refuse_excluded_claim(
        &mut self,
        peer: PeerId,
        claim: B256,
        head: B256,
        disconnect: bool,
    ) {
        self.probe.report_bad(peer);
        if disconnect {
            self.probe.disconnect(peer);
        }
        self.peer_state.remove_peer(&peer);
        self.peer_state.cooldown_peer(peer);
        self.sync.cool_down(claim, head);
    }

    /// Gives up the sync target, and with it the chunk handed over for it that the backfill has
    /// not taken (the slot is empty already when it has). The target is remembered
    /// ([`SyncState::cleared`]) for a verdict of the run that goes on.
    pub(super) fn clear_target(&mut self) {
        if let Some(old) = self.sync.sync_target.take() {
            self.sync.remember_cleared(&old);
        }
        self.link.drop_chunk();
        self.publish_sync_phase();
    }

    /// How far the node has synced, per component ([`SyncProgress`]): the best block, the
    /// checkpoint of every stage of [`StageId::ALL`] (zero without one) and the backfill's own
    /// counter. Point reads and an atomic load, like [`Self::local_head`].
    pub(super) fn sync_progress(&self) -> ProviderResult<SyncProgress> {
        let mut progress = SyncProgress {
            best: self.provider.best_block_number()?,
            backfill: self.link.progress(),
            ..Default::default()
        };
        for (slot, stage) in progress.stages.iter_mut().zip(StageId::ALL) {
            let checkpoint = self.provider.get_stage_checkpoint(stage)?;
            *slot = checkpoint.map_or(0, |checkpoint| checkpoint.block_number);
        }
        Ok(progress)
    }

    /// Gives up the sync target when no component of the sync progress ([`Self::sync_progress`])
    /// has increased for [`SYNC_TARGET_STALL`]: its peer and head cool down so that other claims,
    /// which a target excludes, can be tried. A target nobody can serve would otherwise keep the
    /// engine answering `SYNCING`. A running pipeline goes on; clearing the target only stops the
    /// re-sending.
    pub(super) fn expire_stalled_target(&mut self) {
        if self.sync.sync_target.is_none() {
            return;
        }
        let progress = match self.sync_progress() {
            Ok(progress) => progress,
            Err(err) => {
                error!(target: "etc::driver", %err, "failed to read the sync progress for the sync target");
                return;
            }
        };
        let Some(target) = self.sync.sync_target.as_mut() else { return };
        let advanced = progress.advanced_since(&target.progress);
        target.progress = progress;
        if advanced {
            target.progress_at = Instant::now();
        } else if target.progress_at.elapsed() >= SYNC_TARGET_STALL {
            let (peer, head, claim, head_number) =
                (target.peer, target.head, target.claim, target.head_number);
            warn!(target: "etc::driver", %peer, %head, number = head_number, best = progress.best, "no pipeline stage has advanced towards the sync target; giving it up");
            self.peer_state.cooldown_peer(peer);
            self.sync.cool_down_stalled(claim, head, peer, UNAVAILABLE_COOLDOWN);
            self.clear_target();
        }
    }

    /// The block the sync target's forkchoice update may name now (`hash`, the target's head), or
    /// `None` when nothing may be sent. The engine never compares total difficulty, so the update
    /// is held to the local head as it is when sent: a target canonical already is sent as is;
    /// otherwise the local head's total difficulty must be indexed (else wait) and the verified
    /// work ([`SyncTarget::work`]) must beat it, else the target is given up
    /// ([`Self::clear_target`]) without penalising anyone: the claim was true when verified.
    pub(super) async fn reconfirm_target(&mut self, hash: B256) -> Option<B256> {
        let (peer, head, head_number, head_work, claim) =
            self.sync.sync_target.as_ref().map(|target| {
                (target.peer, target.head, target.head_number, target.work, target.claim)
            })?;
        debug_assert_eq!(head, hash, "the sync target is sent as it was named");
        // A target that is not the required block at its number is never named, even when the local
        // chain has it already (the operator decides, `log_local_chain_audit`). Every send passes
        // here; the peer is treated as for a claim that holds an excluded block.
        if let Some(required) = self.required().excludes(head_number, head) {
            warn!(target: "etc::driver", %peer, %head, number = head_number, %required, "the sync target is not the required block at its number; giving it up");
            self.refuse_excluded_claim(peer, claim, head, true);
            self.clear_target();
            return None;
        }
        let (local, local_td) = match self.local_head_td() {
            Ok(local) => local,
            Err(err) => {
                error!(target: "etc::driver", %err, "failed to read the local head's total difficulty");
                return None;
            }
        };
        match self.provider.block_hash(head_number) {
            Ok(Some(canonical)) if canonical == head => return Some(head),
            Ok(_) => {}
            Err(err) => {
                error!(target: "etc::driver", %err, "failed to look up the sync target in the canonical chain");
                return None;
            }
        }
        let Some(local_td) = local_td else {
            debug!(target: "etc::driver", %peer, %head, local = local.number, "the local head's total difficulty is not indexed; not sending the sync target yet");
            return None;
        };
        if !is_better_head((head_work, head_number), (local_td, local.number)) {
            debug!(target: "etc::driver", %peer, %head, number = head_number, %head_work, %local_td, local = local.number, "the sync target no longer beats the local head; giving it up");
            self.clear_target();
            return None;
        }
        Some(head)
    }

    /// Sends the forkchoice update that makes the engine download or backfill to the target `hash`
    /// of `peer`, held first to the local head ([`Self::reconfirm_target`]). `VALID` ends the sync;
    /// an invalid one drops the peer and offers the walk's valid end ([`Self::give_up_invalid`]),
    /// once the engine's record names it ([`Self::awaits_the_record`]).
    /// Returns whether the engine answered `VALID`.
    pub(super) async fn forkchoice_to_target(&mut self, peer: PeerId, hash: B256) -> bool {
        let Some(hash) = self.reconfirm_target(hash).await else { return false };
        match self.send_forkchoice(hash).await {
            Some(PayloadStatusEnum::Valid) => {
                debug!(target: "etc::driver", %hash, "reached the sync target");
                self.announce_synced_head(hash);
                if let Some(target) =
                    self.sync.sync_target.as_ref().filter(|target| target.head == hash)
                {
                    let blocks = target.head_number.saturating_sub(self.sync.chunk_from);
                    let took = self.sync.chunk_started.map_or_else(String::new, |started| {
                        format!(" | {} blocks in {:.1}s", fmt_int(blocks), started.elapsed().as_secs_f64())
                    });
                    info!(
                        target: "etc::sync",
                        "Reached sync target #{} ({}){took}",
                        fmt_int(target.head_number),
                        short_hash(target.head),
                    );
                    // Between chunks the head is stale; the next chunk comes from another peer if
                    // any (`SyncState::avoid`).
                    let (reached_claim, claim_td) = (target.head == target.claim, target.claim_td);
                    if !reached_claim {
                        self.sync.avoid = Some(target.peer);
                        self.sync.between_chunks = true;
                    } else if let Some(old) = self.sync.sync_target.take() {
                        self.sync.remember_cleared(&old);
                        // A lagging peer's claim is not the tip: latch only when none is heavier.
                        if self.heavier_claim_than(claim_td) {
                            self.sync.between_chunks = true;
                        } else {
                            self.latch_sync_phase();
                        }
                    }
                    self.clear_target();
                }
                return true;
            }
            Some(PayloadStatusEnum::Invalid { validation_error }) => {
                let end = self.walk_end();
                if end.is_none() && self.awaits_the_record(hash) {
                    return false;
                }
                let reason = RejectReason::Engine(validation_error);
                self.give_up_invalid(peer, hash, reason, end).await;
            }
            Some(PayloadStatusEnum::Syncing | PayloadStatusEnum::Accepted) => {
                trace!(target: "etc::driver", %hash, "engine is syncing to the target");
            }
            None => {}
        }
        false
    }

    /// Whether the target `hash`, answered `INVALID` with no block of its walk recorded, is kept:
    /// the answer comes straight back while the engine's event still travels, so the next tick
    /// looks again ([`Self::catch_up`]). For a [`TICK`] from the first such answer, for a walk.
    fn awaits_the_record(&mut self, hash: B256) -> bool {
        if self.sync.sync_target.as_ref().is_none_or(|target| target.walk.is_none()) {
            return false;
        }
        let now = Instant::now();
        match self.sync.invalid_answered {
            Some((answered, since)) if answered == hash => now.duration_since(since) < TICK,
            _ => {
                self.sync.invalid_answered = Some((hash, now));
                true
            }
        }
    }

    /// The lowest block of the sync target's walk the engine condemned, with its parent.
    fn walk_end(&self) -> Option<WalkEnd> {
        let walk = self.sync.sync_target.as_ref()?.walk.as_ref()?;
        let bad = self.condemned.lowest_in(walk)?;
        Some((bad, walk.parent_of(bad)))
    }

    /// Gives the sync target up for an invalid chain: its peer is dropped and cooled, the claim
    /// and `head` cool down and `head` is rejected. Then the valid end of its walk, `end`'s parent,
    /// is offered for the head; it is not the claim, so it does not latch.
    async fn give_up_invalid(
        &mut self,
        peer: PeerId,
        head: B256,
        reason: RejectReason,
        end: Option<WalkEnd>,
    ) {
        let claim = self.sync.sync_target.as_ref().map_or(head, |target| target.claim);
        self.peer_state.remove_peer(&peer);
        self.peer_state.cooldown_peer(peer);
        self.sync.cool_down(claim, head);
        self.reject(Origin::Peer(peer), head, reason);
        self.clear_target();
        if let Some((bad, Some(parent))) = end {
            debug!(target: "etc::driver", %peer, bad = %bad.hash, number = bad.number, "the engine condemned a block of the walk; offering its parent for the head");
            if let Err(err) = self.offer_head(parent, None, false).await {
                error!(target: "etc::driver", %err, "failed to offer the valid end of a walk for the head");
            }
        }
    }

    /// The verdict channel lagged: verdicts were lost, and with them the reason the backfill
    /// ended. The sync target is given up, which is what every verdict that is not `Reached`
    /// does, and `Reached` is found out by the engine's `VALID` the next time the head is named.
    pub(super) fn on_verdicts_missed(&mut self, missed: u64) {
        warn!(target: "etc::driver", missed, "driver fell behind; missed backfill verdicts");
        self.live.forget_inserted();
        if let Some((head, claim)) =
            self.sync.sync_target.as_ref().map(|target| (target.head, target.claim))
        {
            self.sync.cool_down(claim, head);
            self.clear_target();
        }
    }

    /// Acts on what the engine's backfill said about the head it was asked to sync to. It arrives
    /// before the backfill tells the engine it finished, so the target is gone, and its hash
    /// cooling down, before the next tick could send the same update again. A verdict for another
    /// head is ignored, except `Stalled` and `Unwound` for a target given up. `Reached` sends the
    /// update at once (`VALID` ends the sync or, for a chunk, resolves the claim again);
    /// `RolledBack` gives the target up and cools nothing; anything else gives it up and cools the
    /// claim and head down; an invalid block condemns the head and its peer like `INVALID`, and is
    /// recorded ([`super::condemned::Condemned::condemn`]) whatever the target.
    pub(super) async fn on_verdict(&mut self, verdict: Verdict) {
        let Verdict { target, kind } = verdict;
        // Any run ending prunes the engine's tree, whatever its target.
        self.live.forget_inserted();
        // Whatever the target, a later chunk through the bad block is refused before any unwind.
        if let VerdictKind::Unwound { bad_block } = kind {
            self.condemned.condemn(bad_block);
        }
        let Some((peer, head, claim)) = self
            .sync
            .sync_target
            .as_ref()
            .filter(|current| current.head == target)
            .map(|current| (current.peer, current.head, current.claim))
        else {
            // A run stalled after its target was given up (its source disconnected before
            // `BACKFILL_STALL`, say): the same treatment, or the source would claim the same head
            // again, be picked again and withhold the same body again.
            if let VerdictKind::Stalled { block } = kind
                && let Some(ClearedTarget { head, claim, peer }) = self.sync.take_cleared(target)
            {
                warn!(target: "etc::driver", %peer, %head, block, "the backfill stalled for a sync target already given up: nobody served the bodies from block {block} on; the claim and the peer are left alone for an hour");
                self.sync.cool_down_stalled(claim, head, peer, STALLED_COOLDOWN);
                self.peer_state.cooldown_peer_for(peer, STALLED_COOLDOWN);
                return;
            }
            if let VerdictKind::Unwound { bad_block } = kind
                && let Some(ClearedTarget { head, claim, peer }) = self.sync.take_cleared(target)
            {
                warn!(target: "etc::driver", %peer, %head, %bad_block, "the backfill met an invalid block on the way to a sync target already given up");
                self.give_up_unwound(peer, claim, head, bad_block);
                return;
            }
            debug!(target: "etc::driver", %target, ?kind, "verdict for a head that is not the sync target");
            return;
        };
        match kind {
            VerdictKind::Reached => {
                // `VALID` cleared the target: the next chunk is resolved now, not at the tick.
                if self.forkchoice_to_target(peer, head).await && self.sync.sync_target.is_none() {
                    self.catch_up().await;
                }
            }
            VerdictKind::Unwound { bad_block } => {
                warn!(target: "etc::driver", %peer, %head, %bad_block, "the backfill met an invalid block on the way to the sync target");
                self.give_up_unwound(peer, claim, head, bad_block);
                self.clear_target();
            }
            VerdictKind::RequiredBlock { number } => {
                warn!(target: "etc::driver", %peer, %head, number, "the backfill declined a chunk that holds a block that is not the required one at its number");
                self.probe.report_bad(peer);
                self.peer_state.remove_peer(&peer);
                self.peer_state.cooldown_peer(peer);
                self.sync.cool_down(claim, head);
                self.clear_target();
            }
            VerdictKind::RequiredBlockLocal { number } => {
                // The excluded block is in the node's own chain, not in what the peer sent: nobody
                // is reported or dropped. The claim and the peer cool down only so the next claim
                // is not walked, sealed and declined at once; the operator decides, as at startup.
                error!(target: "etc::driver", %peer, %head, number, "the local chain holds an excluded block at {number}, not the required one (the chain's pins, the checkpoint built into this release, or --required-block-hashes). The node does not exit and does not unwind: the operator must decide (rewind the node below block {number}, use a datadir of the right chain, or start with --etc.no-checkpoint if the built-in checkpoint is the wrong one). The chunk was declined and the peer is not penalised");
                self.peer_state.cooldown_peer(peer);
                self.sync.cool_down(claim, head);
                self.clear_target();
            }
            VerdictKind::UnwindRefused(reason) => {
                // The node cannot unwind to where this chain forks (pruned history): retrying would
                // walk, seal and offer the same chunk again, so claim, head and peer rest for an
                // hour. Nobody's fault: no report, nothing cached.
                warn!(target: "etc::driver", %peer, %head, %reason, "the node cannot unwind that deep (pruned history): it will not follow this fork. The operator must resync the node or unprune it to follow that fork; the claim and the peer are left alone for an hour");
                self.sync.cool_down_for(claim, head, UNWIND_REFUSED_COOLDOWN);
                self.peer_state.cooldown_peer_for(peer, UNWIND_REFUSED_COOLDOWN);
                self.clear_target();
            }
            VerdictKind::Stalled { block } => {
                // A body of the chunk nobody served: a slow or lost body proves nothing, so no
                // report and no removal; claim, head and peer rest for an hour so the same chunk
                // does not hold the engine again every few minutes.
                warn!(target: "etc::driver", %peer, %head, block, "the backfill stalled: nobody served the bodies from block {block} on; the claim and the peer are left alone for an hour");
                self.sync.cool_down_stalled(claim, head, peer, STALLED_COOLDOWN);
                self.peer_state.cooldown_peer_for(peer, STALLED_COOLDOWN);
                self.clear_target();
            }
            VerdictKind::RolledBack => {
                // Nobody's fault and nothing to wait for: the node is on the fork's base now, so
                // the next tick resolves the claim again and anchors there. Bounded by the
                // rollback it needs (`docs/architecture/sync.md`, "Verdicts").
                debug!(
                    target: "etc::driver", %peer, %head,
                    "the backfill rolled the node back under the chunk; resolving the claim again"
                );
                self.clear_target();
            }
            kind => {
                debug!(target: "etc::driver", %peer, %head, ?kind, "the backfill did nothing for the sync target; giving it up");
                self.sync.cool_down(claim, head);
                self.clear_target();
            }
        }
    }

    /// The treatment of `peer`'s target `head` (of `claim`) whose run unwound on `bad_block`.
    fn give_up_unwound(&mut self, peer: PeerId, claim: B256, head: B256, bad_block: B256) {
        self.peer_state.remove_peer(&peer);
        self.peer_state.cooldown_peer(peer);
        self.sync.cool_down(claim, head);
        let reason = format!("the backfill unwound on the invalid block {bad_block}");
        self.reject(Origin::Peer(peer), head, RejectReason::Engine(reason));
    }

    /// Names the sync target again after a `VALID` update for another block (`sent`) while the
    /// target's chunk waits in the link: the engine forgets the head it is syncing to when it
    /// answers `VALID` and would then execute up to a chunk of blocks live, in memory, instead of
    /// backfilling. Held to the local head like every re-send; the answer is left to the next tick.
    pub(super) async fn name_the_chunk_again(&mut self, sent: B256) {
        let Some(head) = self
            .sync
            .sync_target
            .as_ref()
            .filter(|target| target.has_chunk && target.head != sent)
            .map(|target| target.head)
        else {
            return;
        };
        if self.link.is_active() || self.link.chunk_tip() != Some(head) {
            return;
        }
        let Some(head) = self.reconfirm_target(head).await else { return };
        debug!(target: "etc::driver", %head, %sent, "naming the chunk's tip again after a valid update for another block");
        self.last_forkchoice = Instant::now();
        if let Err(err) = self.engine.fork_choice_updated(forkchoice_state(head), None).await {
            error!(target: "etc::driver", %err, %head, "forkchoice update failed");
        }
    }
}

/// Resolves a sync request off the event loop ([`Driver::start_resolution`]): fetches the claimed
/// head's header by hash from the claimant ([`FETCH_TIMEOUT`]), checks it hashes to the requested
/// hash and, near the local head, its seal, then says what to do with it
/// ([`Driver::on_resolved`]). A far head ([`is_far`]) goes to the `chain` module (a chunk is
/// walked, weighed, sealed, anchored); any other is proven with [`chain::resolve_near`] unless its
/// parent's total difficulty is known (no walk). No claim is filtered before the walk.
///
/// A verified chunk is compared at its tip with `rivals` once ([`rivals`]): when one shows another
/// header there, its own claim is resolved the same way and the heavier chunk is returned. See
/// `docs/architecture/sync.md`.
pub(super) async fn resolve_sync<P, C>(
    mut resolver: Resolver<P, C>,
    verify_depth: u64,
    backfill_threshold: u64,
    request: SyncRequest,
    rivals: Vec<Rival>,
) -> Resolved
where
    P: SyncProvider,
    C: BlockClient<Block = Block> + 'static,
{
    let started = Instant::now();
    let first = resolve_claim(&resolver, verify_depth, backfill_threshold, request).await;
    let first_took = started.elapsed();
    let Some((tip, number, tip_td)) = rivals::chunk_tip(&first) else { return first };
    // A rival that claims no more for its head than the tip verifiably carries cannot show a
    // heavier chunk at the tip's number, unless it lied about its head: it is not asked.
    let rivals: Vec<_> = rivals.into_iter().filter(|rival| rival.request.td > tip_td).collect();
    // A backfill started: the chunk cannot be handed over anyway (`Driver::on_head_resolved`).
    if rivals.is_empty() || resolver.link.is_active() {
        return first;
    }
    let Some(rival) = rivals::dissenter(&resolver.probe, &rivals, tip, number).await else {
        return first;
    };
    if resolver.link.is_active() {
        return first;
    }
    // The reporter's claim is the first's again unless the dissenter's chunk wins.
    let claim = resolver.view.get().claim;
    resolver.deep_walk = rival.deep_walk;
    resolver.claimant = Some(rival.request.peer);
    // Bounded by how long the first took: the dissent cost the dissenter nothing, and its chain is
    // walked while the first chunk waits in memory.
    let second = resolve_claim(&resolver, verify_depth, backfill_threshold, rival.request.clone());
    let second = match timeout(rivals::budget(first_took), second).await {
        Ok(second) => second,
        Err(_) => {
            debug!(target: "etc::driver", peer = %rival.request.peer, claim = %rival.request.hash, "the resolution of a dissenting claim took longer than its budget; dropping it");
            Resolved {
                request: rival.request,
                outcome: ResolveOutcome::OverBudget,
                outweighed: None,
                dissent_failed: None,
            }
        }
    };
    let first_claim = first.request.hash;
    let chosen = rivals::heavier(first, second);
    if chosen.request.hash == first_claim {
        resolver.view.update(|view| view.claim = claim);
    }
    chosen
}

/// One claim's resolution, [`resolve_sync`] without the comparison.
async fn resolve_claim<P, C>(
    resolver: &Resolver<P, C>,
    verify_depth: u64,
    backfill_threshold: u64,
    request: SyncRequest,
) -> Resolved
where
    P: SyncProvider,
    C: BlockClient<Block = Block> + 'static,
{
    let Resolver { executor, client, consensus, provider, store, probe, .. } = resolver;
    let resolved = |outcome: ResolveOutcome| Resolved {
        request: request.clone(),
        outcome,
        outweighed: None,
        dissent_failed: None,
    };
    let (peer, hash) = (request.peer, request.hash);
    let header = match fetch_claimed(probe, client, peer, hash).await {
        Ok(header) => header,
        Err(outcome) => return resolved(outcome),
    };
    // The claim's number is what the reporter shows as where the best peer is.
    resolver.view.update(|view| view.claim = Some((hash, header.number)));
    // A head dated past the clock drift stands for its newest ancestor that is not: that prefix is
    // synced, and the claim is resolved again once the clock has caught up with it.
    let claim_time = header.timestamp;
    let header = match valid_prefix(probe, client, peer, header).await {
        Ok(header) => header,
        Err(outcome) => return resolved(outcome),
    };
    // The claim's work is held against the claimed head only.
    let claimed = (header.hash() == hash).then_some(request.td);
    if header.hash() != hash {
        match provider.header(header.hash()) {
            Ok(None) => {}
            Ok(Some(_)) => return resolved(dated_ahead(claim_time)),
            Err(err) => {
                error!(target: "etc::driver", %err, "failed to look up the valid prefix of a claim");
                return resolved(ResolveOutcome::Aborted);
            }
        }
    }
    // A head that is not the required block at its number is refused before anything else: no
    // seal, no walk.
    if let Some(required) = resolver.link.required().excludes(header.number, header.hash()) {
        let outcome =
            ResolveOutcome::Excluded {
                number: header.number,
                required,
                found: header.hash(),
                directed: true,
            };
        return resolved(outcome);
    }
    let local = match local_head_of(provider) {
        Ok(head) => head,
        Err(err) => return resolved(ResolveOutcome::LocalHead(err)),
    };
    // What the chain module found, as the resolution's outcome. A far head's is a chunk and its
    // tip; a near head's is only a proof.
    let outcome_of = |far: Far, header: &SealedHeader| -> Resolved {
        let walked = |descent, walk| ResolveOutcome::Target {
            hash: header.hash(),
            number: header.number,
            weighing: Weighing::Walked(descent, walk),
        };
        match far {
            Far::Ready { target: tip, chunk, td, attached_at } => {
                resolved(ResolveOutcome::Target {
                    hash: tip.hash(),
                    number: tip.number,
                    weighing: Weighing::Chunk { proof: Proof { td, attached_at }, chunk },
                })
            }
            Far::Proven { td, attached_at, walk } => {
                resolved(walked(Descent::Proven(Proof { td, attached_at }), Some(walk)))
            }
            Far::TdUnknown => resolved(walked(
                Descent::Deferred("the attachment block's total difficulty is not indexed"),
                None,
            )),
            Far::LocalTdUnknown => resolved(walked(
                Descent::Deferred("the local head's total difficulty is not indexed"),
                None,
            )),
            Far::Refused(reason) => resolved(walked(Descent::Refused(reason), None)),
            Far::ForkTooDeep => resolved(walked(Descent::ForkTooDeep, None)),
            Far::Misleading(why) => resolved(ResolveOutcome::Misleading(why)),
            Far::Overclaimed { claimed, verified } => {
                resolved(ResolveOutcome::Overclaimed { claimed, verified })
            }
            Far::DeepWalkFailed { why, misled } => {
                resolved(ResolveOutcome::DeepWalkFailed { why, misled })
            }
            Far::Excluded { number, required, found, directed } => {
                resolved(ResolveOutcome::Excluded { number, required, found, directed })
            }
            Far::Invalid { err, number, hash: bad } => {
                resolved(ResolveOutcome::ChunkInvalid { err, number, bad })
            }
            Far::Transient(err) => resolved(ResolveOutcome::HeadTransient(err)),
            Far::LocalHead(err) => resolved(ResolveOutcome::LocalHead(err)),
            Far::Aborted => resolved(ResolveOutcome::Aborted),
            Far::Busy => resolved(ResolveOutcome::Busy),
        }
    };
    // A head the engine will backfill to is synced a chunk at a time, anchored to the local chain:
    // the head is a hint, the chunk's tip is what is named ([`chain`]).
    if is_far(local.number, header.number, backfill_threshold) {
        let far = chain::resolve_far(resolver, peer, &local, &header, claimed, verify_depth).await;
        return outcome_of(far, &header);
    }
    // A head near the local head gets the header-rule check, which also catches a peer claiming an
    // invalid near head. It is the one seal checked at a number the peer chose before any linkage,
    // a deliberate exception to "a number chosen by a peer never selects an epoch"
    // (`docs/architecture/sync.md`, "Near deep forks"): the number is confined near the local
    // head, so the epoch is one tip following builds anyway, and a forged head costs one seal.
    let in_seal_window = header.number >= local.number.saturating_sub(MAX_UNCLE_DEPTH)
        && !is_far(local.number, header.number, backfill_threshold);
    if in_seal_window {
        match validate_header_blocking(executor, consensus, &header).await {
            Some(Ok(())) => {}
            Some(Err(err)) => return resolved(head_failure(consensus, err)),
            None => return resolved(ResolveOutcome::Aborted),
        }
    }
    // A head whose parent has a known total difficulty gets its real one computed instead of a
    // walk, but only once it obeys the parent rules (a peer could serve a header on an old
    // canonical block with an enormous difficulty). A parent the provider cannot see gets the
    // walk. The claim is not filtered first: `Driver::follow` holds it to the verified work.
    let parent_td_known = match store.header_td_or_compute(header.parent_hash) {
        Ok(known) => known.is_some(),
        Err(err) => {
            error!(target: "etc::driver", %err, "failed to look up the head's parent total difficulty");
            return resolved(ResolveOutcome::Aborted);
        }
    };
    let walk = if parent_td_known {
        match provider.sealed_header_by_hash(header.parent_hash) {
            Ok(Some(parent)) => {
                if let Err(err) = consensus.validate_header_against_parent(&header, &parent) {
                    return resolved(head_failure(consensus, err));
                }
                false
            }
            Ok(None) => true,
            Err(err) => return resolved(ResolveOutcome::LocalHead(err)),
        }
    } else {
        true
    };
    if !walk {
        return resolved(ResolveOutcome::Target {
            hash: header.hash(),
            number: header.number,
            weighing: Weighing::Parent(Box::new(header)),
        });
    }
    // The routine of the far path, for a head the engine downloads itself; a head is never named
    // before its seal was checked at a number the walk fixed.
    let far = chain::resolve_near(resolver, &local, &header, claimed, verify_depth).await;
    outcome_of(far, &header)
}

/// The header with `hash`, asked of `peer` only, so that what it answers is its own: an empty
/// answer or another header is held against it, and no other peer's answer can be. A probe that
/// cannot aim a request (tests) asks any peer.
async fn fetch_claimed<C>(
    probe: &Arc<dyn ChainProbe>,
    client: &C,
    peer: PeerId,
    hash: B256,
) -> Result<SealedHeader, ResolveOutcome>
where
    C: BlockClient<Block = Block> + 'static,
{
    let header = if let Some(directed) = probe.header_by_hash(peer, hash) {
        match timeout(FETCH_TIMEOUT, directed).await {
            Ok(Ok(header)) => Some(header),
            Ok(Err(ProbeFault::Malformed(why))) => return Err(ResolveOutcome::Misleading(why)),
            Ok(Err(fault)) => {
                debug!(target: "etc::driver", %peer, %hash, ?fault, "the best peer did not serve its head");
                None
            }
            Err(_) => None,
        }
    } else {
        match timeout(FETCH_TIMEOUT, client.get_header(hash.into())).await {
            Ok(Ok(response)) => response.into_data(),
            Ok(Err(err)) => {
                debug!(target: "etc::driver", %peer, %hash, %err, "failed to fetch the best peer's head");
                None
            }
            Err(_) => None,
        }
    };
    let header = SealedHeader::seal_slow(header.ok_or(ResolveOutcome::HeadUnavailable)?);
    if header.hash() != hash {
        return Err(ResolveOutcome::WrongHeader { got: header.hash() });
    }
    Ok(header)
}

/// The newest of `head` and its ancestors, asked of `peer` ([`fetch_claimed`]), dated within the
/// clock drift. Timestamps rise, so a head dated at most [`FUTURE_HEAD_MARGIN`] seconds past the
/// drift has at most that many ancestors past it; a head dated later is not walked. The whole walk
/// gets one [`FETCH_TIMEOUT`], so a claimant that answers slowly cannot hold it for 60 of them.
pub(super) async fn valid_prefix<C>(
    probe: &Arc<dyn ChainProbe>,
    client: &C,
    peer: PeerId,
    head: SealedHeader,
) -> Result<SealedHeader, ResolveOutcome>
where
    C: BlockClient<Block = Block> + 'static,
{
    let latest = unix_now().saturating_add(ALLOWED_FUTURE_BLOCK_TIME_SECONDS);
    let claim_time = head.timestamp;
    if claim_time > latest.saturating_add(FUTURE_HEAD_MARGIN) {
        return Err(dated_ahead(claim_time));
    }
    let walk = async {
        let (mut header, mut fetched) = (head, 0);
        while header.timestamp > latest {
            if fetched == FUTURE_HEAD_MARGIN {
                return Err(dated_ahead(claim_time));
            }
            header = fetch_claimed(probe, client, peer, header.parent_hash).await?;
            fetched += 1;
        }
        Ok(header)
    };
    timeout(FETCH_TIMEOUT, walk).await.unwrap_or(Err(ResolveOutcome::HeadUnavailable))
}

/// [`ResolveOutcome::HeadTransient`] for a claimed head dated `timestamp`, past the clock drift.
fn dated_ahead(timestamp: u64) -> ResolveOutcome {
    let present_timestamp = unix_now();
    let err = ConsensusError::TimestampIsInFuture { timestamp, present_timestamp };
    ResolveOutcome::HeadTransient(err)
}

/// How long a claim that failed by the clock with `err` rests: until it can pass, at most
/// [`UNAVAILABLE_COOLDOWN`].
fn clock_wait(err: &ConsensusError) -> Duration {
    let ConsensusError::TimestampIsInFuture { timestamp, present_timestamp } = err else {
        return UNAVAILABLE_COOLDOWN;
    };
    let ahead = timestamp.saturating_sub(present_timestamp + ALLOWED_FUTURE_BLOCK_TIME_SECONDS);
    Duration::from_secs(ahead.max(1)).min(UNAVAILABLE_COOLDOWN)
}

/// The outcome for a claimed head that fails the header rules with `err`: transient when time
/// fixes it (a timestamp in the future), invalid otherwise.
pub(super) fn head_failure(
    consensus: &EtcConsensus<EtcChainSpec>,
    err: ConsensusError,
) -> ResolveOutcome {
    if Consensus::<Block>::is_transient_error(consensus, &err) {
        ResolveOutcome::HeadTransient(err)
    } else {
        ResolveOutcome::HeadInvalid(err)
    }
}

/// Validates `header` against the header rules, seal included, on `executor`'s blocking pool:
/// verifying a seal takes about a millisecond, and seconds when it has to build an Etchash epoch
/// cache. `None` means the blocking task failed, which was logged.
pub(super) async fn validate_header_blocking(
    executor: &TaskExecutor,
    consensus: &Arc<EtcConsensus<EtcChainSpec>>,
    header: &SealedHeader,
) -> Option<Result<(), ConsensusError>> {
    let (consensus, header) = (consensus.clone(), header.clone());
    blocking(executor, move || consensus.validate_header(&header)).await
}

#[cfg(test)]
impl SyncProgress {
    /// The checkpoint of `stage`, zero for one that is not in [`StageId::ALL`].
    pub(super) fn stage(&self, stage: StageId) -> u64 {
        StageId::ALL
            .iter()
            .position(|id| *id == stage)
            .map_or(0, |index| self.stages[index])
    }
}

#[cfg(test)]
impl Resolved {
    /// The verified chunk of a far head, if the resolution produced one.
    pub(super) fn chunk(&self) -> Option<&Chunk> {
        match &self.outcome {
            ResolveOutcome::Target { weighing: Weighing::Chunk { chunk, .. }, .. } => Some(chunk),
            _ => None,
        }
    }
}

#[cfg(test)]
impl SyncState {
    /// Sets the engine's backfill run threshold the driver tells a far head from a near one with,
    /// and keeps the chunk large enough for it.
    pub(super) fn set_backfill_threshold(&mut self, threshold: u64) {
        self.backfill_threshold = threshold;
        self.set_chunk(self.chunk);
    }

    /// Test access to `sync_target`.
    pub(super) const fn sync_target(&self) -> &Option<SyncTarget> {
        &self.sync_target
    }

    /// Test access to `sync_target`.
    pub(super) const fn sync_target_mut(&mut self) -> &mut Option<SyncTarget> {
        &mut self.sync_target
    }

    /// Test access to `resolving`.
    pub(super) const fn resolving(&self) -> &Option<B256> {
        &self.resolving
    }

    /// Test access to `resolving`.
    pub(super) const fn resolving_mut(&mut self) -> &mut Option<B256> {
        &mut self.resolving
    }

    /// Test access to `resolutions`.
    pub(super) const fn resolutions(&self) -> &ResolutionSet {
        &self.resolutions
    }

    /// Test access to `unavailable`.
    pub(super) const fn unavailable(&self) -> &B256Map<Instant> {
        &self.unavailable
    }

    /// Test access to `unavailable`.
    pub(super) const fn unavailable_mut(&mut self) -> &mut B256Map<Instant> {
        &mut self.unavailable
    }

    /// Test access to `random_next`.
    pub(super) const fn random_next_mut(&mut self) -> &mut bool {
        &mut self.random_next
    }

    /// Test access to `between_chunks`.
    pub(super) const fn between_chunks(&self) -> bool {
        self.between_chunks
    }

    /// Test access to `avoid`.
    pub(super) const fn avoid(&self) -> &Option<PeerId> {
        &self.avoid
    }

    /// Test access to `avoid`.
    pub(super) const fn avoid_mut(&mut self) -> &mut Option<PeerId> {
        &mut self.avoid
    }

    /// Test access to `pick`.
    pub(super) const fn pick_mut(&mut self) -> &mut Box<dyn Fn(usize) -> usize + Send + Sync> {
        &mut self.pick
    }

    /// Test access to `chunk`.
    pub(super) const fn chunk(&self) -> &u64 {
        &self.chunk
    }

    /// Test access to `chunk`.
    pub(super) const fn chunk_mut(&mut self) -> &mut u64 {
        &mut self.chunk
    }

    /// Test access to `backfill_threshold`.
    pub(super) const fn backfill_threshold(&self) -> &u64 {
        &self.backfill_threshold
    }

    /// Test access to `backfill_threshold`.
    pub(super) const fn backfill_threshold_mut(&mut self) -> &mut u64 {
        &mut self.backfill_threshold
    }

    /// Test access to `verify_depth`.
    pub(super) const fn verify_depth(&self) -> &u64 {
        &self.verify_depth
    }

    /// Test access to `verify_depth`.
    pub(super) const fn verify_depth_mut(&mut self) -> &mut u64 {
        &mut self.verify_depth
    }

    /// Test access to `max_fork_depth`.
    pub(super) const fn max_fork_depth(&self) -> &u64 {
        &self.max_fork_depth
    }
}
