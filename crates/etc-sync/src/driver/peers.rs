//! Peer admission, peer cooldowns, required-block checks and fetch quotas of the driver; design in
//! `docs/architecture/sync.md`, "Peers".

use super::{live::FetchOutcome, spawn_work, Driver, SyncProvider};
use crate::{
    driver::chain::{self, ChainProbe},
    report::BestPeer,
};
use alloy_eips::BlockNumHash;
use alloy_primitives::{
    map::{B256Set, FbMap, FbSet},
    B256, U256,
};
use futures::{
    stream::{FuturesUnordered, Next},
    StreamExt,
};
use reth_ethereum_primitives::Block;
use reth_network::types::NewBlock;
use reth_network_api::{events::PeerEvent, PeerId};
use reth_network_p2p::BlockClient;
use std::{future::Future, pin::Pin, sync::Arc, time::Duration};
use tokio::time::{timeout_at, Instant};
use tracing::{debug, trace, warn};

/// Most announced blocks fetched from the network at a time. Announcements beyond it are
/// dropped; peers announce their head again with every block they hear of.
pub(super) const MAX_FETCHES: usize = 64;

/// Most announced blocks fetched from a single peer at a time, so one peer announcing hashes
/// nobody serves cannot starve the honest peers' fetches.
pub(super) const MAX_FETCHES_PER_PEER: usize = 16;

/// Most ancestor fetches ([`super::live::fetch_ancestors`]) at a time, one per peer: each
/// downloads up to [`super::live::MAX_ANCESTORS`] full blocks that passed no difficulty check, so
/// the limit is tighter than [`MAX_FETCHES`].
pub(super) const MAX_ANCESTOR_FETCHES: usize = 4;

/// Most peers whose required blocks ([`etc_consensus::RequiredBlocks`]) are being checked at a
/// time. A check is a task of its own that asks the peer for one header, the highest required
/// block it owes ([`Driver::needed_checks`], [`check_required_blocks`]).
pub(super) const MAX_PEER_CHECKS: usize = 32;

/// The longest a whole check of a peer's required block takes, so that slow peers cannot hold the
/// [`MAX_PEER_CHECKS`] slots; each request is also bound by the probe's `PROBE_TIMEOUT` (30 s). A
/// check that ran out of time is retried like one that got no answer.
pub(super) const CHECK_TIMEOUT: Duration = Duration::from_mins(2);

/// Tries at checking a peer's required blocks, one every [`CHECK_RETRY`], before the peer is tried
/// every [`CHECK_SLOW_RETRY`] only. A peer that does not answer for a required block (it is
/// behind it, or withholds it) is not a sync source until it does.
pub(super) const CHECK_QUICK_TRIES: u8 = 3;

/// The wait between two of the first [`CHECK_QUICK_TRIES`] checks of a peer that did not answer.
pub(super) const CHECK_RETRY: Duration = Duration::from_secs(30);

/// The wait between two checks of a peer that did not answer [`CHECK_QUICK_TRIES`] times: a peer
/// that is syncing itself gets there eventually, and a silent one costs a request per this.
pub(super) const CHECK_SLOW_RETRY: Duration = Duration::from_mins(10);

/// How long a peer whose claimed head failed to resolve for a reason that is its own doing is
/// skipped as a sync source and kept from replacing its claim by announcing a new head, so that it
/// cannot stay the best claim and keep honest peers from being tried.
pub(super) const PEER_COOLDOWN: Duration = Duration::from_mins(5);

/// Most peers the cooldown table remembers ([`PeerCooldowns`]). A cooldown survives the peer's
/// session, so the table is not bounded by the connected peers; when it is full the entry that
/// expires first is evicted.
pub(super) const PEER_COOLDOWN_CAPACITY: usize = 1024;

/// The peers whose claimed head failed to resolve, with when they may be tried again. Keyed by
/// peer, not session: a cooldown outlives the disconnection. Entries expire by time; the table
/// holds at most [`PEER_COOLDOWN_CAPACITY`] and evicts the entry that expires first.
#[derive(Debug, Default)]
pub(super) struct PeerCooldowns {
    pub(super) until: FbMap<64, Instant>,
}

impl PeerCooldowns {
    /// Puts `peer` on cooldown until `until`, dropping what has expired and, when the table is
    /// still full, the entry that expires first. Never shortens a cooldown that is running: a
    /// peer resting for an hour after a refused unwind stays so when a shorter one follows.
    pub(super) fn insert(&mut self, peer: PeerId, until: Instant, now: Instant) {
        self.until.retain(|_, until| *until > now);
        if self.until.len() >= PEER_COOLDOWN_CAPACITY &&
            !self.until.contains_key(&peer) &&
            let Some(oldest) =
                self.until.iter().min_by_key(|(_, until)| **until).map(|(id, _)| *id)
        {
            self.until.remove(&oldest);
        }
        let until = self.until.get(&peer).map_or(until, |running| (*running).max(until));
        self.until.insert(peer, until);
    }

    /// Whether `peer` is on cooldown at `now`. An entry that has expired but was not pruned yet
    /// does not count.
    pub(super) fn is_cooling(&self, peer: &PeerId, now: Instant) -> bool {
        self.until.get(peer).is_some_and(|until| *until > now)
    }

    /// Drops the entries that have expired.
    pub(super) fn prune(&mut self, now: Instant) {
        self.until.retain(|_, until| *until > now);
    }
}

/// What a connected peer showed of the required blocks ([`etc_consensus::RequiredBlocks`]).
#[derive(Debug, Default)]
pub(super) struct PeerChecks {
    /// The highest required number at which its header was the required one this session; it
    /// settles every required block at or below it ([`Driver::needed_checks`]).
    pub(super) shown: Option<u64>,
    /// Whether a check of it is in flight.
    pub(super) in_flight: bool,
    /// Which session this record is for: a number nobody else got
    /// ([`PeerState::check_generation`]). A check carries it, and its result is dropped when the
    /// peer has another session by then.
    pub(super) generation: u64,
    /// How many checks were started for it this session.
    pub(super) tries: u8,
    /// Not before this: when a check that got no answer may be tried again.
    pub(super) retry_at: Option<Instant>,
}

/// What a check of a peer's required blocks produced ([`check_required_blocks`]).
pub(super) struct Checked {
    /// The peer.
    pub(super) peer: PeerId,
    /// The [`PeerChecks::generation`] the check was started for. [`check_required_blocks`] leaves
    /// it zero; the task that runs the check sets it.
    pub(super) generation: u64,
    /// The required number at which it showed the required header, or why it did not.
    pub(super) outcome: Result<u64, CheckFault>,
}

/// Why a check of a peer's required block did not end with the block shown.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum CheckFault {
    /// Its header at a required number is not the required one.
    Mismatch { number: u64, required: B256, found: B256 },
    /// It answered with something no honest peer sends.
    Malformed(&'static str),
    /// It did not answer, or has no such header (it may be behind it): not a verdict.
    Unanswered,
}

/// Asks `peer`, and only `peer`, for its header at the required block `owed`, as a task of its
/// own. The answer is held to the number asked for and the hash required. An empty answer or none
/// is no verdict ([`CheckFault::Unanswered`]): the peer may be behind that block. Bounded by
/// [`CHECK_TIMEOUT`].
pub(super) async fn check_required_blocks(
    probe: Arc<dyn ChainProbe>,
    peer: PeerId,
    owed: BlockNumHash,
) -> Checked {
    let deadline = Instant::now() + CHECK_TIMEOUT;
    let answer = match timeout_at(deadline, probe.header_numbered(peer, owed.number)).await {
        Ok(answer) => answer,
        Err(_) => Err(chain::ProbeFault::NoAnswer),
    };
    let fault = match answer {
        Ok(header) => {
            let found = header.hash_slow();
            if found == owed.hash {
                return Checked { peer, generation: 0, outcome: Ok(owed.number) };
            }
            CheckFault::Mismatch { number: owed.number, required: owed.hash, found }
        }
        Err(chain::ProbeFault::Malformed(why)) => CheckFault::Malformed(why),
        Err(_) => CheckFault::Unanswered,
    };
    Checked { peer, generation: 0, outcome: Err(fault) }
}

/// Head a peer claims: the total difficulty and hash from its `Status`, updated by the
/// `NewBlock` messages it sends.
#[derive(Debug, Clone, Copy)]
pub(super) struct PeerHead {
    pub(super) td: U256,
    pub(super) hash: B256,
}

/// What a fetch started by [`Driver::fetch`] produced, handled by [`Driver::on_fetched`].
pub(crate) struct Fetched {
    /// The peer that announced the block.
    pub(super) peer: PeerId,
    /// The announced block's hash, which [`FetchState::fetching`] holds while the fetch runs.
    pub(super) hash: B256,
    /// The `NewBlock` message the block came in, if any, reused for the relay.
    pub(super) announced: Option<Arc<NewBlock<Block>>>,
    /// What the fetch was for.
    pub(super) kind: FetchKind,
    /// The blocks, or why there are none.
    pub(super) outcome: FetchOutcome,
}

/// What a fetch started by [`Driver::fetch`] downloads, which decides the limits that apply to it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum FetchKind {
    /// The block of an announced hash ([`super::live::fetch_block`]): [`MAX_FETCHES`] and
    /// [`MAX_FETCHES_PER_PEER`].
    Block,
    /// An announced block's unknown ancestors ([`super::live::fetch_ancestors`]): the same limits,
    /// and one per peer and [`MAX_ANCESTOR_FETCHES`] in all.
    Ancestors,
}

/// The checks of peers' required blocks in flight, see [`PeerState::checks`].
pub(super) type CheckSet = FuturesUnordered<Pin<Box<dyn Future<Output = Checked> + Send + Sync>>>;

/// The fetches of announced blocks in flight, see [`FetchState::fetches`].
pub(super) type FetchSet = FuturesUnordered<Pin<Box<dyn Future<Output = Fetched> + Send + Sync>>>;

/// What the driver knows of its peers: the heads they claim, the required blocks they showed and
/// the cooldowns of those whose claim failed. Its fields are private to this module; the other
/// concerns of the driver reach them through the methods below.
pub(super) struct PeerState {
    peers: FbMap<64, PeerHead>,
    /// The number of the head a peer announced in a `NewBlock`: what its required block is chosen
    /// by ([`Driver::needed_checks`]). A `Status` carries none, so a peer that never announced a
    /// block owes the highest required block. Dropped with the session.
    peer_numbers: FbMap<64, u64>,
    /// What each connected peer showed of the required blocks
    /// ([`etc_consensus::RequiredBlocks`]), by peer. Empty without required blocks. One entry for
    /// each session at most, dropped with it.
    peer_checks: FbMap<64, PeerChecks>,

    /// The last [`PeerChecks::generation`] handed out: bumped whenever a peer's session state is
    /// created, so that a check that outlives its session can be told from one of the current.
    check_generation: u64,
    /// The checks of peers' required blocks in flight ([`check_required_blocks`]), at most
    /// [`MAX_PEER_CHECKS`], each a task of its own ([`spawn_work`]); [`Driver::on_checked`]
    /// acts on them. `Sync` for the same reason as [`FetchState::fetches`].
    checks: CheckSet,
    /// Peers whose claimed head failed to resolve for a reason attributable to the claim, with
    /// when they may be tried again, see [`PEER_COOLDOWN`]. Keyed by peer id: it survives
    /// the session. Pruned when an entry is added and on every tick; bounded.
    peer_cooldown: PeerCooldowns,
    /// Peers not walked below the verify depth any more: one showed a deep common ancestor and the
    /// walk of its chain produced nothing ([`super::catch_up::DEEP_WALK_COOLDOWN`]). Dropped with
    /// the session; its cooldown is the peer's and stays.
    deep_walk_denied: FbSet<64>,
    /// Connected peers the operator trusts (`--trusted-peers` or added at run time). They are
    /// preferred as sync sources ([`Driver::catch_up_target`]), nothing more: a trusted peer is
    /// held to every rule of any other. Dropped with the session.
    trusted: FbSet<64>,
}

impl PeerState {
    pub(super) fn new() -> Self {
        Self {
            peers: FbMap::default(),
            peer_numbers: FbMap::default(),
            peer_checks: FbMap::default(),
            check_generation: 0,
            checks: FuturesUnordered::new(),
            peer_cooldown: PeerCooldowns::default(),
            deep_walk_denied: FbSet::default(),
            trusted: FbSet::default(),
        }
    }

    /// Whether `peer` is connected and trusted by the operator (a preference in the choice of a
    /// sync source, see [`Driver::catch_up_target`]).
    pub(super) fn is_trusted(&self, peer: &PeerId) -> bool {
        self.trusted.contains(peer)
    }

    /// The connected peers and the heads they claim.
    pub(super) const fn peers(&self) -> &FbMap<64, PeerHead> {
        &self.peers
    }

    /// Forgets the head `peer` claimed; its number, its checks and its cooldown stay.
    pub(super) fn remove_peer(&mut self, peer: &PeerId) {
        self.peers.remove(peer);
    }

    /// Replaces the claim of a connected peer with `td` and `hash` (the head `number`) when `td` is
    /// higher, unless the peer is on cooldown.
    pub(super) fn raise_claim(&mut self, peer: PeerId, td: U256, hash: B256, number: u64) {
        // A peer on cooldown cannot replace its claim: it would re-enter the candidates
        // with a new head at once (see `PEER_COOLDOWN`).
        let cooling = self.is_peer_cooling(&peer);
        if !cooling &&
            let Some(head) = self.peers.get_mut(&peer) &&
            td > head.td
        {
            *head = PeerHead { td, hash };
            self.peer_numbers.insert(peer, number);
        }
    }

    /// The next finished check of a peer's required block; cancel-safe.
    pub(super) fn next_checked(&mut self) -> Next<'_, CheckSet> {
        self.checks.next()
    }

    /// Drops the cooldowns that have elapsed.
    pub(super) fn prune_cooldowns(&mut self, now: Instant) {
        self.peer_cooldown.prune(now);
    }

    /// Puts `peer` on cooldown for [`PEER_COOLDOWN`] after the resolution of its claimed head
    /// failed for a reason that is the claim's, dropping entries whose cooldown has elapsed.
    /// [`Driver::catch_up_target`] skips the peer and its announcements do not replace its claim.
    pub(super) fn cooldown_peer(&mut self, peer: PeerId) {
        self.cooldown_peer_for(peer, PEER_COOLDOWN);
    }

    /// Like [`Self::cooldown_peer`], for `length`.
    pub(super) fn cooldown_peer_for(&mut self, peer: PeerId, length: Duration) {
        let now = Instant::now();
        self.peer_cooldown.insert(peer, now + length, now);
    }

    /// Bars `peer` from walks below the verify depth until its session ends.
    pub(super) fn deny_deep_walk(&mut self, peer: PeerId) {
        self.deep_walk_denied.insert(peer);
    }

    /// Whether `peer` is barred from walks below the verify depth (see [`Self::deny_deep_walk`]).
    pub(super) fn deep_walk_denied(&self, peer: &PeerId) -> bool {
        self.deep_walk_denied.contains(peer)
    }

    /// Whether `peer` is on cooldown (see [`Self::cooldown_peer`]). An elapsed entry that was not
    /// pruned yet does not count.
    pub(super) fn is_peer_cooling(&self, peer: &PeerId) -> bool {
        self.peer_cooldown.is_cooling(peer, Instant::now())
    }
}

/// The quotas of the fetches of announced blocks: what is in flight, in all and for each peer.
/// Its fields are private to this module.
pub(super) struct FetchState {
    /// The announced blocks being fetched, see [`Self::fetches`].
    fetching: B256Set,
    /// The peers that have a fetch of ancestors ([`super::live::fetch_ancestors`]) in flight, at
    /// most one each
    /// and [`MAX_ANCESTOR_FETCHES`] in all. Cleared by [`Driver::on_fetched`].
    ancestor_fetches: FbSet<64>,
    /// How many announced blocks each peer has being fetched, capped at
    /// [`MAX_FETCHES_PER_PEER`] so one peer cannot starve the honest peers' fetches.
    peer_fetches: FbMap<64, u8>,
    /// Fetches of announced blocks and their unknown ancestors, imported by [`Driver::on_fetched`]
    /// as they complete; at most [`MAX_FETCHES`]. Each runs as a task of its own ([`spawn_work`])
    /// and completes as unavailable if the task dies. `Sync` because the engine calls hold `&self`
    /// across awaits.
    fetches: FetchSet,
}

impl FetchState {
    pub(super) fn new() -> Self {
        Self {
            fetching: B256Set::default(),
            ancestor_fetches: FbSet::default(),
            peer_fetches: FbMap::default(),
            fetches: FuturesUnordered::new(),
        }
    }

    /// The next finished fetch; cancel-safe.
    pub(super) fn next_fetched(&mut self) -> Next<'_, FetchSet> {
        self.fetches.next()
    }

    /// Whether the block with `hash` is being fetched.
    pub(super) fn is_fetching(&self, hash: &B256) -> bool {
        self.fetching.contains(hash)
    }

    /// Releases what [`Driver::fetch`] reserved for a fetch that ended: its hash, the ancestor slot
    /// and the peer's count.
    pub(super) fn release_fetch(&mut self, peer: PeerId, hash: B256, kind: FetchKind) {
        self.fetching.remove(&hash);
        if kind == FetchKind::Ancestors {
            self.ancestor_fetches.remove(&peer);
        }
        if let Some(count) = self.peer_fetches.get_mut(&peer) {
            *count -= 1;
            if *count == 0 {
                self.peer_fetches.remove(&peer);
            }
        }
    }
}

impl<P, C> Driver<P, C>
where
    P: SyncProvider,
    C: BlockClient<Block = Block> + 'static,
{
    /// Records the head a peer announced in its `Status` and forgets closed sessions. A peer
    /// without a total difficulty (`eth/69` and later) is never a sync source.
    pub(crate) async fn on_peer_event(&mut self, event: PeerEvent) {
        match event {
            PeerEvent::SessionEstablished(info) => {
                let Some(td) = info.status.total_difficulty else {
                    debug!(target: "etc::driver", peer = %info.peer_id, version = %info.version, "peer status carries no total difficulty");
                    return;
                };
                trace!(target: "etc::driver", peer = %info.peer_id, %td, head = %info.status.blockhash, "peer connected");
                self.peer_state
                    .peers
                    .insert(info.peer_id, PeerHead { td, hash: info.status.blockhash });
                // The kind is the network's at the start of the session: a trusted peer is one the
                // operator named (`--trusted-peers`); nothing a peer sends makes it one.
                if info.peer_kind.is_trusted() {
                    self.peer_state.trusted.insert(info.peer_id);
                } else {
                    self.peer_state.trusted.remove(&info.peer_id);
                }
                // A new session shows its required blocks again, and a `Status` has no number.
                self.peer_state.peer_numbers.remove(&info.peer_id);
                self.peer_state.peer_checks.remove(&info.peer_id);
                if !self.required().is_empty() {
                    self.peer_state.check_generation += 1;
                    self.peer_state.peer_checks.insert(
                        info.peer_id,
                        PeerChecks {
                            generation: self.peer_state.check_generation,
                            ..Default::default()
                        },
                    );
                }
                self.catch_up().await;
            }
            PeerEvent::SessionClosed { peer_id, .. } => {
                // Its cooldown stays: it is the peer's, not the session's.
                self.peer_state.peers.remove(&peer_id);
                self.peer_state.peer_numbers.remove(&peer_id);
                self.peer_state.peer_checks.remove(&peer_id);
                self.peer_state.deep_walk_denied.remove(&peer_id);
                self.peer_state.trusted.remove(&peer_id);
                // A disconnected sync source must not keep its (SYNCING) target excluding
                // honest peers.
                if self.sync.target_of(&peer_id).is_some() {
                    debug!(target: "etc::driver", %peer_id, "sync source disconnected; clearing the sync target");
                    self.clear_target();
                }
            }
            PeerEvent::PeerAdded(_) | PeerEvent::PeerRemoved(_) => {}
        }
    }

    /// Runs `fetch`, a network fetch of `kind` for the block with `hash` that `peer` announced, as
    /// a task of its own, unless the limits are reached ([`MAX_FETCHES`], [`MAX_FETCHES_PER_PEER`];
    /// for ancestors one per peer and [`MAX_ANCESTOR_FETCHES`]). [`Self::on_fetched`] imports the
    /// result; `announced` is the `NewBlock` it came in, if any.
    pub(super) fn fetch(
        &mut self,
        peer: PeerId,
        hash: B256,
        announced: Option<Arc<NewBlock<Block>>>,
        kind: FetchKind,
        fetch: impl Future<Output = FetchOutcome> + Send + 'static,
    ) {
        if kind == FetchKind::Ancestors {
            if self.fetch_state.ancestor_fetches.len() >= MAX_ANCESTOR_FETCHES {
                debug!(target: "etc::driver", %peer, %hash, "too many ancestor fetches are in flight; dropping the announcement");
                return;
            }
            if self.fetch_state.ancestor_fetches.contains(&peer) {
                debug!(target: "etc::driver", %peer, %hash, "peer has an ancestor fetch in flight already; dropping the announcement");
                return;
            }
        }
        if self.fetch_state.fetching.len() >= MAX_FETCHES {
            debug!(target: "etc::driver", %peer, %hash, "too many blocks are being fetched; dropping the announcement");
            return;
        }
        let count = self.fetch_state.peer_fetches.entry(peer).or_default();
        if *count as usize >= MAX_FETCHES_PER_PEER {
            debug!(target: "etc::driver", %peer, %hash, "peer has too many fetches in flight; dropping the announcement");
            return;
        }
        *count += 1;
        trace!(target: "etc::driver", %peer, %hash, "fetching an announced block");
        self.fetch_state.fetching.insert(hash);
        if kind == FetchKind::Ancestors {
            self.fetch_state.ancestor_fetches.insert(peer);
        }
        let work = spawn_work(&self.executor, fetch);
        self.fetch_state.fetches.push(Box::pin(async move {
            // A fetch task that panicked or was stopped served nothing: the bookkeeping in
            // `on_fetched` is released all the same.
            let outcome = work.await.unwrap_or_else(|| {
                debug!(target: "etc::driver", %peer, %hash, "fetch task ended without a result");
                FetchOutcome::Unavailable
            });
            Fetched { peer, hash, announced, kind, outcome }
        }));
    }

    /// The one required block `peer` still has to show, `None` when it owes none: the HIGHEST
    /// required block at or below the number of the head it announced (the highest of all while
    /// that number is unknown), because a chain is fixed by linkage below any of its blocks
    /// (`docs/architecture/sync.md`, "Required blocks"). Recomputed on every call, so a peer that
    /// passed for a lower block owes a higher one once its head reaches it.
    pub(super) fn needed_checks(&self, peer: &PeerId) -> Option<BlockNumHash> {
        let required = self.required();
        let owed = match self.peer_state.peer_numbers.get(peer) {
            Some(&number) => required.up_to(number).last(),
            None => required.as_slice().last(),
        }
        .copied()?;
        let shown = self.peer_state.peer_checks.get(peer).and_then(|checks| checks.shown);
        shown.is_none_or(|shown| shown < owed.number).then_some(owed)
    }

    /// Publishes what the reporter shows ([`crate::report`]): the peers, the best claim among those
    /// that can be a sync source and the sync target. In-memory reads, one pass over the peers
    /// (at most the session limit); called at the end of every tick.
    pub(super) fn publish_view(&self) {
        let state = &self.peer_state;
        let mut usable = 0usize;
        let mut best: Option<(PeerId, PeerHead)> = None;
        for (id, head) in &state.peers {
            if state.is_peer_cooling(id) || self.needed_checks(id).is_some() {
                continue;
            }
            usable += 1;
            if best.is_none_or(|(_, held)| head.td > held.td) {
                best = Some((*id, *head));
            }
        }
        let best = best.map(|(id, head)| BestPeer {
            hash: head.hash,
            td: head.td,
            number: state.peer_numbers.get(&id).copied(),
        });
        let (known, target) = (state.peers.len(), self.sync.target_view());
        self.view.update(|view| {
            view.peers_known = known;
            view.peers_usable = usable;
            view.best = best;
            view.target = target;
        });
    }

    /// Starts the checks that are due: one task per connected peer that is not on cooldown and
    /// owes a required block ([`Self::needed_checks`]), unless a check of it is in flight or
    /// waits for its retry, at most [`MAX_PEER_CHECKS`] in flight. Never waits;
    /// [`Self::on_checked`] acts on the result.
    pub(super) fn start_checks(&mut self) {
        if self.required().is_empty() {
            return;
        }
        let now = Instant::now();
        let peers: Vec<PeerId> = self.peer_state.peers.keys().copied().collect();
        for peer in peers {
            if self.peer_state.checks.len() >= MAX_PEER_CHECKS {
                break;
            }
            if self.peer_state.is_peer_cooling(&peer) {
                continue;
            }
            let Some(owed) = self.needed_checks(&peer) else { continue };
            let Some(state) = self.peer_state.peer_checks.get_mut(&peer) else { continue };
            if state.in_flight || state.retry_at.is_some_and(|at| at > now) {
                continue;
            }
            state.in_flight = true;
            state.tries = state.tries.saturating_add(1);
            let generation = state.generation;
            trace!(target: "etc::driver", %peer, number = owed.number, "checking the peer's required block");
            let work =
                spawn_work(&self.executor, check_required_blocks(self.probe.clone(), peer, owed));
            self.peer_state.checks.push(Box::pin(async move {
                // A task that panicked or was stopped showed nothing: the peer is tried again.
                let unanswered = Checked { peer, generation, outcome: Err(CheckFault::Unanswered) };
                let checked = work.await.unwrap_or(unanswered);
                Checked { generation, ..checked }
            }));
        }
    }

    /// Acts on a check of `peer`'s required block: what it showed is kept; another hash, or an
    /// answer no honest peer gives, makes the peer no source (reported, cooled down, disconnected,
    /// its target given up); no answer leaves it unchecked, asked again after [`CHECK_RETRY`] (the
    /// first [`CHECK_QUICK_TRIES`] times) or [`CHECK_SLOW_RETRY`]. A result for a closed or earlier
    /// session is dropped.
    pub(super) async fn on_checked(&mut self, checked: Checked) {
        let Checked { peer, generation, outcome } = checked;
        let Some(state) = self.peer_state.peer_checks.get_mut(&peer) else { return };
        if state.generation != generation {
            // A check of an earlier session of this peer: it says nothing about this one.
            trace!(target: "etc::driver", %peer, "dropping the result of a check of an earlier session");
            return;
        }
        state.in_flight = false;
        if let Ok(number) = outcome {
            state.shown = state.shown.max(Some(number));
            // The next block it owes (a higher one, once its head is above it) starts the
            // schedule of no-answer retries afresh.
            state.tries = 0;
            state.retry_at = None;
        }
        match outcome {
            Ok(_) => {
                debug!(target: "etc::driver", %peer, "the peer showed its required block");
                self.catch_up().await;
            }
            Err(CheckFault::Unanswered) => {
                let wait =
                    if state.tries <= CHECK_QUICK_TRIES { CHECK_RETRY } else { CHECK_SLOW_RETRY };
                state.retry_at = Some(Instant::now() + wait);
                debug!(target: "etc::driver", %peer, tries = state.tries, "the peer did not show a required block; it is not a sync source yet");
            }
            Err(fault) => {
                warn!(target: "etc::driver", %peer, ?fault, "the peer is not on the chain the required blocks describe; disconnecting it");
                self.probe.report_bad(peer);
                self.probe.disconnect(peer);
                self.peer_state.peers.remove(&peer);
                self.peer_state.cooldown_peer(peer);
                if let Some((head, claim)) = self.sync.target_of(&peer) {
                    self.sync.cool_down(claim, head);
                    self.clear_target();
                }
            }
        }
    }
}

#[cfg(test)]
impl PeerCooldowns {
    pub(super) fn contains_key(&self, peer: &PeerId) -> bool {
        self.until.contains_key(peer)
    }

    pub(super) fn is_empty(&self) -> bool {
        self.until.is_empty()
    }

    pub(super) fn len(&self) -> usize {
        self.until.len()
    }
}

#[cfg(test)]
impl Checked {
    pub(super) fn shown(&self) -> Option<u64> {
        self.outcome.as_ref().ok().copied()
    }

    pub(super) fn fault(&self) -> Option<CheckFault> {
        self.outcome.as_ref().err().cloned()
    }
}

#[cfg(test)]
impl PeerState {
    /// Test access to the trusted peers.
    pub(super) const fn trusted_mut(&mut self) -> &mut FbSet<64> {
        &mut self.trusted
    }

    /// Test access to `peers`.
    pub(super) const fn peers_mut(&mut self) -> &mut FbMap<64, PeerHead> {
        &mut self.peers
    }

    /// Test access to `peer_numbers`.
    pub(super) const fn peer_numbers_mut(&mut self) -> &mut FbMap<64, u64> {
        &mut self.peer_numbers
    }

    /// Test access to `peer_checks`.
    pub(super) const fn peer_checks(&self) -> &FbMap<64, PeerChecks> {
        &self.peer_checks
    }

    /// Test access to `peer_checks`.
    pub(super) const fn peer_checks_mut(&mut self) -> &mut FbMap<64, PeerChecks> {
        &mut self.peer_checks
    }

    /// Test access to `check_generation`.
    pub(super) const fn check_generation(&self) -> &u64 {
        &self.check_generation
    }

    /// Test access to `check_generation`.
    pub(super) const fn check_generation_mut(&mut self) -> &mut u64 {
        &mut self.check_generation
    }

    /// Test access to `checks`.
    pub(super) const fn checks(&self) -> &CheckSet {
        &self.checks
    }

    /// Test access to `peer_cooldown`.
    pub(super) const fn peer_cooldown(&self) -> &PeerCooldowns {
        &self.peer_cooldown
    }
}

#[cfg(test)]
impl FetchState {
    /// Test access to `fetching`.
    pub(super) const fn fetching(&self) -> &B256Set {
        &self.fetching
    }

    /// Test access to `ancestor_fetches`.
    pub(super) const fn ancestor_fetches(&self) -> &FbSet<64> {
        &self.ancestor_fetches
    }

    /// Test access to `fetches`.
    pub(super) const fn fetches(&self) -> &FetchSet {
        &self.fetches
    }
}
