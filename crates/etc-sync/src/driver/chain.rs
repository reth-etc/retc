//! The far path of a sync resolution: anchored chunk sync.
//!
//! A head is far when the engine would start a backfill for it ([`is_far`](crate::link::is_far)).
//! [`resolve_far`] takes one chunk of such a claim: it picks an intermediate target, searches the
//! common ancestor ([`find_ancestor`]), walks down to the local chain in memory
//! ([`collect`]), weighs ([`weigh`]), verifies the seals ([`seal_chunk`]) and anchors
//! ([`anchor_chunk`]) the [`Chunk`] the backfill writes. [`resolve_near`] runs the walk, weigh
//! and seal steps for a near deep fork. The rule behind every step: no seal is checked at a
//! number a peer chose.
//!
//! Design: `docs/architecture/sync.md` ("One chunk", "Near deep forks", "Limits and accepted
//! risks") and `docs/architecture/cheap-chain.md`.

use super::{
    blocking,
    catch_up::{Resolver, WALK_BATCH, WALK_MIN_RATE, WALK_RATE_WINDOW, WALK_STALL},
    condemned::Walk,
    is_better_head, local_head_of, ChainProvider, SyncProvider,
};
use crate::{
    link::{unix_now, work_of, Chunk, ChunkBase},
    report::{WalkStage, WalkView},
};
use alloy_consensus::Header;
use alloy_eips::{
    eip1898::BlockWithParent, merge::ALLOWED_FUTURE_BLOCK_TIME_SECONDS, BlockHashOrNumber,
    BlockNumHash,
};
use alloy_primitives::{BlockNumber, B256, U256};
use etc_chainspec::EtcChainSpec;
use etc_consensus::{validate_header_without_seal, EtcConsensus, RequiredBlocks};
use etc_engine::td::TdStore;
use etc_network::request_headers;
use futures::{future::BoxFuture, StreamExt};
use reth_consensus::{Consensus, ConsensusError, HeaderValidator};
use reth_downloaders::headers::reverse_headers::ReverseHeadersDownloaderBuilder;
use reth_ethereum_primitives::Block;
use reth_network::{
    types::{GetBlockHeaders, HeadersDirection},
    NetworkHandle,
};
use reth_network_api::PeerId;
use reth_network_p2p::{
    download::DownloadClient,
    error::{PeerRequestResult, RequestError},
    headers::{
        client::{HeadersClient, HeadersRequest},
        downloader::{HeaderDownloader, SyncTarget as HeadersTarget},
        error::HeadersDownloaderError,
    },
    priority::Priority,
};
use reth_primitives_traits::SealedHeader;
use reth_provider::{BlockHashReader, HeaderProvider, ProviderError, ProviderResult};
use reth_stages_types::StageId;
use reth_tasks::TaskExecutor;
use std::{
    cmp::Reverse,
    fmt,
    future::Future,
    pin::Pin,
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex, PoisonError,
    },
    time::Duration,
};
use tokio::time::{timeout, timeout_at, Instant};
use tracing::{debug, error, warn};

/// Headers the seal verification takes at a time; slices go bottom up, so the Etchash caches are
/// built one epoch at a time.
pub(super) const SEAL_SLICE: u64 = 4_096;

/// Most local headers the chunk takes to cover blocks only the engine holds in memory; more is
/// stale.
const COVER_CAP: u64 = 100_000;

/// Seconds past the consensus clock drift ([`ALLOWED_FUTURE_BLOCK_TIME_SECONDS`]) a claimed head's
/// timestamp may be before the claim is cooled down unseen: an honest miner's clock can be that far
/// ahead.
pub(super) const FUTURE_HEAD_MARGIN: u64 = 60;

/// Concurrent header requests of the walk's downloader (Reth's default is 5); memory is bounded by
/// [`DOWNLOAD_BUFFERED`].
pub(super) const DOWNLOAD_REQUESTS: usize = 32;

/// Responses the walk's downloader buffers while they arrive out of order (Reth's default is 100):
/// with [`DOWNLOAD_REQUESTS`] and [`WALK_BATCH`], at most about 64,000 unvalidated headers.
pub(super) const DOWNLOAD_BUFFERED: usize = 32;

/// The longest the probe waits for the claimant's answer.
pub(super) const PROBE_TIMEOUT: Duration = Duration::from_secs(30);

/// The longest the whole common-ancestor search ([`find_ancestor`]) takes, all probes together,
/// so a slow-drip claimant cannot hold the only resolution slot. An honest probe answers in well
/// under a second and the search is at most 22 of them.
pub(super) const SEARCH_TIMEOUT: Duration = Duration::from_mins(2);

/// Why the walk ended with no header served within [`WALK_STALL`] ([`Far::Refused`]).
pub(super) const HEADERS_UNAVAILABLE: &str = "headers unavailable";

/// Why the walk ended with its rate under [`WALK_MIN_RATE`] ([`Far::Refused`]).
pub(super) const HEADERS_TOO_SLOW: &str = "headers too slow";

/// Why the walk ended on a header, hash-linked to the one above it, that breaks the parent rules
/// with it ([`Far::Refused`]).
pub(super) const BREAKS_PARENT_RULES: &str = "a header breaks the parent rules";

/// Why the walk ended on a lowest header that names the floor as its parent and breaks the parent
/// rules with it ([`Far::Refused`]).
pub(super) const LOWEST_BREAKS_PARENT_RULES: &str = "the lowest header breaks the parent rules";

/// Why the walk ended with more headers than it may hold ([`Far::Refused`]).
pub(super) const TOO_MANY_HEADERS: &str = "too many headers";

/// Why the walk ended on a header numbered 0 that is not the local genesis block
/// ([`Far::Refused`]).
pub(super) const REACHED_GENESIS: &str = "the walk reached the genesis block";

/// Whether a walk that ended [`Far::Refused`] for `why` failed on headers hash-linked to the
/// chunk's target, which the claimant served itself ([`ChainProbe::header_at`]): the claimant's
/// chain is at fault. "headers unavailable", "headers too slow" and "a header does not link to
/// the one above it" are not: the walk's downloader asks any peer, and another can starve or
/// slow it.
pub(super) fn is_provable(why: &str) -> bool {
    matches!(
        why,
        BREAKS_PARENT_RULES | LOWEST_BREAKS_PARENT_RULES | TOO_MANY_HEADERS | REACHED_GENESIS
    )
}

/// What the far path produced.
#[derive(Debug)]
pub(super) enum Far {
    /// The chunk is linked, heavier than the local head (and the claim, when its tip is the
    /// claimed head), sealed and anchored. `td` is the verified total difficulty of its tip.
    Ready {
        /// The chunk's tip, the block the forkchoice update names.
        target: Box<SealedHeader>,
        /// The verified headers, for the backfill.
        chunk: Chunk,
        /// The verified total difficulty of `target`.
        td: U256,
        /// The block the chunk attaches to (the block below its first header that is not local
        /// only in memory).
        attached_at: BlockNumber,
    },
    /// The chain of a near head attaches to the local chain, is heavier than the local head and
    /// its seals hold ([`resolve_near`]). Only the walk is kept: the engine downloads those
    /// blocks itself.
    Proven {
        /// The verified total difficulty of the head.
        td: U256,
        /// The block of the local chain the head's chain attaches to.
        attached_at: BlockNumber,
        /// The walked blocks above the attachment; none for a head of the local chain.
        walk: Arc<Walk>,
    },
    /// The chunk attaches, but the attachment block's total difficulty is not indexed yet.
    /// Nothing is kept.
    TdUnknown,
    /// The local head's total difficulty is not indexed yet: nothing can be compared.
    LocalTdUnknown,
    /// The claim is refused for the reason given: what the peer served is not heavier than the
    /// local head, exceeds its claim, is not served, or is too deep, too slow or too long.
    Refused(&'static str),
    /// The chain forks deeper below the local head than the maximum fork depth
    /// ([`find_ancestor`]); only the operator can change that.
    ForkTooDeep,
    /// The claimant answered the probe with something no honest peer sends.
    Misleading(&'static str),
    /// The headers, hash-linked from the claimed head down to the local chain, carry less work
    /// than the claimant said its head has ([`weigh`]). Provably the claimant's own lie: the
    /// head, the links and the attachment's total difficulty are all fixed by hashes and the
    /// local chain.
    Overclaimed {
        /// The total difficulty the claimant gave.
        claimed: U256,
        /// What the chain carries: the attachment's total difficulty plus the walked headers'.
        verified: U256,
    },
    /// The claimant showed a common ancestor below the verify depth ([`find_ancestor`]) and the
    /// walk down to it failed on headers hash-linked to the chunk's target ([`is_provable`]), or
    /// did not pass through the block it showed (`misled`, reported): its own chain is at fault.
    /// A walk that only ran out of headers or of rate is not this: the walk is undirected.
    DeepWalkFailed {
        /// Why the walk ended.
        why: &'static str,
        /// The chain does not pass through the ancestor the claimant showed.
        misled: bool,
    },
    /// The chain holds another hash than a required block gives at its number
    /// ([`etc_consensus::RequiredBlocks`]): refused before any seal, handled like a misleading
    /// claimant, nothing cached as invalid.
    Excluded {
        /// The required number.
        number: BlockNumber,
        /// The hash required there.
        required: B256,
        /// The hash the chain has there.
        found: B256,
        /// Whether the claimant itself showed the block (a request aimed at it, or the head it
        /// claimed): the peer is disconnected then. A header the walk downloaded is not that.
        directed: bool,
    },
    /// A header of the chunk fails the header rules, the seal usually: `hash` at `number` is the
    /// lowest that does.
    Invalid {
        /// What the rules said.
        err: ConsensusError,
        /// The number of the failing header.
        number: BlockNumber,
        /// Its hash.
        hash: B256,
    },
    /// A header fails a rule that time fixes (a timestamp in the future, on the claimed head or
    /// any header of the chunk). Nothing is kept: the claim is looked at again after its cooldown.
    Transient(ConsensusError),
    /// The local head could not be read.
    LocalHead(ProviderError),
    /// A task failed or the local chain changed under the resolution: nothing was decided.
    Aborted,
    /// A backfill started while the resolution ran: nothing was decided, and nobody is to blame.
    Busy,
}

// ---- the probe -----------------------------------------------------------------------

/// Why the probe has no header at the requested number.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ProbeFault {
    /// The peer says it does not have the header (or cannot serve its chain at that distance).
    Unavailable,
    /// The peer did not answer: a timeout, or the session dropped (a decode failure included).
    NoAnswer,
    /// The answer is one no honest peer gives: the only fault that costs the peer reputation.
    Malformed(&'static str),
    /// The number asked for is not below the head, or too far below it for a skip.
    OutOfRange,
}

/// How the driver asks the claimant for the header of its chain at a number below the head it
/// claims. The answer is a hint (a skip is answered by canonical number): only the walk's linkage
/// proves anything, and the number is checked.
pub(crate) trait ChainProbe: Send + Sync + fmt::Debug + 'static {
    /// The header numbered `number` of `peer`'s chain whose head is `head`.
    fn header_at(
        &self,
        peer: PeerId,
        head: &SealedHeader,
        number: u64,
    ) -> BoxFuture<'static, Result<Header, ProbeFault>>;

    /// The header numbered `number` of `peer`'s canonical chain, asked of that peer only (the
    /// check of a required block, [`etc_consensus::RequiredBlocks`]). Faults as for
    /// [`Self::header_at`].
    fn header_numbered(
        &self,
        peer: PeerId,
        number: u64,
    ) -> BoxFuture<'static, Result<Header, ProbeFault>>;

    /// The header with hash `hash`, asked of `peer` only, so that what comes back (nothing, another
    /// hash, or more than one header) is the claimant's own answer. `None` is a probe that cannot
    /// aim a request (the test probes over the shared header client): the caller then asks that
    /// client and holds nothing against the claimant.
    fn header_by_hash(
        &self,
        _peer: PeerId,
        _hash: B256,
    ) -> Option<BoxFuture<'static, Result<Header, ProbeFault>>> {
        None
    }

    /// The headers `request` asks of `peer` alone: the walk's, once another chain answered it
    /// ([`Unpenalised`]). `None` for a probe that cannot aim a request.
    fn headers_of(&self, _peer: PeerId, _request: HeadersRequest) -> Option<AimedHeaders> {
        None
    }

    /// Reports `peer` for a [`ProbeFault::Malformed`] answer, or for a header at a required
    /// number that is not the required one.
    fn report_bad(&self, peer: PeerId);

    /// Disconnects `peer` as a useless peer, only on proof it gave itself (to a request aimed at
    /// it) that its chain holds another block than a required one.
    fn disconnect(&self, peer: PeerId);
}

/// What [`ChainProbe::headers_of`] answers: a headers client's output.
pub(crate) type AimedHeaders =
    Pin<Box<dyn Future<Output = PeerRequestResult<Vec<Header>>> + Send + Sync>>;

/// A probe that asks the node's header client for a header by number, which asks any peer: what
/// tests use, and what [`super::Driver::new`] installs until production replaces it ([`NetProbe`]).
#[derive(Debug)]
pub(super) struct ClientProbe<C>(pub(super) C);

impl<C> ChainProbe for ClientProbe<C>
where
    C: HeadersClient<Header = Header> + 'static,
{
    fn header_at(
        &self,
        peer: PeerId,
        _head: &SealedHeader,
        number: u64,
    ) -> BoxFuture<'static, Result<Header, ProbeFault>> {
        self.header_numbered(peer, number)
    }

    fn header_numbered(
        &self,
        _peer: PeerId,
        number: u64,
    ) -> BoxFuture<'static, Result<Header, ProbeFault>> {
        let request = self.0.get_header(BlockHashOrNumber::Number(number));
        Box::pin(async move {
            match timeout(PROBE_TIMEOUT, request).await {
                Ok(Ok(response)) => match response.into_data() {
                    Some(header) if header.number == number => Ok(header),
                    Some(_) => Err(ProbeFault::Malformed("the header served has another number")),
                    None => Err(ProbeFault::Unavailable),
                },
                Ok(Err(_)) | Err(_) => Err(ProbeFault::NoAnswer),
            }
        })
    }

    fn report_bad(&self, peer: PeerId) {
        self.0.report_bad_message(peer);
    }

    /// The header client has no way to disconnect a peer: nothing happens. The node's probe
    /// ([`NetProbe`]) does.
    fn disconnect(&self, _peer: PeerId) {}
}

/// Validates the answer to the skip request ([`probe_headers`]; `head` is the claimed head's hash,
/// `m` its number, `n` the number asked for) and returns the header at `n`. None, or only the
/// head, is `Unavailable`; more than two headers, duplicates, a first header that is not the head,
/// or a second with another number than `n` is `Malformed`.
pub(super) fn validate_probe(
    response: &[Header],
    head: B256,
    m: u64,
    n: u64,
) -> Result<Header, ProbeFault> {
    if response.len() > 2 {
        return Err(ProbeFault::Malformed("more headers than asked for"));
    }
    let hashes: Vec<B256> = response.iter().map(Header::hash_slow).collect();
    match (response, hashes.as_slice()) {
        ([], _) => Err(ProbeFault::Unavailable),
        ([only], [hash]) => {
            if *hash == head && only.number == m {
                Err(ProbeFault::Unavailable)
            } else {
                Err(ProbeFault::Malformed("the first header is not the claimed head"))
            }
        }
        ([first, second], [first_hash, second_hash]) => {
            if first_hash == second_hash {
                return Err(ProbeFault::Malformed("the same header twice"));
            }
            if *first_hash != head || first.number != m {
                return Err(ProbeFault::Malformed("the first header is not the claimed head"));
            }
            if *second_hash == head {
                return Err(ProbeFault::Malformed("the claimed head is its own ancestor"));
            }
            if second.number != n || second.number >= first.number {
                return Err(ProbeFault::Malformed("the header served has another number"));
            }
            Ok(second.clone())
        }
        _ => Err(ProbeFault::Malformed("more headers than asked for")),
    }
}

/// Validates the answer to the request for the claimed head by its hash
/// ([`ChainProbe::header_by_hash`]): no header is `Unavailable`, one is the header (whose hash the
/// caller checks), more than the one asked for is `Malformed`.
pub(super) fn validate_head_answer(response: &[Header]) -> Result<Header, ProbeFault> {
    match response {
        [] => Err(ProbeFault::Unavailable),
        [header] => Ok(header.clone()),
        _ => Err(ProbeFault::Malformed("more headers than asked for")),
    }
}

/// Asks the claimant for the header numbered `n` of the chain whose head is `head`, numbered `m`:
/// by the head's hash with a skip, falling; if that yields nothing, by number, rising. A timeout
/// or dropped session is `NoAnswer` with no second try; a skip beyond `u32::MAX` is `OutOfRange`
/// without a request.
pub(super) async fn probe_headers<R, Fut>(
    request: R,
    head: B256,
    m: u64,
    n: u64,
) -> Result<Header, ProbeFault>
where
    R: Fn(GetBlockHeaders) -> Fut,
    Fut: Future<Output = Result<Vec<Header>, RequestError>>,
{
    if m <= n {
        return Err(ProbeFault::OutOfRange);
    }
    let Ok(skip) = u32::try_from(m - n - 1) else { return Err(ProbeFault::OutOfRange) };
    let by_skip = GetBlockHeaders {
        start_block: BlockHashOrNumber::Hash(head),
        limit: 2,
        skip,
        direction: HeadersDirection::Falling,
    };
    match validate_probe(&ask(&request, by_skip).await?, head, m, n) {
        Err(ProbeFault::Unavailable) => {}
        other => return other,
    }
    one_numbered(&ask_one(&request, BlockHashOrNumber::Number(n)).await?, n)
}

/// Sends `query` and waits at most [`PROBE_TIMEOUT`]; a timeout or a dropped session is `NoAnswer`.
async fn ask<R, Fut>(request: &R, query: GetBlockHeaders) -> Result<Vec<Header>, ProbeFault>
where
    R: Fn(GetBlockHeaders) -> Fut,
    Fut: Future<Output = Result<Vec<Header>, RequestError>>,
{
    match timeout(PROBE_TIMEOUT, request(query)).await {
        Ok(Ok(headers)) => Ok(headers),
        Ok(Err(_)) | Err(_) => Err(ProbeFault::NoAnswer),
    }
}

/// [`ask`] for the one header at `start`, rising.
async fn ask_one<R, Fut>(request: &R, start: BlockHashOrNumber) -> Result<Vec<Header>, ProbeFault>
where
    R: Fn(GetBlockHeaders) -> Fut,
    Fut: Future<Output = Result<Vec<Header>, RequestError>>,
{
    let query = GetBlockHeaders {
        start_block: start,
        limit: 1,
        skip: 0,
        direction: HeadersDirection::Rising,
    };
    ask(request, query).await
}

/// The header of an answer to a request for the one numbered `n`.
fn one_numbered(response: &[Header], n: u64) -> Result<Header, ProbeFault> {
    match response {
        [] => Err(ProbeFault::Unavailable),
        [header] if header.number == n => Ok(header.clone()),
        _ => Err(ProbeFault::Malformed("the header served is not the one asked for")),
    }
}

/// The probe of a node on the network: the request goes to the claimant itself, the only way to
/// test a chain the other peers do not have.
pub(super) struct NetProbe<N: reth_network::NetworkPrimitives> {
    pub(super) net: NetworkHandle<N>,
}

impl<N: reth_network::NetworkPrimitives> fmt::Debug for NetProbe<N> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("NetProbe")
    }
}

impl<N> ChainProbe for NetProbe<N>
where
    N: reth_network::NetworkPrimitives<BlockHeader = Header>,
{
    fn header_at(
        &self,
        peer: PeerId,
        head: &SealedHeader,
        number: u64,
    ) -> BoxFuture<'static, Result<Header, ProbeFault>> {
        let (net, hash, m) = (self.net.clone(), head.hash(), head.number);
        Box::pin(async move {
            probe_headers(|request| request_headers(&net, peer, request), hash, m, number).await
        })
    }

    fn header_numbered(
        &self,
        peer: PeerId,
        number: u64,
    ) -> BoxFuture<'static, Result<Header, ProbeFault>> {
        let net = self.net.clone();
        Box::pin(async move {
            let request = |query| request_headers(&net, peer, query);
            one_numbered(&ask_one(&request, BlockHashOrNumber::Number(number)).await?, number)
        })
    }

    fn header_by_hash(
        &self,
        peer: PeerId,
        hash: B256,
    ) -> Option<BoxFuture<'static, Result<Header, ProbeFault>>> {
        let net = self.net.clone();
        Some(Box::pin(async move {
            let request = |query| request_headers(&net, peer, query);
            validate_head_answer(&ask_one(&request, BlockHashOrNumber::Hash(hash)).await?)
        }))
    }

    fn headers_of(&self, peer: PeerId, request: HeadersRequest) -> Option<AimedHeaders> {
        let HeadersRequest { start, limit, direction } = request;
        let query = GetBlockHeaders { start_block: start, limit, skip: 0, direction };
        let answer = request_headers(&self.net, peer, query);
        Some(Box::pin(async move { answer.await.map(|headers| (peer, headers).into()) }))
    }

    fn report_bad(&self, peer: PeerId) {
        use reth_network_api::{Peers, ReputationChangeKind};
        self.net.reputation_change(peer, ReputationChangeKind::BadMessage);
    }

    fn disconnect(&self, peer: PeerId) {
        use reth_network::types::DisconnectReason;
        use reth_network_api::Peers;
        self.net.disconnect_peer_with_reason(peer, DisconnectReason::UselessPeer);
    }
}

// ---- the walk -----------------------------------------------------------------------------------

/// What a walk found: the local block the chunk's chain attaches to, and the headers above it.
#[derive(Debug)]
pub(super) struct Linked {
    /// The block of the local chain the lowest held header builds on. Not part of the chunk.
    pub(super) attachment: SealedHeader,
    /// The headers from the attachment's child to the target, ascending.
    pub(super) held: Vec<SealedHeader>,
}

/// The reason a lowest header does not attach to `floor`, or that it does.
enum Joins {
    /// It is the child of `floor` and obeys the parent rules.
    Attached,
    /// It builds on another block: the chain does not pass through `floor`.
    Detached,
}

/// Whether `lowest` attaches to `floor`: its parent is the floor and the pair obeys the parent
/// rules. A header that names the floor as its parent and breaks the rules is refused.
fn joins(
    consensus: &EtcConsensus<EtcChainSpec>,
    lowest: &SealedHeader,
    floor: &SealedHeader,
) -> Result<Joins, Far> {
    if lowest.number != floor.number + 1 || lowest.parent_hash != floor.hash() {
        return Ok(Joins::Detached);
    }
    consensus
        .validate_header_against_parent(lowest, floor)
        .map(|()| Joins::Attached)
        .map_err(|_| Far::Refused(LOWEST_BREAKS_PARENT_RULES))
}

/// The window the walk's rate is measured over: [`WALK_RATE_WINDOW`] long, and the walk may not
/// fall under [`WALK_MIN_RATE`] headers per second in any of them.
struct RateWindow {
    start: Instant,
    /// Headers the downloader delivered since `start`.
    headers: u64,
}

impl RateWindow {
    fn new() -> Self {
        Self { start: Instant::now(), headers: 0 }
    }

    /// When the window ends.
    fn end(&self) -> Instant {
        self.start + WALK_RATE_WINDOW
    }

    /// Whether the window is over and the walk was under the floor during it. A window that is
    /// over is closed, and the next starts now.
    fn is_too_slow(&mut self) -> bool {
        let now = Instant::now();
        if now < self.end() {
            return false;
        }
        let millis = now.duration_since(self.start).as_millis();
        let too_slow = u128::from(self.headers) * 1_000 < u128::from(WALK_MIN_RATE) * millis;
        *self = Self { start: now, headers: 0 };
        too_slow
    }
}

/// Walks down from `target` (its number fixed by the caller) to the local chain, holding the
/// headers in memory; writes nothing and checks no seal. Floors: the local head, then the canonical
/// block `verify_depth` below it. Waits are bounded by [`WALK_STALL`], the rate by
/// [`WALK_MIN_RATE`] per [`WALK_RATE_WINDOW`], and at most `chunk + verify_depth` headers are held.
/// For a far claim a fork may also attach as deep as `ancestor`, a hint from [`find_ancestor`] that
/// is read back from the local database and ignored unless below the verify-depth floor and within
/// the maximum fork depth. A chain that does not pass through it is [`Far::Misleading`].
pub(super) async fn collect<P, C>(
    resolver: &Resolver<P, C>,
    local: &SealedHeader,
    target: &SealedHeader,
    verify_depth: u64,
    ancestor: Option<BlockNumber>,
) -> Result<Linked, Far>
where
    P: HeaderProvider<Header = Header> + BlockHashReader + Clone + Send + Sync + 'static,
    C: HeadersClient<Header = Header> + Clone + 'static,
{
    let Resolver { executor, client, consensus, provider, link, chunk, view, .. } = resolver;
    let required = link.required();
    // One for the whole walk, so that a leg does not ask the wrong chain again.
    let aim = Arc::new(Aim::default());
    let claimant = resolver.claimant.map(|peer| (resolver.probe.clone(), peer));

    // Every header `held` takes, the target included, passes `excluded` (required blocks).
    if let Some(far) = excluded(&required, target, false) {
        return Err(far);
    }

    // The base, and the common ancestor read from the local chain (never taken from the peer) when
    // it is below the base and within the maximum fork depth.
    let max_fork_depth = resolver.max_fork_depth.max(verify_depth);
    let (base, ancestor) = {
        let provider = provider.clone();
        let base_number = local.number.saturating_sub(verify_depth);
        let ancestor = ancestor.filter(|number| {
            *number < base_number && local.number.saturating_sub(*number) <= max_fork_depth
        });
        let read = move || -> ProviderResult<_> {
            let base = provider.sealed_header(base_number)?;
            let ancestor = match ancestor {
                Some(number) => provider.sealed_header(number)?.map(Some),
                None => Some(None),
            };
            Ok((base, ancestor))
        };
        match blocking(executor, read).await {
            Some(Ok((Some(base), Some(ancestor)))) => (base, ancestor),
            Some(Ok((None, _))) => return Err(Far::Refused("the local chain could not be read")),
            Some(Err(err)) => {
                error!(target: "etc::driver", %err, "failed to read the base of a fork");
                return Err(Far::Aborted);
            }
            // The local chain lost the ancestor since the search, or the task failed.
            Some(Ok((Some(_), None))) | None => return Err(Far::Aborted),
        }
    };
    let lowest = ancestor.as_ref().map_or(base.number, |ancestor| ancestor.number);
    let max_held = chunk.saturating_add(local.number.saturating_sub(lowest).max(verify_depth));
    if target.number <= lowest {
        return Err(Far::Refused("the target is not above the verify depth"));
    }
    // A walk with no floor left below its lowest header, after the claimant showed an ancestor,
    // means its chain does not pass through that block: its lie, not a race.
    let shown_ancestor = ancestor.is_some();
    let too_deep = || {
        if shown_ancestor {
            Far::Misleading("the fork attaches below the common ancestor the peer showed")
        } else {
            Far::Refused("the fork attaches deeper than the verify depth")
        }
    };

    let mut floors = vec![local.clone(), base];
    floors.extend(ancestor);
    floors.sort_by_key(|floor| Reverse(floor.number));
    floors.dedup_by_key(|floor| floor.number);

    // Allocated once at the most the walk can hold (a push is checked after it is made): growth by
    // pushing would copy at every doubling and end at a power of two (up to 2^20 headers).
    let capacity = max_held.min(target.number - lowest).saturating_add(1);
    // What the node prints while the headers come: how many of the `target.number - lowest` it has.
    let to_walk = target.number - lowest;
    view.update(|view| {
        view.walk = Some(WalkView { stage: WalkStage::Headers, done: 0, of: to_walk })
    });
    let mut held = Vec::with_capacity(usize::try_from(capacity).unwrap_or(usize::MAX));
    held.push(target.clone());
    // The rate is measured over the whole walk, across its legs: the first window is the grace.
    let mut window = RateWindow::new();
    loop {
        let bottom = held.last().expect("the target is held").clone();
        let Some(floor) = floors.iter().find(|floor| floor.number < bottom.number).cloned() else {
            return Err(too_deep());
        };
        floors.retain(|other| other.number < floor.number);

        if bottom.number == floor.number + 1 {
            if matches!(joins(consensus, &bottom, &floor)?, Joins::Attached) {
                held.reverse();
                return Ok(Linked { attachment: floor, held });
            }
            continue;
        }

        let mut downloader = ReverseHeadersDownloaderBuilder::default()
            .stream_batch_size(WALK_BATCH)
            .max_concurrent_requests(DOWNLOAD_REQUESTS)
            .max_buffered_responses(DOWNLOAD_BUFFERED)
            .build(
                Unpenalised::new(client.clone(), claimant.clone(), aim.clone()),
                Arc::new(WorkRules::lenient(consensus.clone(), floor.hash())),
            );
        downloader.update_local_head(floor.clone());
        downloader.update_sync_target(HeadersTarget::Gap(BlockWithParent {
            parent: bottom.parent_hash,
            block: BlockNumHash { number: bottom.number, hash: bottom.hash() },
        }));

        let mut last = Instant::now();
        let mut first = true;
        let attached = 'batches: loop {
            let stall = last + WALK_STALL;
            let batch = match timeout_at(stall.min(window.end()), downloader.next()).await {
                Err(_) if Instant::now() >= stall => return Err(Far::Refused(HEADERS_UNAVAILABLE)),
                // The window is over with no batch to end it.
                Err(_) => {
                    if window.is_too_slow() {
                        return Err(Far::Refused(HEADERS_TOO_SLOW));
                    }
                    continue;
                }
                Ok(None) => break None,
                // The lenient rules never make the lowest header detached.
                Ok(Some(Err(HeadersDownloaderError::DetachedHead { .. }))) => {
                    return Err(Far::Refused(HEADERS_UNAVAILABLE));
                }
                Ok(Some(Ok(batch))) => batch,
            };
            last = Instant::now();
            window.headers += batch.len() as u64;
            // A backfill started: the walk is of no use until it is over.
            if link.is_active() {
                return Err(Far::Busy);
            }
            // One blocking task per batch reads the canonical hashes.
            let numbers: Vec<u64> = batch.iter().map(|header| header.number).collect();
            let (reader, local_number) = (provider.clone(), local.number);
            let read =
                move || {
                    numbers
                        .into_iter()
                        .map(|number| {
                            if number <= local_number {
                                reader.block_hash(number)
                            } else {
                                Ok(None)
                            }
                        })
                        .collect::<ProviderResult<Vec<_>>>()
                };
            let canonical = blocking_read(
                executor,
                read,
                "failed to read canonical hashes while walking a chain",
            )
            .await?;
            for (header, canonical) in batch.into_iter().zip(canonical) {
                let below = held.last().expect("the target is held");
                // The downloader links its headers; this is belt and braces, and for the first
                // header of the leg the only link check (a hash equality).
                if header.number + 1 != below.number || header.hash() != below.parent_hash {
                    return Err(Far::Refused("a header does not link to the one above it"));
                }
                if first {
                    first = false;
                    if consensus.validate_header_against_parent(below, &header).is_err() {
                        return Err(Far::Refused(BREAKS_PARENT_RULES));
                    }
                }
                if canonical == Some(header.hash()) {
                    // Dropping the downloader cancels its requests.
                    break 'batches Some(header);
                }
                if header.number == 0 {
                    return Err(Far::Refused(REACHED_GENESIS));
                }
                if let Some(far) = excluded(&required, &header, false) {
                    return Err(far);
                }
                held.push(header);
                if held.len() as u64 > max_held {
                    return Err(Far::Refused(TOO_MANY_HEADERS));
                }
            }
            let done = (held.len() as u64).min(to_walk);
            view.update(|view| {
                view.walk = Some(WalkView { stage: WalkStage::Headers, done, of: to_walk })
            });
            // After the batch is taken in, so that the batch that ends the walk is never judged.
            if window.is_too_slow() {
                return Err(Far::Refused(HEADERS_TOO_SLOW));
            }
        };
        if let Some(attachment) = attached {
            held.reverse();
            return Ok(Linked { attachment, held });
        }
        // The leg ended without a canonical header: its lowest header builds on the floor, or the
        // chain does not pass through it, or the network closed under it.
        let lowest = held.last().expect("the target is held");
        if lowest.number != floor.number + 1 {
            return Err(Far::Refused(HEADERS_UNAVAILABLE));
        }
        if matches!(joins(consensus, lowest, &floor)?, Joins::Attached) {
            held.reverse();
            return Ok(Linked { attachment: floor, held });
        }
    }
}

/// Runs a local-chain `read` on the blocking pool. A read that failed is logged as `what` and
/// refused; a task that failed is [`Far::Aborted`].
async fn blocking_read<T: Send + 'static>(
    executor: &TaskExecutor,
    read: impl FnOnce() -> ProviderResult<T> + Send + 'static,
    what: &'static str,
) -> Result<T, Far> {
    match blocking(executor, read).await {
        Some(Ok(value)) => Ok(value),
        Some(Err(err)) => {
            error!(target: "etc::driver", %err, "{what}");
            Err(Far::Refused("the local chain could not be read"))
        }
        None => Err(Far::Aborted),
    }
}

/// [`Far::Excluded`] when `header` is at a number a required block gives another hash for: the
/// walk's one check, before any seal. `directed`: the claimant itself showed the header.
fn excluded(required: &RequiredBlocks, header: &SealedHeader, directed: bool) -> Option<Far> {
    let expected = required.excludes(header.number, header.hash())?;
    warn!(target: "etc::driver", number = header.number, %expected, found = %header.hash(), directed, "a walked chain holds a block a required block excludes; refusing it");
    Some(Far::Excluded {
        number: header.number,
        required: expected,
        found: header.hash(),
        directed,
    })
}

// ---- weighing and sealing -----------------------------------------------------------------------

/// Weighs the walked chain before any seal: the held work plus the attachment's total difficulty
/// must beat the local head as it is now and, only when the tip is the claimed head, reach the
/// peer's claim. A claimed head, linked by hashes, with less work than claimed is
/// [`Far::Overclaimed`]: the claimant's lie. Returns the attachment's total difficulty.
pub(super) async fn weigh<P, C>(
    resolver: &Resolver<P, C>,
    linked: &Linked,
    claim: Option<U256>,
) -> Result<U256, Far>
where
    P: ChainProvider,
    C: Send + Sync + 'static,
{
    let Resolver { executor, provider, store, .. } = resolver;
    let tip = linked.held.last().map_or(linked.attachment.number, |tip| tip.number);
    let work = work_of(&linked.held);
    let (store, provider, attachment) = (store.clone(), provider.clone(), linked.attachment.hash());
    let read = move || -> ProviderResult<_> {
        let attachment_td = store.header_td_or_compute(attachment)?;
        let local = local_head_of(&provider)?;
        let local_td = store.header_td_or_compute(local.hash())?;
        Ok((attachment_td, local, local_td))
    };
    let (attachment_td, local, local_td) = match blocking(executor, read).await {
        Some(Ok((Some(attachment_td), local, Some(local_td)))) => (attachment_td, local, local_td),
        Some(Ok((None, ..))) => return Err(Far::TdUnknown),
        Some(Ok((Some(_), _, None))) => return Err(Far::LocalTdUnknown),
        Some(Err(err)) => return Err(Far::LocalHead(err)),
        None => return Err(Far::Aborted),
    };
    let td = attachment_td.saturating_add(work);
    if let Some(claimed) = claim.filter(|claimed| td < *claimed) {
        debug!(target: "etc::driver", %claimed, verified = %td, "claimed total difficulty exceeds the verified work");
        return Err(Far::Overclaimed { claimed, verified: td });
    }
    if !is_better_head((td, tip), (local_td, local.number)) {
        return Err(Far::Refused("verified chain is not heavier than the local head"));
    }
    Ok(attachment_td)
}

/// Why the seals of a chunk could not be verified.
#[derive(Debug)]
pub(super) enum Sealing {
    /// A header fails the rules.
    Invalid { err: ConsensusError, number: BlockNumber, hash: B256 },
    /// A header fails a rule that time fixes.
    Transient { err: ConsensusError, number: BlockNumber },
    /// A backfill started.
    Busy,
    /// A task failed.
    Aborted,
}

/// Classifies the failure `err` of `header`.
fn failure(
    consensus: &EtcConsensus<EtcChainSpec>,
    err: ConsensusError,
    number: BlockNumber,
    hash: B256,
) -> Sealing {
    if Consensus::<Block>::is_transient_error(consensus, &err) {
        Sealing::Transient { err, number }
    } else {
        warn!(target: "etc::driver", number, %err, "a header of the chunk fails the header rules");
        Sealing::Invalid { err, number, hash }
    }
}

impl From<Sealing> for Far {
    fn from(sealing: Sealing) -> Self {
        match sealing {
            Sealing::Invalid { err, number, hash } => Self::Invalid { err, number, hash },
            Sealing::Transient { err, number } => {
                debug!(target: "etc::driver", number, %err, "a header of the chunk fails by the clock");
                Self::Transient(err)
            }
            Sealing::Busy => Self::Busy,
            Sealing::Aborted => Self::Aborted,
        }
    }
}

/// How many of `held` (ascending, linked) sit at or below a `trusted` block that the walk holds:
/// their hashes are fixed by it, so their seals add nothing.
pub(super) fn trusted_len(trusted: &RequiredBlocks, held: &[SealedHeader]) -> usize {
    let (Some(first), Some(last)) = (held.first(), held.last()) else { return 0 };
    trusted
        .up_to(last.number)
        .iter()
        .rev()
        .take_while(|block| block.number >= first.number)
        .find_map(|block| {
            let index = (block.number - first.number) as usize;
            held.get(index)
                .filter(|header| header.number == block.number && header.hash() == block.hash)
                .map(|_| index + 1)
        })
        .unwrap_or(0)
}

/// Verifies the seals of `held` (ascending, linked to the local chain): the lowest header alone
/// first, then slices of [`SEAL_SLICE`] bottom up, each split over the blocking pool. The lowest
/// header that fails decides. With the checkpoint in force, the headers a required block fixes are
/// not verified.
pub(super) async fn seal_chunk<P, C>(
    resolver: &Resolver<P, C>,
    held: &[SealedHeader],
) -> Result<(), Sealing> {
    let Resolver { executor, consensus, seals, link, view, trusted, .. } = resolver;
    let skip = trusted_len(trusted, held);
    if skip > 0 {
        let top = held[skip - 1].number;
        debug!(target: "etc::driver", skipped = skip, top, "seals fixed by a required block");
    }
    // The lowest header above the trusted prefix is still sealed alone first.
    let held = &held[skip..];
    let Some((lowest, rest)) = held.split_first() else { return Ok(()) };
    let total = held.len() as u64;
    view.update(|view| view.walk = Some(WalkView { stage: WalkStage::Seals, done: 0, of: total }));
    let (checker, header) = (seals.clone(), lowest.clone());
    match blocking(executor, move || checker.validate_header(&header)).await {
        Some(Ok(())) => {}
        Some(Err(err)) => return Err(failure(consensus, err, lowest.number, lowest.hash())),
        None => return Err(Sealing::Aborted),
    }
    let workers = std::thread::available_parallelism().map_or(1, |workers| workers.get().min(8));
    let mut done = 1u64;
    for slice in rest.chunks(SEAL_SLICE as usize) {
        if link.is_active() {
            return Err(Sealing::Busy);
        }
        let size = slice.len().div_ceil(workers).max(1);
        let tasks = slice.chunks(size).map(|part| {
            let (part, seals) = (part.to_vec(), seals.clone());
            blocking(executor, move || {
                part.iter().find_map(|header| {
                    seals
                        .validate_header(header)
                        .err()
                        .map(|err| (header.number, header.hash(), err))
                })
            })
        });
        let mut lowest_failure: Option<(BlockNumber, B256, ConsensusError)> = None;
        for found in futures::future::join_all(tasks).await {
            match found {
                Some(Some((number, hash, err))) => {
                    if lowest_failure.as_ref().is_none_or(|(lowest, ..)| number < *lowest) {
                        lowest_failure = Some((number, hash, err));
                    }
                }
                Some(None) => {}
                None => return Err(Sealing::Aborted),
            }
        }
        if let Some((number, hash, err)) = lowest_failure {
            return Err(failure(consensus, err, number, hash));
        }
        done += slice.len() as u64;
        view.update(|view| view.walk = Some(WalkView { stage: WalkStage::Seals, done, of: total }));
    }
    Ok(())
}

// ---- anchoring ----------------------------------------------------------------------------------

/// What [`anchor_chunk`] decided.
#[derive(Debug)]
pub(super) enum Anchored {
    /// The chunk to hand over, and the highest block of it that is the local chain's own.
    Ready { chunk: Chunk, attached_at: BlockNumber },
    /// The attachment is not on the local chain any more, the local chain gained all of the
    /// chunk meanwhile, the blocks the engine holds are not a state to build on, or what was read
    /// is not consistent.
    Stale,
    /// The chunk is not heavier than the local head as it is now.
    Lighter,
    /// The local head's total difficulty is not indexed.
    LocalTdUnknown,
}

/// Builds the chunk to hand over from the verified `held` (building on `attachment`, whose total
/// difficulty is `attachment_td`) against the local chain as it is now ("6. Anchor" in
/// `docs/architecture/sync.md`). Synchronous, for the blocking pool. [`Anchored::Stale`] when the
/// local chain moved under it or more than [`COVER_CAP`] local headers would be covered.
pub(super) fn anchor_chunk<P>(
    provider: &P,
    store: &TdStore<P>,
    attachment: &SealedHeader,
    attachment_td: U256,
    mut held: Vec<SealedHeader>,
) -> ProviderResult<Anchored>
where
    P: SyncProvider,
{
    let local = local_head_of(provider)?;
    if provider.block_hash(attachment.number)? != Some(attachment.hash()) {
        return Ok(Anchored::Stale);
    }
    let canonical = |header: &SealedHeader| -> ProviderResult<bool> {
        Ok(header.number <= local.number &&
            provider.block_hash(header.number)? == Some(header.hash()))
    };
    let (mut low, mut high) = (0, held.len());
    while low < high {
        let middle = low + (high - low) / 2;
        if canonical(&held[middle])? {
            low = middle + 1;
        } else {
            high = middle;
        }
    }
    let (attachment, attachment_td) = if low == 0 {
        (attachment.clone(), attachment_td)
    } else {
        let dropped: Vec<SealedHeader> = held.drain(..low).collect();
        (dropped[low - 1].clone(), attachment_td.saturating_add(work_of(&dropped)))
    };
    if held.is_empty() {
        return Ok(Anchored::Stale);
    }
    let database_tip = provider
        .get_stage_checkpoint(StageId::Finish)?
        .map_or(0, |checkpoint| checkpoint.block_number);
    let mut covered_len = 0;
    let base = if attachment.number <= database_tip {
        ChunkBase { number: attachment.number, hash: attachment.hash(), td: attachment_td }
    } else {
        if attachment.number - database_tip > COVER_CAP {
            return Ok(Anchored::Stale);
        }
        let covered = provider.sealed_headers_range(database_tip + 1..=attachment.number)?;
        let (Some(first), Some(last)) = (covered.first(), covered.last()) else {
            return Ok(Anchored::Stale);
        };
        if first.number != database_tip + 1 ||
            last.hash() != attachment.hash() ||
            covered.array_windows().any(|[parent, child]| child.parent_hash != parent.hash())
        {
            // The local chain changed while it was read.
            return Ok(Anchored::Stale);
        }
        let base = ChunkBase {
            number: database_tip,
            hash: first.parent_hash,
            td: attachment_td.saturating_sub(work_of(&covered)),
        };
        covered_len = covered.len();
        held.splice(0..0, covered);
        base
    };
    let Some(local_td) = store.header_td_or_compute(local.hash())? else {
        return Ok(Anchored::LocalTdUnknown);
    };
    let tip = held.last().expect("held is not empty").number;
    let td = base.td.saturating_add(work_of(&held));
    if !is_better_head((td, tip), (local_td, local.number)) {
        return Ok(Anchored::Lighter);
    }
    match Chunk::new(base, held) {
        // The covered prefix is the local chain's own, which the backfill must not blame a peer
        // for (`backfill::plan`).
        Ok(chunk) => Ok(Anchored::Ready {
            chunk: chunk.with_covered(covered_len),
            attached_at: attachment.number,
        }),
        Err(err) => {
            warn!(target: "etc::driver", %err, "the chunk is not consistent");
            Ok(Anchored::Stale)
        }
    }
}

// ---- the common-ancestor search -----------------------------------------------------------------

/// Asks the claimant for the header of its chain numbered `number` and says whether it is the
/// local chain's block at that number. `deadline` is the end of the whole search.
async fn shown_by<P, C>(
    resolver: &Resolver<P, C>,
    peer: PeerId,
    head: &SealedHeader,
    number: u64,
    deadline: Instant,
) -> Result<bool, Far>
where
    P: BlockHashReader + Clone + Send + Sync + 'static,
{
    let Resolver { executor, provider, probe, link, .. } = resolver;
    // A backfill started: nothing is decided until it is over.
    if link.is_active() {
        return Err(Far::Busy);
    }
    let header = match timeout_at(deadline, probe.header_at(peer, head, number)).await {
        Ok(Ok(header)) => header,
        Ok(Err(ProbeFault::Unavailable)) => {
            return Err(Far::Refused("the peer cannot serve its chain for the ancestor search"));
        }
        Ok(Err(ProbeFault::NoAnswer)) => {
            return Err(Far::Refused("the peer did not answer the ancestor search"));
        }
        Ok(Err(ProbeFault::OutOfRange)) => {
            return Err(Far::Refused("the ancestor search asked for a number out of range"));
        }
        Ok(Err(ProbeFault::Malformed(why))) => {
            probe.report_bad(peer);
            return Err(Far::Misleading(why));
        }
        Err(_) => return Err(Far::Refused("the ancestor search took too long")),
    };
    if header.number != number {
        probe.report_bad(peer);
        return Err(Far::Misleading("the header served has another number"));
    }
    let hash = header.hash_slow();
    let provider = provider.clone();
    let read = move || provider.block_hash(number);
    let local =
        blocking_read(executor, read, "failed to read the local chain for the ancestor search");
    Ok(local.await? == Some(hash))
}

/// Finds where the chain of the claimant `peer` leaves the local chain below the verify depth, so
/// the walk may go that deep ([`collect`]): the local block, or `None` when the walk needs no
/// hint. The answers are hints; the walk proves. Bounded by [`SEARCH_TIMEOUT`], and ends as
/// `Far::Busy` when a backfill starts. See "2. The common-ancestor search" in
/// `docs/architecture/sync.md`.
pub(super) async fn find_ancestor<P, C>(
    resolver: &Resolver<P, C>,
    peer: PeerId,
    local: &SealedHeader,
    head: &SealedHeader,
    target: &SealedHeader,
    verify_depth: u64,
    max_fork_depth: u64,
) -> Result<Option<SealedHeader>, Far>
where
    P: HeaderProvider<Header = Header> + BlockHashReader + Clone + Send + Sync + 'static,
{
    let deadline = Instant::now() + SEARCH_TIMEOUT;
    let max_fork_depth = max_fork_depth.max(verify_depth);
    let hi = local.number.min(target.number.saturating_sub(1));
    let base = local.number.saturating_sub(verify_depth);
    let lo = local.number.saturating_sub(max_fork_depth);
    let shown = |number| shown_by(resolver, peer, head, number, deadline);

    // 1. An extension of the local chain, or a fork above its head: nothing to find.
    if shown(hi).await? {
        return Ok(None);
    }
    // 2. A fork within the verify depth: the walk reaches it unaided. `bad` is the highest number
    //    known to be off the local chain.
    let mut bad = if base < hi {
        if shown(base).await? {
            return Ok(None);
        }
        base
    } else {
        hi
    };
    if bad == 0 {
        return Err(Far::Refused("the peer shows another genesis block"));
    }
    // 3. Not deeper than the maximum.
    if lo >= bad || (lo > 0 && !shown(lo).await?) {
        // The operator is told once the refusal is reported (`Driver::follow`), not at every
        // search: the same claim comes back at every cooldown.
        debug!(
            target: "etc::driver", %peer, local = local.number, max_fork_depth,
            "the chain of a peer forks more than the maximum fork depth below the local head"
        );
        return Err(Far::ForkTooDeep);
    }
    // 4. Bisect `(good, bad)`: `good` is on the local chain (the genesis block when `lo` is 0).
    let mut good = lo;
    while bad - good > 1 {
        let middle = good + (bad - good) / 2;
        if shown(middle).await? {
            good = middle;
        } else {
            bad = middle;
        }
    }
    // The local block itself, read now: what the walk is given is never the peer's header.
    let (provider, executor) = (resolver.provider.clone(), &resolver.executor);
    let read = move || provider.sealed_header(good);
    // `None`: the local chain lost the block since the probe.
    let ancestor = blocking_read(executor, read, "failed to read the common ancestor").await?;
    let ancestor = ancestor.ok_or(Far::Aborted)?;
    debug!(target: "etc::driver", ancestor = ancestor.number, "found the common ancestor");
    Ok(Some(ancestor))
}

// ---- the resolution -----------------------------------------------------------------------------

/// Resolves one chunk of a far claim, see the module documentation. `peer` is the claimant, `head`
/// the claimed head's header (fetched and hash-checked by the caller), `claimed` its claimed total
/// difficulty (a hint; `None` for the valid prefix of a claim). Writes and keeps nothing.
pub(super) async fn resolve_far<P, C>(
    resolver: &Resolver<P, C>,
    peer: PeerId,
    local: &SealedHeader,
    head: &SealedHeader,
    claimed: Option<U256>,
    verify_depth: u64,
) -> Far
where
    P: SyncProvider,
    C: HeadersClient<Header = Header> + Clone + 'static,
{
    let Resolver { executor, provider, store, probe, link, chunk, min_chunk, trusted, .. } =
        resolver;
    async {
        // 1. A head dated beyond the clock drift plus the margin: no header of its chain is
        //    downloaded.
        let now = unix_now();
        let latest = now.saturating_add(ALLOWED_FUTURE_BLOCK_TIME_SECONDS + FUTURE_HEAD_MARGIN);
        if head.timestamp > latest {
            return Err(Far::Transient(ConsensusError::TimestampIsInFuture {
                timestamp: head.timestamp,
                present_timestamp: now,
            }));
        }

        // 2. The target: the head within a chunk of the local head, else the claimant's header at
        //    `local + chunk`, whose number the probe checks.
        let reach = local.number.saturating_add(*chunk);
        // Below the highest trusted block, end the chunk at one so linkage fixes all of it.
        let limit = trusted
            .up_to(reach)
            .last()
            .map(|block| block.number)
            .filter(|number| *number >= local.number.saturating_add(*min_chunk))
            .unwrap_or(reach);
        let target = if head.number <= limit {
            head.clone()
        } else {
            match probe.header_at(peer, head, limit).await {
                Ok(header) => {
                    if header.number != limit {
                        probe.report_bad(peer);
                        return Err(Far::Misleading("the header served has another number"));
                    }
                    SealedHeader::seal_slow(header)
                }
                Err(ProbeFault::Unavailable) => {
                    return Err(Far::Refused("the peer cannot serve its chain at the chunk target"));
                }
                Err(ProbeFault::NoAnswer) => {
                    return Err(Far::Refused("the peer did not answer for the chunk target"));
                }
                Err(ProbeFault::OutOfRange) => {
                    return Err(Far::Refused("the claimed head number is out of range"));
                }
                Err(ProbeFault::Malformed(why)) => {
                    probe.report_bad(peer);
                    return Err(Far::Misleading(why));
                }
            }
        };

        // 3. Where the claimant's chain leaves the local one (hints only); a required-block
        //    conflict at the target is refused first.
        if let Some(far) = excluded(&link.required(), &target, true) {
            return Err(far);
        }
        let max_fork_depth = resolver.max_fork_depth.max(verify_depth);
        let ancestor =
            find_ancestor(resolver, peer, local, head, &target, verify_depth, max_fork_depth)
                .await?;
        // An ancestor below the verify depth is a deep walk, a privilege the claimant loses when
        // its walk fails on its own chain ([`Far::DeepWalkFailed`]).
        let deep = ancestor.is_some();
        if deep && !resolver.deep_walk {
            return Err(Far::Refused("the peer may not walk below the verify depth again"));
        }

        // 4. The walk: the chunk, in memory, linked to the local chain.
        let linked =
            match collect(resolver, local, &target, verify_depth, ancestor.map(|a| a.number)).await
            {
                Ok(linked) => linked,
                // The claimant showed the ancestor as its own and served a chain not through it:
                // its lie.
                Err(Far::Misleading(why)) => {
                    probe.report_bad(peer);
                    if deep {
                        return Err(Far::DeepWalkFailed { why, misled: true });
                    }
                    return Err(Far::Misleading(why));
                }
                // The claimant chose how deep the walk goes and its own chain, hash-linked to the
                // target it served, broke a rule. A walk that ran out of headers or of rate is not
                // provably its doing (any peer answers the walk) and keeps the plain refusal.
                Err(Far::Refused(why)) if deep && is_provable(why) => {
                    return Err(Far::DeepWalkFailed { why, misled: false });
                }
                Err(far) => return Err(far),
            };

        // 5. The weight, before any seal.
        let claim = claimed.filter(|_| target.hash() == head.hash());
        let attachment_td = weigh(resolver, &linked, claim).await?;

        // 6. The seals, bottom up.
        let Linked { attachment, held } = linked;
        seal_chunk(resolver, &held).await.map_err(Far::from)?;
        if link.is_active() {
            return Err(Far::Busy);
        }

        // 7. The chunk to hand over.
        let (provider, store) = (provider.clone(), store.clone());
        let anchored = blocking(executor, move || {
            anchor_chunk(&provider, &store, &attachment, attachment_td, held)
        })
        .await;
        match anchored {
            Some(Ok(Anchored::Ready { chunk, attached_at })) => {
                let td = chunk.tip_td();
                Ok(Far::Ready { target: Box::new(target), chunk, td, attached_at })
            }
            Some(Ok(Anchored::Stale)) => {
                debug!(target: "etc::driver", "the local chain changed under the resolution; nothing handed over");
                Err(Far::Aborted)
            }
            Some(Ok(Anchored::Lighter)) => {
                Err(Far::Refused("verified chain is not heavier than the local head"))
            }
            Some(Ok(Anchored::LocalTdUnknown)) => Err(Far::LocalTdUnknown),
            Some(Err(err)) => {
                error!(target: "etc::driver", %err, "failed to anchor a chunk");
                Err(Far::Aborted)
            }
            None => Err(Far::Aborted),
        }
    }
    .await
    .unwrap_or_else(|far| far)
}

/// Proves the work of a near head whose parent the local chain cannot weigh (a deep fork that does
/// not make the engine backfill): [`collect`], [`weigh`], then [`seal_chunk`] on every walked
/// header. Nothing is anchored or handed over. See "Near deep forks" in
/// `docs/architecture/sync.md`.
pub(super) async fn resolve_near<P, C>(
    resolver: &Resolver<P, C>,
    local: &SealedHeader,
    head: &SealedHeader,
    claim: Option<U256>,
    verify_depth: u64,
) -> Far
where
    P: SyncProvider,
    C: HeadersClient<Header = Header> + Clone + 'static,
{
    let Resolver { executor, provider, store, .. } = resolver;
    async {
        // A head of the local chain is its own attachment.
        if head.number <= local.number {
            let (provider, number) = (provider.clone(), head.number);
            let read = move || provider.block_hash(number);
            let what = "failed to read the local chain while verifying work";
            if blocking_read(executor, read, what).await? == Some(head.hash()) {
                let (store, hash) = (store.clone(), head.hash());
                return match blocking(executor, move || store.header_td_or_compute(hash)).await {
                    Some(Ok(Some(td))) => {
                        let walk = Arc::new(Walk::of(td, &[]));
                        Ok(Far::Proven { td, attached_at: head.number, walk })
                    }
                    Some(Ok(None)) => Err(Far::TdUnknown),
                    Some(Err(err)) => {
                        error!(target: "etc::driver", %err, "failed to read a total difficulty while verifying work");
                        Err(Far::Aborted)
                    }
                    None => Err(Far::Aborted),
                };
            }
        }

        let linked = collect(resolver, local, head, verify_depth, None).await?;
        let attachment_td = weigh(resolver, &linked, claim).await?;
        let Linked { attachment, held } = linked;
        seal_chunk(resolver, &held).await.map_err(Far::from)?;
        let td = attachment_td.saturating_add(work_of(&held));
        let walk = Arc::new(Walk::of(attachment_td, &held));
        Ok(Far::Proven { td, attached_at: attachment.number, walk })
    }
    .await
    .unwrap_or_else(|far| far)
}

/// The header rules of the walk ([`collect`]) handed to Reth's header downloader: the header rules
/// that need no seal, so a peer cannot make the walk hold a header that breaks them (a huge
/// `extra_data`), and the parent rules of the inner consensus; the seals come after linkage
/// ([`seal_chunk`]). Lenient at the floor: any header is the child of the downloader's local head,
/// a link the walk checks itself.
#[derive(Debug)]
pub(super) struct WorkRules {
    consensus: Arc<EtcConsensus<EtcChainSpec>>,
    /// The hash of the downloader's local head, its floor.
    floor: B256,
}

impl WorkRules {
    /// The rules of a walk that accepts any header as the child of the block `floor`.
    const fn lenient(consensus: Arc<EtcConsensus<EtcChainSpec>>, floor: B256) -> Self {
        Self { consensus, floor }
    }
}

impl HeaderValidator<Header> for WorkRules {
    fn validate_header(&self, header: &SealedHeader) -> Result<(), ConsensusError> {
        validate_header_without_seal(header.header(), &**self.consensus.chain_spec())
    }

    fn validate_header_against_parent(
        &self,
        header: &SealedHeader,
        parent: &SealedHeader,
    ) -> Result<(), ConsensusError> {
        // The downloader only ever compares a header with the floor for the lowest header it
        // delivers; every other parent is a header it downloaded.
        if self.floor == parent.hash() {
            return Ok(());
        }
        self.consensus.validate_header_against_parent(header, parent)
    }
}

/// A headers client that never reports a peer: the walk's downloader asks any peer, and an honest
/// peer answers with its canonical header at that number, which does not link to the fork, and
/// must not lose reputation for it. From the first non-empty answer the downloader reports, it asks
/// the claimant alone (Reth's fetch client keeps picking a peer whose answers are not empty), and
/// any peer again once the claimant is gone.
#[derive(Debug)]
pub(super) struct Unpenalised<C> {
    any: C,
    claimant: Option<(Arc<dyn ChainProbe>, PeerId)>,
    aim: Arc<Aim>,
}

/// Where the walk's requests go ([`Unpenalised`]), shared by the legs of a walk.
#[derive(Debug, Default)]
pub(super) struct Aim {
    misled: AtomicBool,
    gone: AtomicBool,
    /// Peers that answered empty, until reported: peers behind, which the fetch client leaves.
    empty: Mutex<Vec<PeerId>>,
}

impl<C> Unpenalised<C> {
    /// Asks `any` until an answer does not link, then `claimant` through its probe, if any.
    pub(super) const fn new(
        any: C,
        claimant: Option<(Arc<dyn ChainProbe>, PeerId)>,
        aim: Arc<Aim>,
    ) -> Self {
        Self { any, claimant, aim }
    }
}

impl<C: DownloadClient> DownloadClient for Unpenalised<C> {
    fn report_bad_message(&self, peer_id: PeerId) {
        let mut empty = self.aim.empty.lock().unwrap_or_else(PoisonError::into_inner);
        match empty.iter().position(|peer| *peer == peer_id) {
            Some(at) => drop(empty.swap_remove(at)),
            None => self.aim.misled.store(true, Ordering::Relaxed),
        }
    }

    fn num_connected_peers(&self) -> usize {
        self.any.num_connected_peers()
    }
}

impl<C: HeadersClient<Header = Header, Output: 'static>> HeadersClient for Unpenalised<C> {
    type Header = Header;
    type Output = AimedHeaders;

    fn get_headers_with_priority(
        &self,
        request: HeadersRequest,
        priority: Priority,
    ) -> Self::Output {
        let Aim { misled, gone, .. } = &*self.aim;
        let aimed = misled.load(Ordering::Relaxed) && !gone.load(Ordering::Relaxed);
        if let Some((probe, peer)) = self.claimant.as_ref().filter(|_| aimed) &&
            let Some(answer) = probe.headers_of(*peer, request.clone())
        {
            let aim = self.aim.clone();
            return Box::pin(async move {
                let answer = answer.await;
                // Without a session the answer comes at once: asking again would spin.
                if let Err(RequestError::ConnectionDropped | RequestError::ChannelClosed) = answer {
                    aim.gone.store(true, Ordering::Relaxed);
                }
                answer
            });
        }
        let (aim, answer) =
            (self.aim.clone(), self.any.get_headers_with_priority(request, priority));
        Box::pin(async move {
            let answer = answer.await;
            if let Ok(headers) = &answer &&
                headers.data().is_empty()
            {
                aim.empty.lock().unwrap_or_else(PoisonError::into_inner).push(headers.peer_id());
            }
            answer
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_utils::{total_difficulty, FAST_BLOCK_TIME};
    use alloy_primitives::Bytes;
    use etc_consensus::test_utils::{valid_chain, STEADY_BLOCK_TIME};
    use etc_engine::test_utils::{insert_canonical, test_store, TestFactory};
    use reth_provider::StageCheckpointWriter;
    use reth_stages_types::StageCheckpoint;
    use std::{assert_matches, sync::Mutex};

    #[test]
    fn the_trusted_prefix_ends_at_the_highest_required_block_the_walk_holds() {
        let chain = valid_chain(None, 10, STEADY_BLOCK_TIME, 0);
        let held = &chain[2..9];
        let at = |number: usize| BlockNumHash::new(number as u64, chain[number].hash());
        let wrong = |number: u64| BlockNumHash::new(number, B256::repeat_byte(0xaa));
        let required = |blocks: &[BlockNumHash]| RequiredBlocks::new(blocks.to_vec()).unwrap();
        // Nothing required, or only above or below what is held.
        assert_eq!(trusted_len(&RequiredBlocks::none(), held), 0);
        assert_eq!(trusted_len(&required(&[at(1), at(9)]), held), 0);
        assert_eq!(trusted_len(&required(&[at(1), at(9)]), &[]), 0);
        // A hash mismatch at a required number fixes nothing.
        assert_eq!(trusted_len(&required(&[wrong(5)]), held), 0);
        // The middle one, and the top one.
        assert_eq!(trusted_len(&required(&[at(5)]), held), 4);
        assert_eq!(trusted_len(&required(&[at(3), at(5)]), held), 4);
        assert_eq!(trusted_len(&required(&[at(8)]), held), 7);
        // The highest match wins; a mismatch above it is not the prefix's end.
        assert_eq!(trusted_len(&required(&[at(4), wrong(7)]), held), 3);
        assert_eq!(trusted_len(&required(&[at(2)]), held), 1);
    }

    // ---- the probe -----------------------------------------------------------------------

    /// A chain of 20 headers, and the claimed head at 19.
    fn probe_chain() -> Vec<SealedHeader> {
        valid_chain(None, 20, STEADY_BLOCK_TIME, 0)
    }

    fn headers_of(chain: &[SealedHeader], numbers: &[u64]) -> Vec<Header> {
        numbers.iter().map(|number| chain[*number as usize].clone_header()).collect()
    }

    #[test]
    fn a_probe_answer_is_the_header_at_the_number_or_nothing() {
        let chain = probe_chain();
        let head = &chain[19];
        let ok = |response: &[Header], n| validate_probe(response, head.hash(), 19, n);

        // The head, then the header asked for.
        assert_eq!(ok(&headers_of(&chain, &[19, 5]), 5).map(|h| h.number), Ok(5));
        // Nothing, or only the head: the peer cannot serve it (the by-number request may).
        assert_eq!(ok(&[], 5), Err(ProbeFault::Unavailable));
        assert_eq!(ok(&headers_of(&chain, &[19]), 5), Err(ProbeFault::Unavailable));
        // Not the head first, whatever follows.
        assert_matches!(ok(&headers_of(&chain, &[18]), 5), Err(ProbeFault::Malformed(_)));
        assert_matches!(ok(&headers_of(&chain, &[18, 5]), 5), Err(ProbeFault::Malformed(_)));
        // The second header has another number, or is not below the first, or is the head.
        assert_matches!(ok(&headers_of(&chain, &[19, 6]), 5), Err(ProbeFault::Malformed(_)));
        assert_matches!(ok(&headers_of(&chain, &[19, 19]), 5), Err(ProbeFault::Malformed(_)));
        // More than two, and duplicates.
        assert_matches!(ok(&headers_of(&chain, &[19, 5, 4]), 5), Err(ProbeFault::Malformed(_)));
        assert_matches!(ok(&headers_of(&chain, &[19, 5, 5]), 5), Err(ProbeFault::Malformed(_)));
        // The head's own hash as the second header (a "chain" that is its own ancestor).
        let mut again = headers_of(&chain, &[19]);
        again.push(again[0].clone());
        assert_matches!(ok(&again, 5), Err(ProbeFault::Malformed(_)));
        // A second header of the right number that is another chain's is returned as a hint: the
        // walk's linkage is what proves anything.
        let other = valid_chain(None, 20, STEADY_BLOCK_TIME, 7);
        let hint = vec![chain[19].clone_header(), other[5].clone_header()];
        assert_eq!(ok(&hint, 5).map(|h| h.number), Ok(5));
    }

    type Answer = Result<Vec<Header>, RequestError>;

    /// A requester that answers each request from `answers` in order and records the requests.
    fn scripted(
        answers: Vec<Result<Vec<Header>, RequestError>>,
    ) -> (impl Fn(GetBlockHeaders) -> std::future::Ready<Answer>, Arc<Mutex<Vec<GetBlockHeaders>>>)
    {
        let asked = Arc::new(Mutex::new(Vec::new()));
        let (log, queue) = (asked.clone(), Mutex::new(answers.into_iter()));
        let request = move |request: GetBlockHeaders| {
            log.lock().unwrap().push(request);
            std::future::ready(queue.lock().unwrap().next().expect("an answer was scripted"))
        };
        (request, asked)
    }

    #[tokio::test]
    async fn the_probe_asks_by_hash_with_a_skip_then_by_number_and_checks_the_answer() {
        let chain = probe_chain();
        let head = &chain[19];

        // The skip request: the head's hash, two headers, falling, skipping the blocks between.
        let (request, asked) = scripted(vec![Ok(headers_of(&chain, &[19, 5]))]);
        let found = probe_headers(request, head.hash(), 19, 5).await;
        assert_eq!(found.map(|h| h.number), Ok(5));
        assert_eq!(
            asked.lock().unwrap().as_slice(),
            [GetBlockHeaders {
                start_block: BlockHashOrNumber::Hash(head.hash()),
                limit: 2,
                skip: 13,
                direction: HeadersDirection::Falling,
            }]
        );

        // A peer that does not serve the skip (an empty answer, or only the head) is asked by
        // number, one header, rising, and must answer with that number.
        for first in [vec![], headers_of(&chain, &[19])] {
            let (request, asked) = scripted(vec![Ok(first), Ok(headers_of(&chain, &[5]))]);
            let found = probe_headers(request, head.hash(), 19, 5).await;
            assert_eq!(found.map(|h| h.number), Ok(5));
            assert_eq!(
                asked.lock().unwrap()[1],
                GetBlockHeaders {
                    start_block: BlockHashOrNumber::Number(5),
                    limit: 1,
                    skip: 0,
                    direction: HeadersDirection::Rising,
                }
            );
        }
        // By number, nothing is unavailable and another number is malformed.
        let (request, _) = scripted(vec![Ok(vec![]), Ok(vec![])]);
        assert_eq!(probe_headers(request, head.hash(), 19, 5).await, Err(ProbeFault::Unavailable));
        let (request, _) = scripted(vec![Ok(vec![]), Ok(headers_of(&chain, &[6]))]);
        assert_matches!(
            probe_headers(request, head.hash(), 19, 5).await,
            Err(ProbeFault::Malformed(_))
        );
        let (request, _) = scripted(vec![Ok(vec![]), Ok(headers_of(&chain, &[5, 4]))]);
        assert_matches!(
            probe_headers(request, head.hash(), 19, 5).await,
            Err(ProbeFault::Malformed(_))
        );

        // A timeout or a dropped session is no answer: no fallback, no report.
        for error in [RequestError::Timeout, RequestError::ConnectionDropped] {
            let (request, asked) = scripted(vec![Err(error)]);
            assert_eq!(probe_headers(request, head.hash(), 19, 5).await, Err(ProbeFault::NoAnswer));
            assert_eq!(asked.lock().unwrap().len(), 1);
        }
        // A malformed skip answer is not retried by number either.
        let (request, asked) = scripted(vec![Ok(headers_of(&chain, &[19, 6]))]);
        assert_matches!(
            probe_headers(request, head.hash(), 19, 5).await,
            Err(ProbeFault::Malformed(_))
        );
        assert_eq!(asked.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_number_not_below_the_head_or_too_far_for_a_skip_is_refused_without_a_request() {
        let chain = probe_chain();
        let head = &chain[19];
        for n in [19, 20, u64::MAX] {
            let (request, asked) = scripted(vec![]);
            let found = probe_headers(request, head.hash(), 19, n).await;
            assert_eq!(found, Err(ProbeFault::OutOfRange));
            assert!(asked.lock().unwrap().is_empty());
        }
        // A skip beyond what `GetBlockHeaders` carries.
        let far = u64::from(u32::MAX) + 3;
        let (request, asked) = scripted(vec![]);
        assert_eq!(probe_headers(request, head.hash(), far, 1).await, Err(ProbeFault::OutOfRange));
        assert!(asked.lock().unwrap().is_empty());
        // The largest skip that fits goes out.
        let (request, asked) = scripted(vec![Ok(vec![]), Ok(vec![])]);
        let _ = probe_headers(request, head.hash(), u64::from(u32::MAX) + 1, 0).await;
        assert_eq!(asked.lock().unwrap()[0].skip, u32::MAX);
    }

    // ---- anchoring -----------------------------------------------------------------------

    /// A database with `canonical` inserted and every total difficulty indexed.
    fn node(canonical: &[SealedHeader], finish: u64) -> (TestFactory, TdStore<TestFactory>) {
        let (factory, store) = test_store();
        insert_canonical(&factory, canonical);
        store.index_canonical(u64::MAX).unwrap();
        let writer = factory.provider_rw().unwrap();
        writer.save_stage_checkpoint(StageId::Finish, StageCheckpoint::new(finish)).unwrap();
        writer.commit().unwrap();
        (factory, store)
    }

    fn ready(anchored: Anchored) -> (Chunk, u64) {
        match anchored {
            Anchored::Ready { chunk, attached_at } => (chunk, attached_at),
            other => panic!("not ready: {other:?}"),
        }
    }

    #[test]
    fn cover_prepends_local_headers_and_moves_the_base_to_the_database_tip() {
        // The engine holds blocks 7 to 9 in memory: the database stops at 6. The chunk attaches
        // at block 9, and the backfill, which reads the database, must find headers from 7 on.
        let canonical = valid_chain(None, 10, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 12, STEADY_BLOCK_TIME, 0);
        let (factory, store) = node(&canonical, 6);
        let td = total_difficulty(&canonical);

        let (chunk, attached_at) =
            ready(anchor_chunk(&factory, &store, &canonical[9], td, far.clone()).unwrap());

        // The chunk starts at the persisted tip + 1, built on block 6 with its total difficulty:
        // the attachment's, less the covered work.
        assert_eq!(attached_at, 9);
        let base = chunk.base();
        assert_eq!((base.number, base.hash), (6, canonical[6].hash()));
        assert_eq!(base.td, total_difficulty(&canonical[..=6]));
        let expected: Vec<_> = canonical[7..].iter().chain(&far).map(SealedHeader::hash).collect();
        assert_eq!(chunk.headers().iter().map(SealedHeader::hash).collect::<Vec<_>>(), expected);
        // The same chain with the same total difficulty at its tip.
        assert_eq!(chunk.tip_td(), td + total_difficulty(&far));
        assert_eq!(chunk.tip().hash(), far.last().unwrap().hash());
    }

    #[test]
    fn a_chunk_attached_at_or_below_the_database_tip_is_left_alone() {
        let canonical = valid_chain(None, 10, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 12, STEADY_BLOCK_TIME, 0);
        let (factory, store) = node(&canonical, 9);
        let td = total_difficulty(&canonical);
        let (chunk, attached_at) =
            ready(anchor_chunk(&factory, &store, &canonical[9], td, far.clone()).unwrap());
        assert_eq!(attached_at, 9);
        assert_eq!(chunk.base().number, 9);
        assert_eq!((chunk.base().hash, chunk.base().td), (canonical[9].hash(), td));
        assert_eq!(chunk.len(), far.len());

        // A fork below the database's tip: the base is the fork point, the chunk its headers.
        let fork = valid_chain(canonical.get(5), 12, FAST_BLOCK_TIME, 1);
        let (chunk, attached_at) = ready(
            anchor_chunk(
                &factory,
                &store,
                &canonical[5],
                total_difficulty(&canonical[..=5]),
                fork.clone(),
            )
            .unwrap(),
        );
        assert_eq!((attached_at, chunk.base().number), (5, 5));
        assert_eq!(chunk.len(), fork.len());
    }

    #[test]
    fn a_stale_attachment_hands_nothing_over() {
        // The chunk builds on a block the local chain does not have (a block the engine held in
        // memory that is gone), so nothing is handed over.
        let canonical = valid_chain(None, 10, STEADY_BLOCK_TIME, 0);
        let lost = valid_chain(canonical.get(5), 3, STEADY_BLOCK_TIME, 3);
        let far = valid_chain(lost.last(), 12, STEADY_BLOCK_TIME, 0);
        let (factory, store) = node(&canonical, 9);
        let td = total_difficulty(&canonical[..=5]) + total_difficulty(&lost);
        let anchored = anchor_chunk(&factory, &store, lost.last().unwrap(), td, far).unwrap();
        assert_matches!(anchored, Anchored::Stale);
    }

    #[test]
    fn a_chunk_is_trimmed_to_a_local_head_that_moved_during_the_walk() {
        // While the seals were verified the local chain gained the first three headers of the
        // chunk (following the tip): they are dropped, the third is the attachment now and its
        // total difficulty is the old one plus theirs.
        let canonical = valid_chain(None, 6, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(canonical.last(), 12, STEADY_BLOCK_TIME, 0);
        let both: Vec<_> = canonical.iter().chain(&far[..3]).cloned().collect();
        let (factory, store) = node(&both, 8);
        let td = total_difficulty(&canonical);

        let (chunk, attached_at) =
            ready(anchor_chunk(&factory, &store, &canonical[5], td, far.clone()).unwrap());

        assert_eq!(attached_at, 8);
        assert_eq!(chunk.base().number, 8);
        let moved = td + total_difficulty(&far[..3]);
        assert_eq!((chunk.base().hash, chunk.base().td), (far[2].hash(), moved));
        let kept: Vec<_> = chunk.headers().iter().map(SealedHeader::hash).collect();
        assert_eq!(kept, far[3..].iter().map(SealedHeader::hash).collect::<Vec<_>>());
        assert_eq!(chunk.tip_td(), td + total_difficulty(&far));

        // When the local chain gained all of it there is nothing left to hand over.
        let all: Vec<_> = canonical.iter().chain(&far).cloned().collect();
        let (factory, store) = node(&all, 17);
        let anchored = anchor_chunk(&factory, &store, &canonical[5], td, far).unwrap();
        assert_matches!(anchored, Anchored::Stale);
    }

    #[test]
    fn a_chunk_that_does_not_beat_the_local_head_or_cannot_be_compared_is_not_handed_over() {
        let canonical = valid_chain(None, 10, FAST_BLOCK_TIME, 0);
        // A fork of three blocks off block 5 weighs less than the local chain's five blocks above
        // it.
        let fork = valid_chain(canonical.get(5), 3, FAST_BLOCK_TIME, 1);
        let (factory, store) = node(&canonical, 9);
        let td = total_difficulty(&canonical[..=5]);
        let anchored = anchor_chunk(&factory, &store, &canonical[5], td, fork).unwrap();
        assert_matches!(anchored, Anchored::Lighter);

        // The local head's total difficulty is not indexed: nothing can be compared.
        let (factory, store) = test_store();
        insert_canonical(&factory, &canonical);
        store.index_canonical(3).unwrap();
        let longer = valid_chain(canonical.get(5), 12, FAST_BLOCK_TIME, 1);
        let anchored = anchor_chunk(&factory, &store, &canonical[5], td, longer).unwrap();
        assert_matches!(anchored, Anchored::LocalTdUnknown);
    }

    #[test]
    fn the_walk_rules_hold_a_header_to_the_rules_that_need_no_seal() {
        let rules = WorkRules::lenient(etc_consensus::test_utils::test_consensus(), B256::ZERO);
        let chain = valid_chain(None, 2, STEADY_BLOCK_TIME, 0);
        rules.validate_header(&chain[1]).unwrap();

        let broken = |edit: &dyn Fn(&mut Header)| {
            let mut header = chain[1].clone_header();
            edit(&mut header);
            rules.validate_header(&SealedHeader::seal_slow(header)).unwrap_err()
        };
        // The heap a peer could fill: extra data one byte over the limit, and far over it.
        let limit = alloy_consensus::constants::MAXIMUM_EXTRA_DATA_SIZE;
        let mut header = chain[1].clone_header();
        header.extra_data = Bytes::from(vec![0; limit]);
        rules.validate_header(&SealedHeader::seal_slow(header)).unwrap();
        assert_matches!(
            broken(&|h| h.extra_data = Bytes::from(vec![0; limit + 1])),
            ConsensusError::ExtraDataExceedsMax { .. }
        );
        assert_matches!(
            broken(&|h| h.extra_data = Bytes::from(vec![0; 1 << 20])),
            ConsensusError::ExtraDataExceedsMax { .. }
        );
        assert_matches!(
            broken(&|h| h.gas_used = h.gas_limit + 1),
            ConsensusError::HeaderGasUsedExceedsGasLimit { .. }
        );
        assert_matches!(broken(&|h| h.difficulty = U256::ZERO), ConsensusError::Other(_));
    }
}
