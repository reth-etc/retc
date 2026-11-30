//! Proof-of-work networking: `NewBlock` / `NewBlockHashes` import and relay ([`EtcBlockImport`]),
//! the network construction ([`build_network`]) and the slot the driver reads the network's handles
//! from.
//!
//! Design: `docs/architecture/sync.md`, section "Network block import".

use crate::shim::{
    peers_config::pow_peers_config,
    side_blocks::{SideBlockServer, SideLookup},
    status_td::EtcNetwork,
};
use alloy_consensus::Header;
use alloy_primitives::{B256, U128};
use etc_chainspec::{EtcChainSpec, EtcHardforks};
use etc_consensus::{
    uncles::MAX_UNCLE_DEPTH, EtcConsensus, EtcConsensusError, MAX_QUEUED_FUTURE_BLOCK_TIME_SECONDS,
};
use etc_engine::{td::TdStore, BACKFILL_THRESHOLD};
use reth_consensus::{Consensus, ConsensusError, HeaderValidator};
use reth_dns_discovery::DnsDiscoveryConfig;
use reth_eth_wire::{protocol::Protocol, HelloMessage, HelloMessageWithProtocols};
use reth_ethereum_primitives::{Block, EthPrimitives};
use reth_network::{
    import::{
        BlockImport, BlockImportError, BlockImportEvent, BlockImportOutcome, BlockValidation,
        NewBlockEvent,
    },
    message::NewBlockMessage,
    primitives::BasicNetworkPrimitives,
    types::{DisconnectReason, EthVersion, GetBlockHeaders, NewBlock, NewBlockHashes},
    eth_requests::EthRequestHandler,
    NetworkHandle, NetworkManager, NetworkPrimitives,
};
use reth_network_api::{PeerId, PeerRequest, Peers, PeersInfo};
use reth_network_p2p::error::RequestError;
use reth_node_api::{FullNodeTypes, NodeTypes, TxTy};
use reth_node_builder::BuilderContext;
use reth_primitives_traits::SealedHeader;
use reth_provider::{BlockHashReader, BlockNumReader, DatabaseProviderFactory, HeaderProvider};
use reth_tasks::TaskExecutor;
use reth_transaction_pool::{PoolPooledTx, PoolTransaction, TransactionPool};
use std::{
    collections::HashMap,
    fmt,
    future::Future,
    path::{Path, PathBuf},
    sync::{Arc, OnceLock, Weak},
    task::{Context, Poll},
};
use tokio::sync::{
    broadcast,
    mpsc::{self, error::TrySendError},
    oneshot, Semaphore,
};
use tracing::{debug, error, info, trace, warn};

/// Capacity of the announcement channel from the block import to the `PoW` driver. A lagging driver
/// misses the oldest announcements; peers re-announce their head, so nothing is lost for good.
pub const ANNOUNCEMENT_CHANNEL_CAPACITY: usize = 256;

/// Capacity of the queue of block import events waiting for the network manager to poll them.
/// An event dropped because the queue is full is neither relayed nor penalised.
const EVENT_CHANNEL_CAPACITY: usize = 64;

/// Most seal checks the block import runs at once (permits of one semaphore, taken before the job
/// is queued). Announcements beyond it are dropped, not queued.
const SEAL_CHECK_LIMIT: usize = 64;

/// Blocks behind the head a block may be to be relayed (an uncle's depth in the reference
/// client), and blocks ahead of it (its queue distance). Outside the window a valid block still
/// reaches the driver but is not propagated.
const RELAY_BEHIND: u64 = 7;
const RELAY_AHEAD: u64 = 32;

/// Whether a block at `number` is propagated when the local head is at `head`.
pub const fn in_relay_window(number: u64, head: u64) -> bool {
    number.saturating_add(RELAY_BEHIND) >= head && number <= head.saturating_add(RELAY_AHEAD)
}

/// The `eth` versions the node offers: `eth/66` to `eth/68`, the ones whose `Status` carries total
/// difficulty.
const ETH_VERSIONS: [EthVersion; 3] = [EthVersion::Eth66, EthVersion::Eth67, EthVersion::Eth68];

/// The queue of block import events to the network manager: outcomes of peers' blocks and the
/// announcements of the node's own.
type EventSender = mpsc::Sender<BlockImportEvent<NewBlock<Block>>>;

/// Network primitives of the ETC node for a given pool.
pub type EtcNetworkPrimitives<Pool> = BasicNetworkPrimitives<EthPrimitives, PoolPooledTx<Pool>>;

/// A block announcement received from a peer, forwarded to the `PoW` driver. The announced total
/// difficulty is a hint for peer selection only; the driver recomputes it from the parent.
#[derive(Debug, Clone)]
pub enum EtcBlockAnnouncement {
    /// A full block whose header passed the stateless checks, with the peer's view of the total
    /// difficulty. Its parent may be unknown to the node.
    Block {
        /// Announcing peer.
        peer: PeerId,
        /// Block hash.
        hash: B256,
        /// Block and announced total difficulty.
        block: Arc<NewBlock<Block>>,
    },
    /// Hashes of blocks the peer has.
    Hashes {
        /// Announcing peer.
        peer: PeerId,
        /// Announced hashes and numbers.
        hashes: NewBlockHashes,
    },
}

/// [`BlockImport`] for Ethereum Classic: a stateless filter that checks each `NewBlock` on the
/// blocking pool, forwards it to the driver and decides whether the peer is penalised and the
/// block relayed. It never executes a block or touches fork choice; the driver reports its
/// imports through [`Self::events`].
pub struct EtcBlockImport<P> {
    consensus: Arc<EtcConsensus<EtcChainSpec>>,
    provider: P,
    /// Gives the parent's total difficulty for the one a relayed block carries.
    td: TdStore<P>,
    executor: TaskExecutor,
    announcements: broadcast::Sender<EtcBlockAnnouncement>,
    events: EventSender,
    pending: mpsc::Receiver<BlockImportEvent<NewBlock<Block>>>,
    /// Bounds concurrent seal checks, see [`SEAL_CHECK_LIMIT`].
    seal_checks: Arc<Semaphore>,
    /// Disconnects a peer; set once the network is started, see [`Self::disconnector`].
    disconnect: Disconnect,
}

/// Disconnects a peer from the network, installed after the network is built.
type Disconnect = Arc<OnceLock<Box<dyn Fn(PeerId) + Send + Sync>>>;

/// Disconnects `peer` when `err` is a seal that fails verification: the work is provably wrong,
/// as in the reference client, which drops the peer (`UselessPeer`).
fn drop_for_bad_seal(disconnect: &Disconnect, peer: PeerId, err: &ConsensusError) {
    if matches!(err.downcast_other_ref::<EtcConsensusError>(), Some(EtcConsensusError::Seal(_)))
        && let Some(disconnect) = disconnect.get()
    {
        disconnect(peer);
    }
}

impl<P> EtcBlockImport<P>
where
    P: DatabaseProviderFactory + HeaderProvider + BlockHashReader + BlockNumReader + Clone,
{
    /// Creates a block import that validates headers with `consensus`, looks parents up in
    /// `provider`, runs the checks on `executor`'s blocking pool and forwards announcements to
    /// the subscribers of `announcements` (the driver).
    pub fn new(
        consensus: Arc<EtcConsensus<EtcChainSpec>>,
        provider: P,
        executor: TaskExecutor,
        announcements: broadcast::Sender<EtcBlockAnnouncement>,
    ) -> Self {
        let (events, pending) = mpsc::channel(EVENT_CHANNEL_CAPACITY);
        Self {
            consensus,
            td: TdStore::new(provider.clone()),
            provider,
            executor,
            announcements,
            events,
            pending,
            seal_checks: Arc::new(Semaphore::new(SEAL_CHECK_LIMIT)),
            disconnect: Disconnect::default(),
        }
    }

    /// Returns the slot [`build_network`] fills with the network's disconnect once it started.
    fn disconnector(&self) -> Disconnect {
        self.disconnect.clone()
    }

    /// Returns the queue the network manager polls through [`BlockImport::poll`]: the driver's
    /// import outcomes (a valid block's hash is relayed, an error penalises the peer) and the
    /// announcements of the node's own blocks.
    pub fn events(&self) -> EventSender {
        self.events.clone()
    }
}

impl<P> fmt::Debug for EtcBlockImport<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("EtcBlockImport")
            .field("consensus", &self.consensus)
            .field("pending", &self.pending)
            .finish_non_exhaustive()
    }
}

impl<P> BlockImport<NewBlock<Block>> for EtcBlockImport<P>
where
    P: DatabaseProviderFactory
        + HeaderProvider<Header = Header>
        + BlockHashReader
        + BlockNumReader
        + Clone
        + Send
        + Sync
        + 'static,
{
    fn on_new_block(&mut self, peer_id: PeerId, incoming_block: NewBlockEvent<NewBlock<Block>>) {
        match incoming_block {
            NewBlockEvent::Block(msg) => {
                let hash = msg.hash;
                let consensus = self.consensus.clone();
                let provider = self.provider.clone();
                let td_store = self.td.clone();
                let announcements = self.announcements.clone();
                let events = self.events.clone();
                let disconnect = self.disconnect.clone();
                // Take the permit before queueing the job: at most `SEAL_CHECK_LIMIT` checks in
                // flight or queued; the excess is dropped.
                let permit = match self.seal_checks.clone().try_acquire_owned() {
                    Ok(permit) => permit,
                    Err(_) => {
                        debug!(target: "etc::network", %hash, "too many seal checks in flight; dropping the announcement");
                        return;
                    }
                };
                self.executor.spawn_blocking(move || {
                    let _permit = permit;
                    let header = SealedHeader::new(msg.block.block.header.clone(), hash);
                    let parent = match provider.sealed_header_by_hash(header.parent_hash) {
                        Ok(parent) => parent,
                        Err(err) => {
                            error!(target: "etc::network", %err, %hash, "failed to read the parent of an announced block");
                            None
                        }
                    };
                    // Parent rules first: cheap, and they pin the number to `parent + 1`, so a peer
                    // cannot choose the height of a seal check.
                    let parent_result = match &parent {
                        Some(parent) => consensus.validate_header_against_parent(&header, parent),
                        None => Ok(()),
                    };
                    let head = match provider.best_block_number() {
                        Ok(head) => head,
                        Err(err) => {
                            error!(target: "etc::network", %err, %hash, "failed to read the head for an announced block");
                            return;
                        }
                    };
                    // Every historic canonical block is a known parent, so a forged child of an old
                    // block would pass the parent rules and its seal check would build an old
                    // epoch's cache: ignore it (an honest peer may announce a stale uncle).
                    if parent.is_some()
                        && header.number.saturating_add(BACKFILL_THRESHOLD) < head
                    {
                        debug!(target: "etc::network", peer = %peer_id, number = header.number, %hash, head, "announced block on an old canonical parent; ignoring");
                        return;
                    }
                    // An unknown parent leaves the height to the peer, so a block far from the head
                    // is forwarded without the seal check, but not without the body check: a
                    // swapped body would make the engine judge the genuine hash invalid for good.
                    if parent_result.is_ok() && parent.is_none() {
                        // Far ahead of the head, or deeper behind it than an uncle (stale).
                        let unsealed = if header.number
                            > head.saturating_add(BACKFILL_THRESHOLD + 1)
                        {
                            Some("far ahead")
                        } else if header.number < head.saturating_sub(MAX_UNCLE_DEPTH) {
                            Some("far behind")
                        } else {
                            None
                        };
                        if let Some(position) = unsealed {
                            match consensus
                                .validate_body_against_header(&msg.block.block.body, &header)
                            {
                                Ok(()) => {
                                    debug!(target: "etc::network", peer = %peer_id, number = header.number, %hash, head, position, "announced block with an unknown parent is outside the window; forwarding without a seal check");
                                    forward(
                                        &announcements,
                                        EtcBlockAnnouncement::Block {
                                            peer: peer_id,
                                            hash,
                                            block: msg.block.clone(),
                                        },
                                    );
                                }
                                Err(err) => {
                                    warn!(target: "etc::network", peer = %peer_id, %hash, %err, "peer sent a body that does not match its header; dropping the delivery");
                                    send_outcome(&events, peer_id, hash, Err(err.into()));
                                }
                            }
                            return;
                        }
                    }
                    // Parent rules, then the header rules (seal and required blocks), then the
                    // body.
                    let result = parent_result
                        .and_then(|()| consensus.validate_header(&header))
                        .and_then(|()| {
                            consensus.validate_body_against_header(&msg.block.block.body, &header)
                        });
                    let result = match result {
                        Ok(()) => {
                            trace!(target: "etc::network", peer = %peer_id, number = header.number, %hash, "valid block announcement");
                            forward(
                                &announcements,
                                EtcBlockAnnouncement::Block {
                                    peer: peer_id,
                                    hash,
                                    block: msg.block.clone(),
                                },
                            );
                            if parent.is_none() {
                                debug!(target: "etc::network", peer = %peer_id, number = header.number, %hash, "announced block has an unknown parent; not relayed");
                                return;
                            }
                            if !in_relay_window(header.number, head) {
                                debug!(target: "etc::network", peer = %peer_id, number = header.number, %hash, head, "announced block is outside the relay window; not relayed");
                                return;
                            }
                            // The peer's total difficulty is its claim: relay the one the parent
                            // gives, and nothing when the parent's is not known.
                            let td = match td_store.header_td_or_compute(header.parent_hash) {
                                Ok(Some(parent_td)) => parent_td.saturating_add(header.difficulty),
                                Ok(None) => {
                                    debug!(target: "etc::network", peer = %peer_id, number = header.number, %hash, "total difficulty of the parent is not known; not relayed");
                                    return;
                                }
                                Err(err) => {
                                    error!(target: "etc::network", %err, %hash, "failed to read the parent's total difficulty of an announced block");
                                    return;
                                }
                            };
                            let mut relayed = (*msg.block).clone();
                            relayed.td = U128::saturating_from(td);
                            Ok(BlockValidation::ValidHeader {
                                block: NewBlockMessage { hash, block: Arc::new(relayed) },
                            })
                        }
                        // 15 to 30 s ahead: seal and body checked, then the driver holds it until
                        // its time. Not relayed, and no outcome: the clock is not the peer's fault.
                        Err(ConsensusError::TimestampIsInFuture { timestamp, present_timestamp })
                            if timestamp
                                <= present_timestamp + MAX_QUEUED_FUTURE_BLOCK_TIME_SECONDS =>
                        {
                            match consensus.validate_header_ignoring_clock(&header).and_then(|()| {
                                consensus
                                    .validate_body_against_header(&msg.block.block.body, &header)
                            }) {
                                Ok(()) => {
                                    debug!(target: "etc::network", peer = %peer_id, number = header.number, %hash, "announced block is ahead of the clock; forwarded to be held");
                                    forward(
                                        &announcements,
                                        EtcBlockAnnouncement::Block {
                                            peer: peer_id,
                                            hash,
                                            block: msg.block.clone(),
                                        },
                                    );
                                    return;
                                }
                                Err(err) => {
                                    warn!(target: "etc::network", peer = %peer_id, %hash, %err, "peer sent an invalid block");
                                    drop_for_bad_seal(&disconnect, peer_id, &err);
                                    Err(err.into())
                                }
                            }
                        }
                        // More than 30 s ahead, or an uncle's ancestors not yet available: ignored.
                        Err(err) if Consensus::<Block>::is_transient_error(&*consensus, &err) => {
                            debug!(target: "etc::network", peer = %peer_id, %hash, %err, "ignoring block announcement");
                            return;
                        }
                        Err(err) => {
                            warn!(target: "etc::network", peer = %peer_id, %hash, %err, "peer sent an invalid block");
                            drop_for_bad_seal(&disconnect, peer_id, &err);
                            Err(err.into())
                        }
                    };
                    send_outcome(&events, peer_id, hash, result);
                });
            }
            NewBlockEvent::Hashes(hashes) => {
                forward(
                    &self.announcements,
                    EtcBlockAnnouncement::Hashes { peer: peer_id, hashes },
                );
            }
        }
    }

    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<BlockImportEvent<NewBlock<Block>>> {
        // `poll_recv` registers the waker, so an event from a blocking thread wakes the manager.
        match self.pending.poll_recv(cx) {
            Poll::Ready(Some(event)) => Poll::Ready(event),
            // `None` cannot happen while `self.events` is alive.
            Poll::Ready(None) | Poll::Pending => Poll::Pending,
        }
    }
}

/// Queues the outcome of the import of the block `hash` from `peer` for the network manager. A
/// full queue means the manager is behind and the outcome is dropped, neither relayed nor
/// penalised.
fn send_outcome(
    events: &EventSender,
    peer: PeerId,
    hash: B256,
    result: Result<BlockValidation<NewBlock<Block>>, BlockImportError>,
) {
    match events.try_send(BlockImportEvent::Outcome(BlockImportOutcome { peer, result })) {
        Ok(()) => {}
        Err(TrySendError::Full(_)) => {
            warn!(target: "etc::network", %hash, "block import outcome queue is full; dropping the outcome")
        }
        Err(TrySendError::Closed(_)) => {
            debug!(target: "etc::network", "network manager stopped; dropping block import outcome")
        }
    }
}

/// Hands an announcement to the driver. A driver that lags behind misses the oldest
/// announcements and logs it on its side; no subscriber means the driver has not started yet or
/// the node is shutting down.
fn forward(
    announcements: &broadcast::Sender<EtcBlockAnnouncement>,
    announcement: EtcBlockAnnouncement,
) {
    if announcements.send(announcement).is_err() {
        debug!(target: "etc::network", "no driver subscribed; dropping a block announcement");
    }
}

/// The `Hello` message of the node: the client version `--identity` sets, as Reth's
/// `NetworkArgs` builds it, offering [`ETH_VERSIONS`] only.
fn hello_message(peer_id: PeerId, identity: &str) -> HelloMessageWithProtocols {
    HelloMessage::builder(peer_id)
        .client_version(identity)
        .protocols(ETH_VERSIONS.map(Protocol::from))
        .build()
}

/// Builds the ETC network: `PoW` mode with the [`EtcBlockImport`] installed, `eth/66` to `eth/68`,
/// the ETC network id and DNS tree, and the real total difficulty in `Status` (through
/// [`EtcNetwork`]). The block import validates with the node's one `consensus`. Leaves the block
/// import's handles in `networks`.
pub async fn build_network<N, Pool>(
    ctx: &BuilderContext<N>,
    pool: Pool,
    consensus: Arc<EtcConsensus<EtcChainSpec>>,
    networks: &PowNetworks,
) -> eyre::Result<EtcNetwork<NetworkHandle<EtcNetworkPrimitives<Pool>>, N::Provider>>
where
    N: FullNodeTypes<Types: NodeTypes<ChainSpec = EtcChainSpec, Primitives = EthPrimitives>>,
    Pool:
        TransactionPool<Transaction: PoolTransaction<Consensus = TxTy<N::Types>>> + Unpin + 'static,
{
    let spec = ctx.chain_spec();
    let network_args = &ctx.config().network;
    let td = TdStore::new(ctx.provider().clone());
    // The receiver is dropped: the driver subscribes through `PowNetwork` once it starts.
    let (announcements, _) = broadcast::channel(ANNOUNCEMENT_CHANNEL_CAPACITY);
    let import = EtcBlockImport::new(
        consensus.clone(),
        ctx.provider().clone(),
        ctx.task_executor().clone(),
        announcements.clone(),
    );
    let events = import.events();
    let disconnect = import.disconnector();
    // Required blocks are not given to Reth's `RequiredBlockFilter`, which checks nothing on
    // `eth/66` to `eth/68`; see `docs/architecture/sync.md`, "Required blocks".
    let mut config = ctx
        .network_config_builder::<EtcNetworkPrimitives<Pool>>()?
        // `lookup_head` seeds the first `Status` with total difficulty zero. A head whose total
        // difficulty is not stored keeps the zero (no earlier `Status` to keep); the indexer
        // publishes the head once it has the value.
        .set_head(td.head_with_td(ctx.head()).unwrap_or_else(|| ctx.head()))
        // `Status` carries the network id, not the chain id; `--network-id` still overrides it.
        .network_id(network_args.network_id.or_else(|| Some(spec.network_id())))
        .with_pow()
        .block_import(Box::new(import));
    // Replaces the hello message `NetworkArgs` built (every `eth` version), keeping
    // `--identity`.
    let peer_id = config.get_peer_id();
    config = config.hello_message(hello_message(peer_id, &network_args.identity));
    // Reth only knows the DNS trees of the chains in `alloy-chains`; the disable flags stay in
    // effect.
    let discovery = &network_args.discovery;
    if !discovery.disable_discovery
        && !discovery.disable_dns_discovery
        && let Some(dns_network) = &spec.params.dns_network
    {
        config = config.dns_discovery(DnsDiscoveryConfig {
            bootstrap_dns_networks: Some(std::iter::once(dns_network.parse()?).collect()),
            ..Default::default()
        });
    }
    let mut config = ctx.build_network_config(config);
    pow_peers_config(&mut config.peers_config);
    let network = NetworkManager::builder(config).await?;
    let side = SideLookup::default();
    let handle = start_network(ctx, network, pool, side.clone());
    let peers = handle.clone();
    let _ = disconnect.set(Box::new(move |peer| {
        peers.disconnect_peer_with_reason(peer, DisconnectReason::UselessPeer)
    }));
    info!(target: "reth::cli", enode=%handle.local_node_record(), "P2P networking initialized (proof of work, eth/66-68)");
    networks.register(
        ctx.config().datadir().data_dir(),
        &PowNetwork::new(consensus, announcements, events, side),
    );
    Ok(EtcNetwork::new(handle, td))
}

/// Reth's `BuilderContext::start_network` with the by-hash requests for the engine's side blocks
/// answered first ([`SideBlockServer`]); the rest is the same, because Reth's version fixes the
/// request handler.
fn start_network<N, Pool>(
    ctx: &BuilderContext<N>,
    builder: reth_network::NetworkBuilder<(), (), EtcNetworkPrimitives<Pool>>,
    pool: Pool,
    side: SideLookup,
) -> NetworkHandle<EtcNetworkPrimitives<Pool>>
where
    N: FullNodeTypes<Types: NodeTypes<ChainSpec = EtcChainSpec, Primitives = EthPrimitives>>,
    Pool:
        TransactionPool<Transaction: PoolTransaction<Consensus = TxTy<N::Types>>> + Unpin + 'static,
{
    let args = &ctx.config().network;
    let (handle, mut network, txpool, ()) = builder
        .transactions_with_policy(
            pool.clone(),
            args.transactions_manager_config(),
            args.tx_propagation_policy,
        )
        .map_transactions(|transactions| match ctx.sender_recovery_cache() {
            Some(cache) => transactions.with_sender_recovery_cache(cache.clone()),
            None => transactions,
        })
        .split_with_handle();
    let (front_tx, front_rx) = mpsc::channel(ETH_REQUEST_CHANNEL_CAPACITY);
    let (inner_tx, inner_rx) = mpsc::channel(ETH_REQUEST_CHANNEL_CAPACITY);
    network.set_eth_request_handler(front_tx);
    let server = SideBlockServer::new(ctx.provider().clone(), side, front_rx, inner_tx);
    let eth = EthRequestHandler::new(ctx.provider().clone(), inner_rx)
        .with_blob_store(pool.blob_store());
    let executor = ctx.task_executor();
    executor.spawn_critical_blocking_task("p2p txpool", txpool);
    executor.spawn_critical_blocking_task("p2p eth request handler", eth);
    executor.spawn_critical_task("p2p side block server", server.run());

    let known_peers_file = args.persistent_peers_file(ctx.config().datadir().known_peers());
    executor.spawn_critical_with_graceful_shutdown_signal("p2p network task", |shutdown| {
        network.run_until_graceful_shutdown(shutdown, |network| {
            if let Some(peers_file) = known_peers_file {
                match network.write_peers_to_file(peers_file.as_path()) {
                    Ok(()) => {
                        info!(target: "reth::cli", ?peers_file, "Wrote network peers to file")
                    }
                    Err(err) => {
                        warn!(target: "reth::cli", %err, "Failed to write network peers to file")
                    }
                }
            }
        })
    });
    handle
}

/// Capacity of the queues of `eth` requests, Reth's.
const ETH_REQUEST_CHANNEL_CAPACITY: usize = 256;

/// What the `PoW` driver takes from the network component besides Reth's [`NetworkHandle`]: the
/// consensus the [`EtcBlockImport`] validates with, the announcements it accepts and its event
/// queue. [`build_network`] leaves them in [`PowNetworks`], where the driver reads them.
#[derive(Debug, Clone)]
pub struct PowNetwork {
    consensus: Arc<EtcConsensus<EtcChainSpec>>,
    announcements: broadcast::Sender<EtcBlockAnnouncement>,
    events: EventSender,
    side: SideLookup,
}

impl PowNetwork {
    /// Collects the handles of an [`EtcBlockImport`]: `announcements` and `events` are its
    /// channels and `consensus` the rules it validates with.
    pub const fn new(
        consensus: Arc<EtcConsensus<EtcChainSpec>>,
        announcements: broadcast::Sender<EtcBlockAnnouncement>,
        events: EventSender,
        side: SideLookup,
    ) -> Self {
        Self { consensus, announcements, events, side }
    }

    /// The slot the driver fills with its lookup of the engine's side blocks, which the request
    /// handler serves by hash.
    pub const fn side_blocks(&self) -> &SideLookup {
        &self.side
    }

    /// Returns the consensus rules the block import validates with.
    pub const fn consensus(&self) -> &Arc<EtcConsensus<EtcChainSpec>> {
        &self.consensus
    }

    /// Subscribes to the block announcements the [`EtcBlockImport`] accepts. A subscriber that
    /// lags behind by more than [`ANNOUNCEMENT_CHANNEL_CAPACITY`] announcements misses the
    /// oldest ones.
    pub fn subscribe_announcements(&self) -> broadcast::Receiver<EtcBlockAnnouncement> {
        self.announcements.subscribe()
    }

    /// Returns the event queue of the [`EtcBlockImport`], see [`EtcBlockImport::events`].
    pub fn block_import_events(&self) -> EventSender {
        self.events.clone()
    }
}

/// The slot where [`build_network`] leaves the [`PowNetwork`] of its node for the driver to
/// find, keyed by data directory (like `etc_sync::link::LinkRegistry`) to tell apart nodes that
/// share a process. Holds the consensus weakly: it holds the node's provider, and a stopped node
/// must release its database.
#[derive(Debug, Clone, Default)]
pub struct PowNetworks {
    nodes: Arc<std::sync::Mutex<HashMap<PathBuf, Registered>>>,
}

/// A [`PowNetwork`] as [`PowNetworks`] holds it.
#[derive(Debug)]
struct Registered {
    consensus: Weak<EtcConsensus<EtcChainSpec>>,
    announcements: broadcast::Sender<EtcBlockAnnouncement>,
    events: EventSender,
    side: SideLookup,
}

impl PowNetworks {
    /// Records the handles of the node whose data directory is `data_dir`, replacing those of an
    /// earlier build of it (a restart).
    fn register(&self, data_dir: &Path, network: &PowNetwork) {
        let entry = Registered {
            consensus: Arc::downgrade(&network.consensus),
            announcements: network.announcements.clone(),
            events: network.events.clone(),
            side: network.side.clone(),
        };
        let mut nodes = self.nodes.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        nodes.insert(data_dir.to_path_buf(), entry);
    }

    /// Returns the handles of the node whose data directory is `data_dir`, once its network
    /// component has been built and for as long as the node's consensus lives.
    pub fn for_node(&self, data_dir: &Path) -> Option<PowNetwork> {
        let nodes = self.nodes.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = nodes.get(data_dir)?;
        Some(PowNetwork {
            consensus: entry.consensus.upgrade()?,
            announcements: entry.announcements.clone(),
            events: entry.events.clone(),
            side: entry.side.clone(),
        })
    }
}

/// Sends `request` for block headers to `peer` alone (the fetch client asks any peer) and returns
/// what it answers. The request goes out when this is called; the returned future only waits.
pub fn request_headers<N: NetworkPrimitives>(
    network: &NetworkHandle<N>,
    peer: PeerId,
    request: GetBlockHeaders,
) -> impl Future<Output = Result<Vec<N::BlockHeader>, RequestError>> + Send + 'static {
    let (response, receiver) = oneshot::channel();
    network.send_request(peer, PeerRequest::GetBlockHeaders { request, response });
    async move {
        match receiver.await {
            Ok(Ok(headers)) => Ok(headers.0),
            Ok(Err(err)) => Err(err),
            Err(_) => Err(RequestError::ConnectionDropped),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::U256;
    use etc_consensus::test_utils::{test_consensus, valid_chain, SOURCES, STEADY_BLOCK_TIME};
    use etc_engine::test_utils::{chain, insert_canonical, test_store, TestFactory};
    use futures::task::noop_waker_ref;
    use reth_chainspec::EthChainSpec;
    use reth_network::types::BlockHashNumber;
    use std::assert_matches;
    use std::time::Duration;

    /// A [`PowNetwork`] with a fresh block import channel pair.
    fn network() -> (PowNetwork, mpsc::Receiver<BlockImportEvent<NewBlock<Block>>>) {
        let (announcements, _) = broadcast::channel(ANNOUNCEMENT_CHANNEL_CAPACITY);
        let (events, pending) = mpsc::channel(EVENT_CHANNEL_CAPACITY);
        (PowNetwork::new(test_consensus(), announcements, events, SideLookup::default()), pending)
    }

    #[test]
    fn hello_message_keeps_the_identity_and_offers_eth_66_to_68() {
        let peer = PeerId::random();
        let hello = hello_message(peer, "retc/v0.1.0/test");
        assert_eq!(hello.id, peer);
        assert_eq!(hello.client_version, "retc/v0.1.0/test");
        assert_eq!(hello.protocols, ETH_VERSIONS.map(Protocol::from).to_vec());
    }

    #[test]
    fn import_outcomes_reach_the_network_manager_queue() {
        let (network, mut pending) = network();
        let block = chain(None, &[100], 0).remove(0);
        let message = NewBlockMessage {
            hash: block.hash(),
            block: Arc::new(NewBlock {
                block: Block { header: block.clone_header(), body: Default::default() },
                td: U128::from(100),
            }),
        };
        let peer = PeerId::random();
        network
            .block_import_events()
            .try_send(BlockImportEvent::Outcome(BlockImportOutcome {
                peer,
                result: Ok(BlockValidation::ValidBlock { block: message }),
            }))
            .unwrap();
        let Ok(BlockImportEvent::Outcome(outcome)) = pending.try_recv() else {
            panic!("not an outcome")
        };
        assert_eq!(outcome.peer, peer);
        assert_matches!(
            outcome.result,
            Ok(BlockValidation::ValidBlock { block: NewBlockMessage { hash, .. } }) if hash == block.hash()
        );
    }

    /// The block import of a peer under test: hands on what its network manager received.
    #[derive(Debug)]
    struct Recorder(mpsc::UnboundedSender<NewBlockEvent<NewBlock<Block>>>);

    impl BlockImport<NewBlock<Block>> for Recorder {
        fn on_new_block(&mut self, _from: PeerId, event: NewBlockEvent<NewBlock<Block>>) {
            let _ = self.0.send(event);
        }

        fn poll(&mut self, _cx: &mut Context<'_>) -> Poll<BlockImportEvent<NewBlock<Block>>> {
            Poll::Pending
        }
    }

    /// Starts a `PoW` network manager on localhost offering `eth/66` to `eth/68`, without
    /// discovery, with `import` as its block import.
    async fn start_network(
        import: Box<dyn BlockImport<NewBlock<Block>>>,
    ) -> NetworkHandle<reth_network::EthNetworkPrimitives> {
        let local = std::net::SocketAddr::from(([127, 0, 0, 1], 0));
        let builder = reth_network::NetworkConfigBuilder::new(
            reth_network::config::rng_secret_key(),
            TaskExecutor::test(),
        );
        let peer_id = builder.get_peer_id();
        let config = builder
            .listener_addr(local)
            .discovery_addr(local)
            .disable_discovery()
            .hello_message(hello_message(peer_id, "retc/test"))
            .with_pow()
            .block_import(import)
            .build(reth_provider::test_utils::NoopProvider::default());
        let manager = NetworkManager::new(config).await.unwrap();
        let handle = manager.handle().clone();
        tokio::spawn(manager);
        handle
    }

    /// The node's own block: `Announcement(ValidHeader)` then `Announcement(ValidBlock)` on the
    /// block import queue reach every peer once, the full block about sqrt(peers) + 1 of them and
    /// the hash the rest. Reversed, every peer would get only the hash.
    #[tokio::test]
    async fn valid_header_then_valid_block_reach_peers_in_order() {
        use reth_network_api::{NetworkInfo, Peers};
        const PEERS: usize = 8;
        let (announcements, _) = broadcast::channel(ANNOUNCEMENT_CHANNEL_CAPACITY);
        let (factory, _store) = test_store();
        let import =
            EtcBlockImport::new(test_consensus(), factory, TaskExecutor::test(), announcements);
        let events = import.events();
        let node = start_network(Box::new(import)).await;

        let (received, mut recorded) = mpsc::unbounded_channel();
        let mut peers = Vec::new();
        for _ in 0..PEERS {
            let (tx, mut rx) = mpsc::unbounded_channel();
            let peer = start_network(Box::new(Recorder(tx))).await;
            let id = *peer.peer_id();
            let received = received.clone();
            tokio::spawn(async move {
                while let Some(event) = rx.recv().await {
                    let _ = received.send((id, event));
                }
            });
            node.add_peer(id, peer.local_addr());
            peers.push(peer);
        }
        tokio::time::timeout(Duration::from_secs(30), async {
            while node.num_connected_peers() < PEERS
                || peers.iter().any(|peer| peer.num_connected_peers() < 1)
            {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the peers did not connect");

        let block = chain(None, &[100], 0).remove(0);
        let message = NewBlockMessage {
            hash: block.hash(),
            block: Arc::new(NewBlock {
                block: Block { header: block.clone_header(), body: Default::default() },
                td: U128::from(100),
            }),
        };
        events
            .try_send(BlockImportEvent::Announcement(BlockValidation::ValidHeader {
                block: message.clone(),
            }))
            .unwrap();
        events
            .try_send(BlockImportEvent::Announcement(BlockValidation::ValidBlock {
                block: message,
            }))
            .unwrap();

        let mut full = HashMap::new();
        let mut hashes = HashMap::new();
        tokio::time::timeout(Duration::from_secs(30), async {
            while full.values().sum::<usize>() + hashes.values().sum::<usize>() < PEERS {
                let (peer, event) = recorded.recv().await.unwrap();
                match event {
                    NewBlockEvent::Block(msg) => {
                        assert_eq!(msg.hash, block.hash());
                        *full.entry(peer).or_insert(0) += 1;
                    }
                    NewBlockEvent::Hashes(msg) => {
                        let announced =
                            BlockHashNumber { hash: block.hash(), number: block.number };
                        assert_eq!(msg.0, vec![announced]);
                        *hashes.entry(peer).or_insert(0) += 1;
                    }
                }
            }
        })
        .await
        .expect("the announcements did not reach every peer");
        // Anything late would be a second message to a peer.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert!(recorded.try_recv().is_err(), "a peer got the block twice");

        let expected_full = (PEERS as f64).sqrt() as usize + 1;
        assert_eq!(full.len(), expected_full, "full blocks: {full:?}");
        assert_eq!(hashes.len(), PEERS - expected_full, "hashes: {hashes:?}");
        assert!(full.values().chain(hashes.values()).all(|&count| count == 1));
        assert!(full.keys().all(|peer| !hashes.contains_key(peer)));
    }

    #[tokio::test]
    async fn block_import_announces_valid_blocks_and_relays_them() {
        let (factory, store) = test_store();
        let consensus = test_consensus();
        let genesis = SealedHeader::seal_slow(consensus.chain_spec().genesis_header().clone());
        insert_canonical(&factory, std::slice::from_ref(&genesis));
        store.index_canonical(u64::MAX).unwrap();
        let (announcements, mut driver_side) = broadcast::channel(ANNOUNCEMENT_CHANNEL_CAPACITY);
        let mut import =
            EtcBlockImport::new(consensus.clone(), factory, TaskExecutor::test(), announcements);

        // A block on the known genesis with the right difficulty: header checked against the
        // parent, hence announced to the driver and relayed as a full block, with the total
        // difficulty of its parent plus its own (the peer claimed 1).
        let timestamp = genesis.timestamp + 13;
        let header = Header {
            parent_hash: genesis.hash(),
            number: 1,
            timestamp,
            difficulty: consensus.next_difficulty(&genesis, timestamp),
            gas_limit: genesis.gas_limit,
            ommers_hash: alloy_consensus::EMPTY_OMMER_ROOT_HASH,
            transactions_root: alloy_consensus::EMPTY_ROOT_HASH,
            ..Default::default()
        };
        let announced_header = header.clone();
        let block = Block { header, body: Default::default() };
        let hash = block.header.hash_slow();
        let peer = PeerId::random();
        let message =
            NewBlockMessage { hash, block: Arc::new(NewBlock { block, td: U128::from(1) }) };
        import.on_new_block(peer, NewBlockEvent::Block(message));

        let announced = tokio::time::timeout(Duration::from_secs(10), driver_side.recv())
            .await
            .unwrap()
            .unwrap();
        assert_matches!(
            announced,
            EtcBlockAnnouncement::Block { peer: p, hash: h, .. } if p == peer && h == hash
        );
        let outcome = loop {
            match import.poll(&mut Context::from_waker(noop_waker_ref())) {
                Poll::Ready(BlockImportEvent::Outcome(outcome)) => break outcome,
                Poll::Ready(BlockImportEvent::Announcement(_)) => panic!("unexpected event"),
                Poll::Pending => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        };
        assert_eq!(outcome.peer, peer);
        let Ok(BlockValidation::ValidHeader { block: relayed }) = outcome.result else {
            panic!("the block was not relayed");
        };
        assert_eq!(relayed.hash, hash);
        let expected = genesis.difficulty + consensus.next_difficulty(&genesis, timestamp);
        assert_eq!(relayed.block.td, U128::saturating_from(expected));
        assert_eq!(relayed.block.block.header, announced_header);

        // Hash announcements are forwarded as they are.
        import.on_new_block(
            peer,
            NewBlockEvent::Hashes(NewBlockHashes(vec![BlockHashNumber {
                hash: B256::repeat_byte(7),
                number: 2,
            }])),
        );
        assert_matches!(
            driver_side.try_recv(),
            Ok(EtcBlockAnnouncement::Hashes { peer: p, hashes }) if p == peer && hashes.0.len() == 1
        );
    }

    #[tokio::test]
    async fn a_body_that_does_not_match_its_header_is_rejected_before_relay() {
        let (factory, _store) = test_store();
        let consensus = test_consensus();
        let genesis = SealedHeader::seal_slow(consensus.chain_spec().genesis_header().clone());
        insert_canonical(&factory, std::slice::from_ref(&genesis));
        let (announcements, mut driver_side) = broadcast::channel(ANNOUNCEMENT_CHANNEL_CAPACITY);
        let mut import =
            EtcBlockImport::new(consensus.clone(), factory, TaskExecutor::test(), announcements);

        // A block on the genesis whose header claims a non-empty ommers root but whose body has
        // no ommers: the header and parent rules pass, the body check must reject it before it
        // reaches the driver, and the peer is penalised.
        let timestamp = genesis.timestamp + 13;
        let header = Header {
            parent_hash: genesis.hash(),
            number: 1,
            timestamp,
            difficulty: consensus.next_difficulty(&genesis, timestamp),
            gas_limit: genesis.gas_limit,
            ommers_hash: B256::repeat_byte(1),
            transactions_root: alloy_consensus::EMPTY_ROOT_HASH,
            ..Default::default()
        };
        let block = Block { header, body: Default::default() };
        let hash = block.header.hash_slow();
        let peer = PeerId::random();
        let message =
            NewBlockMessage { hash, block: Arc::new(NewBlock { block, td: U128::from(1) }) };
        import.on_new_block(peer, NewBlockEvent::Block(message));

        assert!(
            tokio::time::timeout(Duration::from_millis(100), driver_side.recv()).await.is_err(),
            "a body mismatch was forwarded to the driver"
        );
        let outcome = loop {
            match import.poll(&mut Context::from_waker(noop_waker_ref())) {
                Poll::Ready(BlockImportEvent::Outcome(outcome)) => break outcome,
                Poll::Ready(BlockImportEvent::Announcement(_)) => panic!("unexpected event"),
                Poll::Pending => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        };
        assert_eq!(outcome.peer, peer);
        assert!(outcome.result.is_err(), "a body mismatch was not rejected");
    }

    /// The `NewBlock` message of `block` as announced by a peer.
    fn new_block_message(block: Block) -> NewBlockMessage<NewBlock<Block>> {
        let hash = block.header.hash_slow();
        NewBlockMessage { hash, block: Arc::new(NewBlock { block, td: U128::from(1) }) }
    }

    /// The next outcome `import` reports to the network manager.
    async fn next_outcome(
        import: &mut EtcBlockImport<TestFactory>,
    ) -> BlockImportOutcome<NewBlock<Block>> {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                match import.poll(&mut Context::from_waker(noop_waker_ref())) {
                    Poll::Ready(BlockImportEvent::Outcome(outcome)) => break outcome,
                    Poll::Ready(BlockImportEvent::Announcement(_)) => panic!("unexpected event"),
                    Poll::Pending => tokio::time::sleep(Duration::from_millis(10)).await,
                }
            }
        })
        .await
        .expect("the block import reported no outcome")
    }

    #[tokio::test]
    async fn a_far_ahead_block_on_a_known_parent_is_rejected_not_forwarded() {
        let (factory, _store) = test_store();
        let consensus = test_consensus();
        let canonical = valid_chain(None, 20, STEADY_BLOCK_TIME, 0);
        insert_canonical(&factory, &canonical);
        let head = canonical.last().unwrap();
        let (announcements, mut driver_side) = broadcast::channel(ANNOUNCEMENT_CHANNEL_CAPACITY);
        let mut import =
            EtcBlockImport::new(consensus.clone(), factory, TaskExecutor::test(), announcements);

        // A child of the known head that claims a number 5000 above it: the peer chose the
        // height, so its seal must never be verified (it would build an epoch cache), and the
        // block must not reach the driver, which would send it to the engine.
        let timestamp = head.timestamp + STEADY_BLOCK_TIME;
        let header = Header {
            parent_hash: head.hash(),
            number: head.number + 5000,
            timestamp,
            difficulty: consensus.next_difficulty(head, timestamp),
            gas_limit: head.gas_limit,
            ommers_hash: alloy_consensus::EMPTY_OMMER_ROOT_HASH,
            transactions_root: alloy_consensus::EMPTY_ROOT_HASH,
            ..Default::default()
        };
        let peer = PeerId::random();
        import.on_new_block(
            peer,
            NewBlockEvent::Block(new_block_message(Block { header, body: Default::default() })),
        );

        let outcome = next_outcome(&mut import).await;
        assert_eq!(outcome.peer, peer);
        assert!(outcome.result.is_err(), "a far-ahead block on a known parent was not rejected");
        assert!(
            tokio::time::timeout(Duration::from_millis(100), driver_side.recv()).await.is_err(),
            "a far-ahead block on a known parent was forwarded to the driver"
        );
    }

    #[tokio::test]
    async fn a_far_behind_block_on_a_known_parent_is_validated_forwarded_and_not_relayed() {
        let (factory, store) = test_store();
        let consensus = test_consensus();
        let canonical = valid_chain(None, 20, STEADY_BLOCK_TIME, 0);
        insert_canonical(&factory, &canonical);
        store.index_canonical(u64::MAX).unwrap();
        let (announcements, mut driver_side) = broadcast::channel(ANNOUNCEMENT_CHANNEL_CAPACITY);
        let mut import =
            EtcBlockImport::new(consensus.clone(), factory, TaskExecutor::test(), announcements);
        let peer = PeerId::random();

        // A sibling of block 3 far behind the head (19) that follows the parent rules goes
        // through the normal validation path and is announced to the driver, which may want it
        // as a side block, but it is outside the relay window: no outcome, so no relay.
        let sibling = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 1).remove(0);
        assert_eq!(sibling.number, 3);
        let message =
            new_block_message(Block { header: sibling.clone_header(), body: Default::default() });
        import.on_new_block(peer, NewBlockEvent::Block(message));
        assert_matches!(
            tokio::time::timeout(Duration::from_secs(10), driver_side.recv()).await,
            Ok(Ok(EtcBlockAnnouncement::Block { hash, .. })) if hash == sibling.hash()
        );

        // The same far-behind sibling with a wrong difficulty is rejected and not forwarded. Its
        // outcome comes after nothing else, so the sibling above produced none.
        let mut header = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 2)
            .remove(0)
            .unseal();
        header.difficulty += alloy_primitives::U256::from(1);
        let message = new_block_message(Block { header, body: Default::default() });
        import.on_new_block(peer, NewBlockEvent::Block(message));
        let outcome = next_outcome(&mut import).await;
        assert!(outcome.result.is_err(), "a far-behind block with a bad difficulty was accepted");
        assert!(driver_side.try_recv().is_err(), "an invalid far-behind block was forwarded");
    }

    #[test]
    fn the_relay_window_is_seven_behind_the_head_and_thirty_two_ahead() {
        let head = 100;
        assert!(in_relay_window(head - 7, head));
        assert!(!in_relay_window(head - 8, head));
        assert!(in_relay_window(head, head));
        assert!(in_relay_window(head + 32, head));
        assert!(!in_relay_window(head + 33, head));
        // Near genesis, where `head - 7` would wrap.
        assert!(in_relay_window(0, 3));
        assert!(in_relay_window(0, 7));
        assert!(!in_relay_window(0, 8));
        assert!(in_relay_window(u64::MAX, u64::MAX));
    }

    #[tokio::test]
    async fn a_block_is_relayed_only_inside_the_relay_window_and_with_a_known_parent_td() {
        let (factory, store) = test_store();
        let consensus = test_consensus();
        let canonical = valid_chain(None, 20, STEADY_BLOCK_TIME, 0);
        insert_canonical(&factory, &canonical);
        store.index_canonical(u64::MAX).unwrap();
        let head = canonical.last().unwrap().number;
        let (announcements, mut driver_side) = broadcast::channel(ANNOUNCEMENT_CHANNEL_CAPACITY);
        let mut import =
            EtcBlockImport::new(consensus.clone(), factory, TaskExecutor::test(), announcements);
        let peer = PeerId::random();

        // A sibling at 8 blocks behind the head, then one at 7: both are valid and reach the
        // driver, but only the second is relayed. Each outcome is the next in the queue.
        for (distance, relayed) in [(8, false), (7, true)] {
            let parent = &canonical[(head - distance - 1) as usize];
            let message = child_message(parent, 1);
            let hash = message.hash;
            let number = message.block.block.header.number;
            assert_eq!(number, head - distance);
            import.on_new_block(peer, NewBlockEvent::Block(message));
            assert_matches!(
                tokio::time::timeout(Duration::from_secs(10), driver_side.recv()).await,
                Ok(Ok(EtcBlockAnnouncement::Block { hash: h, .. })) if h == hash
            );
            if relayed {
                let outcome = next_outcome(&mut import).await;
                assert_matches!(
                    outcome.result,
                    Ok(BlockValidation::ValidHeader { block: NewBlockMessage { hash: h, .. } })
                        if h == hash
                );
            }
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_matches!(
            import.poll(&mut Context::from_waker(noop_waker_ref())),
            Poll::Pending,
            "a block outside the relay window got an outcome"
        );

        // A child of the head is in the window, but the node has not indexed its parent's total
        // difficulty (a fresh store over the same chain has nothing): forwarded, not relayed.
        let (factory, _store) = test_store();
        insert_canonical(&factory, &canonical);
        let (announcements, mut driver_side) = broadcast::channel(ANNOUNCEMENT_CHANNEL_CAPACITY);
        let mut import =
            EtcBlockImport::new(consensus, factory, TaskExecutor::test(), announcements);
        let message = child_message(canonical.last().unwrap(), 3);
        let hash = message.hash;
        import.on_new_block(peer, NewBlockEvent::Block(message));
        assert_matches!(
            tokio::time::timeout(Duration::from_secs(10), driver_side.recv()).await,
            Ok(Ok(EtcBlockAnnouncement::Block { hash: h, .. })) if h == hash
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_matches!(
            import.poll(&mut Context::from_waker(noop_waker_ref())),
            Poll::Pending,
            "a block whose parent's total difficulty is unknown was relayed"
        );
    }

    /// A child of `parent` with the right difficulty, as a `NewBlock` message.
    fn child_message(parent: &SealedHeader, salt: u64) -> NewBlockMessage<NewBlock<Block>> {
        let child = valid_chain(Some(parent), 1, STEADY_BLOCK_TIME, salt).remove(0);
        new_block_message(Block { header: child.unseal(), body: Default::default() })
    }

    #[tokio::test]
    async fn a_block_on_an_old_canonical_parent_is_ignored_but_one_near_the_head_is_validated() {
        let (factory, store) = test_store();
        let consensus = test_consensus();
        // A chain more than `BACKFILL_THRESHOLD` + 10 blocks long: block 3 is far below
        // the head, block `head - 10` is not.
        let length = BACKFILL_THRESHOLD as usize + 20;
        let canonical = valid_chain(None, length, STEADY_BLOCK_TIME, 0);
        insert_canonical(&factory, &canonical);
        store.index_canonical(u64::MAX).unwrap();
        let head = canonical.last().unwrap().number;
        assert!(canonical[2].number + BACKFILL_THRESHOLD < head);
        let (announcements, mut driver_side) = broadcast::channel(ANNOUNCEMENT_CHANNEL_CAPACITY);
        let mut import =
            EtcBlockImport::new(consensus.clone(), factory, TaskExecutor::test(), announcements);
        let peer = PeerId::random();

        // A valid child of block 3: it would cost the seal check of a historic epoch. It gets no
        // outcome (the peer is not penalised) and no announcement.
        let old = child_message(&canonical[2], 1);
        let old_hash = old.hash;
        import.on_new_block(peer, NewBlockEvent::Block(old));

        // A child of a block 6 below the head is validated and announced. It is sent
        // after the old one, so its outcome shows that the old one produced nothing before it.
        let near_parent = &canonical[canonical.len() - 7];
        assert_eq!(near_parent.number + 6, head);
        let near = child_message(near_parent, 2);
        let near_hash = near.hash;
        import.on_new_block(peer, NewBlockEvent::Block(near));

        let outcome = next_outcome(&mut import).await;
        assert_eq!(outcome.peer, peer);
        assert_matches!(
            outcome.result,
            Ok(BlockValidation::ValidHeader { block: NewBlockMessage { hash, .. } }) if hash == near_hash
        );
        assert_matches!(
            driver_side.recv().await,
            Ok(EtcBlockAnnouncement::Block { hash, .. }) if hash == near_hash
        );

        // Nothing else arrives, whatever the blocking pool does with the ignored message.
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_matches!(
            import.poll(&mut Context::from_waker(noop_waker_ref())),
            Poll::Pending,
            "a block on an old canonical parent got an outcome",
        );
        assert!(
            driver_side.try_recv().is_err(),
            "a block on an old canonical parent {old_hash} was forwarded to the driver"
        );
    }
    /// A header more than an uncle depth below the head whose parent the provider does not find
    /// (a side block the engine may know) is forwarded without a seal check; its body has to
    /// match the header all the same, or the engine would judge the genuine hash invalid.
    #[tokio::test]
    async fn a_side_parent_body_mismatch_is_not_forwarded() {
        let (factory, _store) = test_store();
        let canonical = valid_chain(None, 20, STEADY_BLOCK_TIME, 0);
        insert_canonical(&factory, &canonical);
        let side = valid_chain(Some(&canonical[2]), 2, STEADY_BLOCK_TIME, 1);
        let mut header = side[1].clone_header();
        header.ommers_hash = B256::repeat_byte(42);
        let (announcements, mut driver_side) = broadcast::channel(ANNOUNCEMENT_CHANNEL_CAPACITY);
        let mut import =
            EtcBlockImport::new(test_consensus(), factory, TaskExecutor::test(), announcements);
        let block = Block { header, body: Default::default() };
        import.on_new_block(PeerId::random(), NewBlockEvent::Block(new_block_message(block)));
        assert!(
            tokio::time::timeout(Duration::from_millis(250), driver_side.recv()).await.is_err(),
            "mismatching body under a genuine hash can reach driver through side-parent shortcut"
        );
    }

    /// A child of the canonical head dated `ahead` seconds after the clock, on a known parent.
    fn future_child(
        consensus: &EtcConsensus<EtcChainSpec>,
        head: &SealedHeader,
        ahead: u64,
    ) -> NewBlockMessage<NewBlock<Block>> {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let timestamp = now + ahead;
        let header = Header {
            parent_hash: head.hash(),
            number: head.number + 1,
            timestamp,
            difficulty: consensus.next_difficulty(head, timestamp),
            gas_limit: head.gas_limit,
            ommers_hash: alloy_consensus::EMPTY_OMMER_ROOT_HASH,
            transactions_root: alloy_consensus::EMPTY_ROOT_HASH,
            ..Default::default()
        };
        new_block_message(Block { header, body: Default::default() })
    }

    #[tokio::test]
    async fn a_near_future_block_on_a_known_parent_is_forwarded_without_an_outcome() {
        let (factory, store) = test_store();
        let consensus = test_consensus();
        let canonical = valid_chain(None, 20, STEADY_BLOCK_TIME, 0);
        insert_canonical(&factory, &canonical);
        store.index_canonical(u64::MAX).unwrap();
        let (announcements, mut driver_side) = broadcast::channel(ANNOUNCEMENT_CHANNEL_CAPACITY);
        let mut import =
            EtcBlockImport::new(consensus.clone(), factory, TaskExecutor::test(), announcements);
        let message = future_child(&consensus, canonical.last().unwrap(), 20);
        let hash = message.hash;
        import.on_new_block(PeerId::random(), NewBlockEvent::Block(message));
        assert_matches!(
            tokio::time::timeout(Duration::from_secs(10), driver_side.recv()).await,
            Ok(Ok(EtcBlockAnnouncement::Block { hash: h, .. })) if h == hash
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_matches!(
            import.poll(&mut Context::from_waker(noop_waker_ref())),
            Poll::Pending,
            "a block ahead of the clock got an outcome"
        );
    }

    #[tokio::test]
    async fn a_near_future_block_with_a_bad_seal_is_penalised() {
        let (factory, store) = test_store();
        let consensus = Arc::new(
            EtcConsensus::with_required(
                etc_chainspec::MORDOR.clone(),
                etc_consensus::RequiredBlocks::none(),
            )
            .with_seal_policy(etc_consensus::SealCheckPolicy::Full),
        );
        let canonical = valid_chain(None, 20, STEADY_BLOCK_TIME, 0);
        insert_canonical(&factory, &canonical);
        store.index_canonical(u64::MAX).unwrap();
        let (announcements, mut driver_side) = broadcast::channel(ANNOUNCEMENT_CHANNEL_CAPACITY);
        let mut import =
            EtcBlockImport::new(consensus.clone(), factory, TaskExecutor::test(), announcements);
        let peer = PeerId::random();
        import.on_new_block(
            peer,
            NewBlockEvent::Block(future_child(&consensus, canonical.last().unwrap(), 20)),
        );
        let outcome = next_outcome(&mut import).await;
        assert_eq!(outcome.peer, peer);
        assert!(outcome.result.is_err(), "a bad seal ahead of the clock was not penalised");
        assert!(driver_side.try_recv().is_err(), "a bad seal ahead of the clock was forwarded");
    }

    #[tokio::test]
    async fn a_peer_that_sends_a_bad_seal_is_disconnected_and_one_with_another_fault_is_not() {
        let (factory, store) = test_store();
        let consensus = Arc::new(
            EtcConsensus::with_required(
                etc_chainspec::MORDOR.clone(),
                etc_consensus::RequiredBlocks::none(),
            )
            .with_seal_policy(etc_consensus::SealCheckPolicy::Full),
        );
        let canonical = valid_chain(None, 20, STEADY_BLOCK_TIME, 0);
        insert_canonical(&factory, &canonical);
        store.index_canonical(u64::MAX).unwrap();
        let (announcements, _driver_side) = broadcast::channel(ANNOUNCEMENT_CHANNEL_CAPACITY);
        let mut import =
            EtcBlockImport::new(consensus.clone(), factory, TaskExecutor::test(), announcements);
        let dropped = Arc::new(std::sync::Mutex::new(Vec::new()));
        let record = dropped.clone();
        let _ = import.disconnector().set(Box::new(move |peer| record.lock().unwrap().push(peer)));
        let (sealed, difficulty, peer) = (PeerId::random(), PeerId::random(), PeerId::random());

        // Ahead of the clock or not, a seal that does not verify costs the peer its connection.
        for ahead in [0, 20] {
            let message = future_child(&consensus, canonical.last().unwrap(), ahead);
            import.on_new_block(sealed, NewBlockEvent::Block(message));
            assert!(next_outcome(&mut import).await.result.is_err());
        }
        assert_eq!(*dropped.lock().unwrap(), [sealed, sealed]);

        // A wrong difficulty is penalised only.
        let mut message = future_child(&consensus, canonical.last().unwrap(), 0);
        let mut block = (*message.block).clone();
        block.block.header.difficulty += alloy_primitives::U256::from(1);
        message = new_block_message(block.block);
        import.on_new_block(difficulty, NewBlockEvent::Block(message));
        assert!(next_outcome(&mut import).await.result.is_err());
        // A block over thirty seconds ahead is ignored, whatever its seal.
        let message = future_child(&consensus, canonical.last().unwrap(), 60);
        import.on_new_block(peer, NewBlockEvent::Block(message));
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_eq!(*dropped.lock().unwrap(), [sealed, sealed]);
    }

    #[tokio::test]
    async fn a_block_over_thirty_seconds_ahead_is_neither_forwarded_nor_penalised() {
        let (factory, store) = test_store();
        let consensus = test_consensus();
        let canonical = valid_chain(None, 20, STEADY_BLOCK_TIME, 0);
        insert_canonical(&factory, &canonical);
        store.index_canonical(u64::MAX).unwrap();
        let (announcements, mut driver_side) = broadcast::channel(ANNOUNCEMENT_CHANNEL_CAPACITY);
        let mut import =
            EtcBlockImport::new(consensus.clone(), factory, TaskExecutor::test(), announcements);
        import.on_new_block(
            PeerId::random(),
            NewBlockEvent::Block(future_child(&consensus, canonical.last().unwrap(), 40)),
        );
        tokio::time::sleep(Duration::from_millis(300)).await;
        assert_matches!(
            import.poll(&mut Context::from_waker(noop_waker_ref())),
            Poll::Pending,
            "a block 40 s ahead got an outcome"
        );
        assert!(driver_side.try_recv().is_err(), "a block 40 s ahead was forwarded");
    }

    // ---- required blocks ----------------------------------------------------------------

    /// A canonical chain of 4 blocks (0 to 3) in a database, an announced child of block 3 (so at
    /// number 4, with a known parent, inside the window) and a block import validating with
    /// `consensus`.
    fn edge_with(
        consensus: Arc<EtcConsensus<EtcChainSpec>>,
        child: impl FnOnce(&[SealedHeader]) -> Block,
    ) -> (
        EtcBlockImport<TestFactory>,
        broadcast::Receiver<EtcBlockAnnouncement>,
        NewBlockMessage<NewBlock<Block>>,
    ) {
        let (factory, store) = test_store();
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        insert_canonical(&factory, &canonical);
        store.index_canonical(u64::MAX).unwrap();
        let block = child(&canonical);
        let (announcements, driver_side) = broadcast::channel(ANNOUNCEMENT_CHANNEL_CAPACITY);
        let import = EtcBlockImport::new(consensus, factory, TaskExecutor::test(), announcements);
        (import, driver_side, new_block_message(block))
    }

    #[tokio::test]
    async fn required_blocks_a_block_at_a_required_number_is_rejected_at_the_network_edge() {
        // Every source: a `NewBlock` with a known parent whose number is required to have another
        // hash fails `validate_header` in the block import: the manager penalises the peer and
        // nothing is forwarded or relayed. The same block is forwarded when nothing requires it.
        let child_of = |canonical: &[SealedHeader], salt: u64| {
            let child = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, salt).remove(0);
            Block { header: child.unseal(), body: Default::default() }
        };
        let genuine = |canonical: &[SealedHeader]| child_of(canonical, 0);
        let required_elsewhere = {
            let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
            child_of(&canonical, 5).header.hash_slow()
        };

        for source in SOURCES {
            let consensus = source.consensus(&[(4, required_elsewhere)]);
            let (mut import, mut driver_side, message) = edge_with(consensus, genuine);
            let (hash, peer) = (message.hash, PeerId::random());
            assert_ne!(hash, required_elsewhere);
            import.on_new_block(peer, NewBlockEvent::Block(message));
            let outcome = next_outcome(&mut import).await;
            assert_eq!(outcome.peer, peer);
            match outcome.result {
                Err(BlockImportError::Consensus(err)) => assert_eq!(
                    err.to_string(),
                    format!("block 4 must have hash {required_elsewhere}, got {hash}"),
                    "{source:?}"
                ),
                other => panic!("{source:?}: not a consensus error: {other:?}"),
            }
            assert!(
                tokio::time::timeout(Duration::from_millis(100), driver_side.recv())
                    .await
                    .is_err(),
                "{source:?}: the block was forwarded to the driver"
            );
        }

        // Nothing requires number 4: the same block is announced to the driver and relayed.
        let peer = PeerId::random();
        let (mut import, mut driver_side, message) = edge_with(test_consensus(), genuine);
        let hash = message.hash;
        import.on_new_block(peer, NewBlockEvent::Block(message));
        let outcome = next_outcome(&mut import).await;
        assert_matches!(
            outcome.result,
            Ok(BlockValidation::ValidHeader { block: NewBlockMessage { hash: h, .. } }) if h == hash
        );
        assert_matches!(
            driver_side.recv().await,
            Ok(EtcBlockAnnouncement::Block { hash: h, .. }) if h == hash
        );
    }

    #[tokio::test]
    async fn required_blocks_are_not_checked_on_blocks_the_edge_forwards_unsealed() {
        // Every source: a block with an unknown parent far below the head is forwarded to the
        // driver without `validate_header` after its body is checked; the driver's `precheck`
        // refuses it there and the consensus rule backs that up (`required_blocks_a_live_block_*`).
        let (factory, _store) = test_store();
        let canonical = valid_chain(None, 20, STEADY_BLOCK_TIME, 0);
        insert_canonical(&factory, &canonical);
        let header = Header {
            number: 5,
            parent_hash: B256::repeat_byte(9),
            ommers_hash: alloy_consensus::EMPTY_OMMER_ROOT_HASH,
            transactions_root: alloy_consensus::EMPTY_ROOT_HASH,
            difficulty: U256::from(1),
            ..Default::default()
        };
        let block = Block { header, body: Default::default() };
        for source in SOURCES {
            let message = new_block_message(block.clone());
            let hash = message.hash;
            let consensus = source.consensus(&[(5, B256::repeat_byte(0x55))]);
            let (announcements, mut driver_side) =
                broadcast::channel(ANNOUNCEMENT_CHANNEL_CAPACITY);
            let mut import = EtcBlockImport::new(
                consensus,
                factory.clone(),
                TaskExecutor::test(),
                announcements,
            );

            import.on_new_block(PeerId::random(), NewBlockEvent::Block(message));

            assert_matches!(
                    tokio::time::timeout(Duration::from_secs(10), driver_side.recv()).await,
                    Ok(Ok(EtcBlockAnnouncement::Block { hash: h, .. })) if h == hash,
                    "{source:?}",
                );
            // No outcome: the peer is neither penalised nor is the block relayed.
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert_matches!(
                import.poll(&mut Context::from_waker(noop_waker_ref())),
                Poll::Pending,
                "{source:?}",
            );
        }
    }

    #[test]
    fn required_blocks_an_eth68_status_has_no_head_number_for_reths_required_block_filter() {
        // Reth's `RequiredBlockFilter` takes the peer's head number from the `eth/66` to `eth/68`
        // status, which carries none (`latest_block` is `None`, so 0), and skips every required
        // number above 0. That is why `retc` does not give the required blocks to Reth's filter
        // (`EtcNetworkBuilder`): the driver's own peer checks hold a peer to them.
        use alloy_eips::eip2124::{ForkHash, ForkId};
        use reth_eth_wire::{Status, StatusMessage, UnifiedStatus};
        for version in [EthVersion::Eth66, EthVersion::Eth67, EthVersion::Eth68] {
            let legacy = Status {
                version,
                chain: alloy_chains::Chain::from_id(61),
                total_difficulty: U256::from(1_000_000),
                blockhash: B256::repeat_byte(1),
                genesis: B256::repeat_byte(2),
                forkid: ForkId { hash: ForkHash([0; 4]), next: 0 },
            };
            let status = UnifiedStatus::from_message(StatusMessage::Legacy(legacy));
            assert_eq!(status.latest_block, None, "{version:?}");
            assert_eq!(status.latest_block.unwrap_or(0), 0, "{version:?}");
            assert_eq!(status.total_difficulty, Some(U256::from(1_000_000)), "{version:?}");
        }
        assert_eq!(ETH_VERSIONS, [EthVersion::Eth66, EthVersion::Eth67, EthVersion::Eth68]);
    }
}
