//! The in-process proof-of-work driver.
//!
//! Ethereum Classic has no consensus layer, so this task plays it: it computes and compares total
//! difficulty, filters what reaches Reth's engine tree and calls `new_payload` and
//! `fork_choice_updated` itself. It follows the tip, catches up to far heads in verified chunks
//! handed to the engine's backfill (`chain` module, `crate::backfill`) and never names a safe or
//! finalized block. MESS (ECBP-1100) is not implemented.
//!
//! Concurrency rules: nothing blocks the loop (database writes, body hashing and seal checks go
//! to the blocking pool; an event costs a fixed number of point reads); one task per independent
//! unit of work (`spawn_work`, through `TaskExecutor`); no lock across an `.await` and every
//! `select!` branch cancel-safe; channels bounded and never awaited when full; every network wait
//! has a timeout.
//!
//! Design: `docs/architecture/sync.md`.

use crate::link::{DriverEnd, LocalChain, Verdict, CHUNK, MAX_FORK_DEPTH};
use crate::local::{LocalInput, LocalOutcome};
use crate::report::{self, SyncViewTx};
use alloy_consensus::Header;
use alloy_primitives::{B256, U256};
use alloy_rpc_types_engine::{ForkchoiceState, PayloadStatusEnum};
use etc_chainspec::EtcChainSpec;
use etc_consensus::{EtcConsensus, RequiredBlocks};
use etc_engine::{td::TdStore, td_table, EtcPayloadTypes};
use etc_network::{EtcBlockAnnouncement, EtcNetwork, EtcNetworkPrimitives, PowNetworks};
use futures::StreamExt;
use reth_consensus::{Consensus, HeaderValidator};
use reth_engine_primitives::{ConsensusEngineEvent, ConsensusEngineHandle};
use reth_ethereum_primitives::{Block, EthPrimitives};
use reth_network::{import::BlockImportEvent, types::NewBlock, NetworkHandle, NetworkSyncUpdater};
use reth_network_api::{
    events::{NetworkPeersEvents, PeerEventStream},
    BlockDownloaderProvider, NetworkInfo,
};
use reth_network_p2p::{BlockClient, FullBlockClient};
use reth_node_api::{FullNodeComponents, FullNodeTypes, NodeTypes};
use reth_node_builder::{rpc::RethRpcAddOns, FullNode};
use reth_primitives_traits::{SealedBlock, SealedHeader};
use reth_provider::{
    BlockHashReader, BlockNumReader, CanonStateSubscriptions, DatabaseProviderFactory,
    HeaderProvider, ProviderError, ProviderResult, StageCheckpointReader,
};
use reth_stages_types::StageId;
use reth_tasks::{shutdown::GracefulShutdown, TaskExecutor};
use std::{
    future::Future,
    pin::{pin, Pin},
    sync::Arc,
    task::{Context, Poll},
    time::Duration,
};
use tokio::{
    sync::{
        broadcast::{self, error::{RecvError, TryRecvError}},
        mpsc,
        oneshot,
    },
    time::{Instant, Interval, MissedTickBehavior},
};
use tokio_util::task::AbortOnDropHandle;
use tracing::{debug, error, info, trace, warn};

mod catch_up;
use catch_up::SyncState;
mod chain;
use chain::{ChainProbe, ClientProbe, NetProbe};
mod condemned;
use condemned::Condemned;
mod live;
use live::LiveState;
mod origin;
pub use origin::Origin;
mod peers;
use peers::{FetchState, PeerState};
mod rivals;
mod stale;
use stale::StaleCheckpoint;

/// What the driver reads of the node's provider: headers, hashes, numbers and the database
/// factory the total-difficulty store opens. Every such provider is one (blanket impl).
pub trait ChainProvider:
    DatabaseProviderFactory
    + HeaderProvider<Header = Header>
    + BlockHashReader
    + BlockNumReader
    + Clone
    + Send
    + Sync
    + 'static
{
}

impl<P> ChainProvider for P where
    P: DatabaseProviderFactory
        + HeaderProvider<Header = Header>
        + BlockHashReader
        + BlockNumReader
        + Clone
        + Send
        + Sync
        + 'static
{
}

/// A [`ChainProvider`] that also reads the stage checkpoints, as the sync and the report do.
pub trait SyncProvider: ChainProvider + StageCheckpointReader {}

impl<P: ChainProvider + StageCheckpointReader> SyncProvider for P {}

/// How often the driver re-evaluates the best peer, re-sends the catch-up forkchoice update
/// while the engine answers `SYNCING`, and checks whether a keep-alive update is due.
const TICK: Duration = Duration::from_secs(5);

/// Longest time between two forkchoice updates: Reth's `ConsensusLayerHealthEvents` warns about a
/// missing consensus client when none arrived for 120 seconds. UPSTREAM SHIM
/// (`docs/UPSTREAM_SHIMS.md`, item 8, "Skip `ConsensusLayerHealthEvents` when no Paris fork is
/// configured"); remove when the launcher stops it without a Paris fork.
const KEEPALIVE: Duration = Duration::from_mins(1);

/// Longest wait for a header, a block or a batch of ancestors from the network. The fetch
/// client retries with other peers until then; a block no peer serves is dropped afterwards.
const FETCH_TIMEOUT: Duration = Duration::from_secs(30);

/// The interval that paces the driver's ticks ([`TICK`]). `Delay`, not the default `Burst`: a
/// handler that outlasts a tick must not make the missed ticks run [`Driver::on_tick`] several
/// times back to back. The first tick is immediate.
fn tick_interval() -> Interval {
    let mut tick = tokio::time::interval(TICK);
    tick.set_missed_tick_behavior(MissedTickBehavior::Delay);
    tick
}

/// The forkchoice state the driver sends for `head`: proof of work has no finality, so the safe
/// and finalized hashes are always zero, so a heavier chain wins however deep it forks.
pub const fn forkchoice_state(head: B256) -> ForkchoiceState {
    ForkchoiceState {
        head_block_hash: head,
        safe_block_hash: B256::ZERO,
        finalized_block_hash: B256::ZERO,
    }
}

/// Returns whether a block with `candidate` total difficulty and number replaces the head with
/// `head`'s: the heavier chain wins; on equal total difficulty the lower block number wins,
/// and the local head stays on a full tie.
pub fn is_better_head(candidate: (U256, u64), head: (U256, u64)) -> bool {
    candidate.0 > head.0 || (candidate.0 == head.0 && candidate.1 < head.1)
}

/// What a test may change about the driver [`spawn_with`] starts. [`Default`] is what a node runs.
#[derive(Debug, Clone)]
pub struct DriverConfig {
    /// Headers a far sync moves at a time ([`CHUNK`]); never below `min_chunk` (1,026), so that a
    /// chunk's tip is far enough to start a backfill. Tests lower it.
    pub chunk: u64,
    /// How far below the local head a far chain may fork ([`MAX_FORK_DEPTH`]); never below the
    /// verify depth (90,000). Tests lower it with a small chunk.
    pub max_fork_depth: u64,
    /// The built-in blocks (checkpoint, ladder, pins) whose headers below need no seal check.
    /// Empty unless the checkpoint is in force, and never holds an operator's block.
    pub trusted: RequiredBlocks,
}

impl Default for DriverConfig {
    fn default() -> Self {
        Self { chunk: CHUNK, max_fork_depth: MAX_FORK_DEPTH, trusted: RequiredBlocks::none() }
    }
}

/// Spawns the driver task and the total-difficulty indexer, for `NodeBuilder::on_node_started`.
/// `networks` is the slot of the node's `EtcNode`; `link` is the driver end of the link whose
/// other end the node's backfill was given; `local` is the input of the node's own blocks.
pub fn spawn_with<N, AO>(
    node: FullNode<N, AO>,
    networks: &PowNetworks,
    link: DriverEnd,
    local: Option<LocalInput>,
    config: DriverConfig,
) -> eyre::Result<()>
where
    N: FullNodeComponents<
        Types: NodeTypes<
            Payload = EtcPayloadTypes,
            ChainSpec = EtcChainSpec,
            Primitives = EthPrimitives,
        >,
        Network = EtcNetwork<
            NetworkHandle<EtcNetworkPrimitives<<N as FullNodeComponents>::Pool>>,
            <N as FullNodeTypes>::Provider,
        >,
    >,
    AO: RethRpcAddOns<N>,
{
    let pow = networks.for_node(node.data_dir.data_dir()).ok_or_else(|| {
        eyre::eyre!("the network component of this node left no handles for the driver")
    })?;
    let network = node.network.handle().clone();
    // The link must hold the consensus's required blocks, and the backfill compares a chunk with
    // the local head as the driver sees it, the blocks the engine holds in memory included. A
    // refusal fails the launch, before any task of Retc is spawned.
    attach(&link, pow.consensus(), &node.provider)?;
    // The local chain against the required blocks, the set the node's consensus enforces: an
    // error in the log, nothing else.
    log_local_chain_audit(&node.provider, pow.consensus().required_blocks());
    // The indexer reports the head it reached with its stored total difficulty; publish it through
    // Reth's handle, since there is nothing to rewrite.
    let status = network.clone();
    td_table::spawn_indexer(
        &node.task_executor,
        TdStore::new(node.provider.clone()),
        node.provider.subscribe_to_canonical_state(),
        move |head| status.update_status(head),
    );
    // The blocks the engine condemns, heard by a task of its own (`condemned`).
    let condemned =
        Condemned::listen(&node.task_executor, node.add_ons_handle.engine_events.new_listener());
    let engine = node.add_ons_handle.beacon_engine_handle.clone();
    let provider = node.provider.clone();
    let gossip = network.clone();
    let executor = node.task_executor.clone();
    // What the node prints about its sync: a task of its own that reads the driver's view, the
    // checkpoints and the engine's events; it never blocks the driver, which only publishes the
    // view (`crate::report`).
    let view = local.as_ref().map_or_else(SyncViewTx::default, |local| local.view().clone());
    // The engine's executed blocks, which RPC serves when Reth's provider does not see them.
    if let Some(recent) = local.as_ref().map(|local| local.recent_blocks().clone()) {
        let lookup = recent.clone();
        pow.side_blocks().set(move |hash| lookup.get(hash));
        let mut events = node.add_ons_handle.engine_events.new_listener();
        node.task_executor.spawn_task(async move {
            while let Some(event) = events.next().await {
                if let ConsensusEngineEvent::CanonicalBlockAdded(block, _)
                | ConsensusEngineEvent::ForkBlockAdded(block, _) = event
                {
                    recent.insert(block.recovered_block);
                }
            }
        });
    }
    report::spawn(
        &node.task_executor,
        report::Reporter {
            provider: node.provider.clone(),
            network: network.clone(),
            view: view.subscribe(),
        },
        node.add_ons_handle.engine_events.new_listener(),
        node.provider.subscribe_to_canonical_state(),
    );
    node.task_executor.spawn_critical_with_graceful_shutdown_signal(
        "etc-pow-driver",
        |shutdown| async move {
            let mut shutdown = pin!(shutdown);
            // The client comes from this process's network manager, not a peer, so it has no
            // timeout; race it against shutdown so a node that stops before the manager starts does
            // not wait.
            let client = tokio::select! {
                guard = &mut shutdown => {
                    drop(guard);
                    return;
                }
                client = network.fetch_client() => client,
            };
            let Ok(client) = client else {
                error!(target: "etc::driver", "network manager stopped before the PoW driver started");
                return;
            };
            let mut driver = Driver::new(
                engine,
                provider,
                pow.consensus().clone(),
                client,
                pow.block_import_events(),
                executor,
                link,
            )
            .with_probe(Arc::new(NetProbe { net: network.clone() }))
            .with_view(view)
            .with_condemned(condemned)
            .with_caught_up(move || {
                // Reth takes no transaction gossip while it is initially syncing.
                if gossip.is_initially_syncing() {
                    gossip.update_sync_state(reth_network::SyncState::Idle);
                }
            });
            if let Some(local) = local {
                driver = driver.with_local(local);
            }
            driver.sync.set_chunk(config.chunk);
            driver.sync.set_max_fork_depth(config.max_fork_depth);
            driver.sync.set_trusted(config.trusted);
            driver
                .run(pow.subscribe_announcements(), network.peer_events(), shutdown.as_mut())
                .await
        },
    );
    Ok(())
}

/// Checks that `link` holds the required blocks of `consensus` and registers the local chain in
/// it, read through `provider`. Either failing is wiring that is wrong, so it is an error: a
/// link made over another set, or with a local chain registered already.
fn attach<P>(
    link: &DriverEnd,
    consensus: &EtcConsensus<EtcChainSpec>,
    provider: &P,
) -> eyre::Result<()>
where
    P: ChainProvider,
{
    if link.required() != *consensus.required_blocks() {
        eyre::bail!("the link between the driver and the backfill holds other required blocks");
    }
    let chain = ProviderChain { provider: provider.clone(), td: TdStore::new(provider.clone()) };
    link.register_local_chain(Arc::new(chain))?;
    Ok(())
}

/// The driver state. `P` is the node's provider, `C` the block fetch client of the network.
pub(crate) struct Driver<P, C: BlockClient> {
    engine: ConsensusEngineHandle<EtcPayloadTypes>,
    provider: P,
    td: TdStore<P>,
    consensus: Arc<EtcConsensus<EtcChainSpec>>,
    client: C,
    blocks: FullBlockClient<C>,
    /// The rules the downloader of ancestors applies to the headers it receives, behind a
    /// [`live::WindowRules`] gate ([`Self::ancestors_client`]): [`Self::consensus`] in
    /// production.
    download_consensus: Arc<dyn Consensus<Block>>,
    /// The block import's queue to the network manager: import outcomes and the announcements of
    /// the node's own blocks.
    events: mpsc::Sender<BlockImportEvent<NewBlock<Block>>>,
    /// What the driver shares with the engine's backfill, see [`crate::link`].
    link: DriverEnd,
    /// The rules every header of a chunk is validated with before the chunk is named to the
    /// engine ([`chain`]): the node's consensus, which applies its seal check policy; tests inject
    /// their own.
    seals: Arc<dyn HeaderValidator<Header>>,
    /// How the claimant is asked for the header of its chain at the chunk's target
    /// ([`chain::ChainProbe`]): the network in production, the block client in tests.
    probe: Arc<dyn ChainProbe>,
    /// What the driver knows of its peers, see [`peers::PeerState`].
    peer_state: PeerState,
    /// What the live import path keeps between ticks, see [`live::LiveState`].
    live: LiveState,
    /// The quotas of the fetches of announced blocks, see [`peers::FetchState`].
    fetch_state: FetchState,
    /// What the sync cycle keeps, see [`catch_up::SyncState`].
    sync: SyncState,
    /// Whether the operator was told that the built-in checkpoint is old, see [`stale`].
    stale: StaleCheckpoint,
    /// What the driver publishes for the reporter ([`crate::report`]): peers, the best claim, the
    /// sync target, and, written by the resolution's task, the progress of its walk. In memory.
    view: SyncViewTx,
    /// The input of the node's own blocks ([`crate::local`]), on every node; `None` only in tests.
    local: Option<LocalInput>,
    /// The blocks the engine judged invalid in themselves, see [`condemned::Condemned`]: empty
    /// until [`Self::with_condemned`] gives it the engine's record.
    condemned: Condemned,
    /// Tells the network the node has caught up, which lets it take transaction gossip
    /// ([`Self::note_caught_up`]); a no-op until [`Self::with_caught_up`].
    caught_up: Box<dyn Fn() + Send + Sync>,
    last_forkchoice: Instant,
    /// The node's task executor: every network wait is spawned on it ([`spawn_work`]) and every
    /// blocking closure runs on its blocking pool ([`blocking`]).
    executor: TaskExecutor,
}

impl<P, C> Driver<P, C>
where
    P: SyncProvider,
    C: BlockClient<Block = Block> + 'static,
{
    /// Creates a driver that drives `engine`, reads and stores total difficulty through
    /// `provider`, fetches blocks with `client`, validates them with `consensus` and reports
    /// imports on `events`, the block import's queue. Network and blocking work run on `executor`.
    pub(crate) fn new(
        engine: ConsensusEngineHandle<EtcPayloadTypes>,
        provider: P,
        consensus: Arc<EtcConsensus<EtcChainSpec>>,
        client: C,
        events: mpsc::Sender<BlockImportEvent<NewBlock<Block>>>,
        executor: TaskExecutor,
        link: DriverEnd,
    ) -> Self {
        let (seals, download_consensus) = Self::rules_of(&consensus);
        let probe: Arc<dyn ChainProbe> = Arc::new(ClientProbe(client.clone()));
        Self {
            engine,
            td: TdStore::new(provider.clone()),
            provider,
            blocks: FullBlockClient::new(client.clone(), consensus.clone()),
            download_consensus,
            consensus,
            client,
            events,
            link,
            seals,
            probe,
            peer_state: PeerState::new(),
            live: LiveState::new(),
            fetch_state: FetchState::new(),
            sync: SyncState::new(),
            stale: StaleCheckpoint::default(),
            view: SyncViewTx::default(),
            local: None,
            condemned: Condemned::default(),
            caught_up: Box::new(|| {}),
            last_forkchoice: Instant::now(),
            executor,
        }
    }

    /// Makes the driver read the blocks the engine condemned from `condemned`.
    #[must_use]
    fn with_condemned(mut self, condemned: Condemned) -> Self {
        self.condemned = condemned;
        self
    }

    /// Makes the driver call `caught_up` while no peer claims more work than the local head.
    #[must_use]
    fn with_caught_up(mut self, caught_up: impl Fn() + Send + Sync + 'static) -> Self {
        self.caught_up = Box::new(caught_up);
        self
    }

    /// Makes the driver publish its view on `view`, which the reporter reads.
    #[must_use]
    pub(crate) fn with_view(mut self, view: SyncViewTx) -> Self {
        self.view = view;
        self
    }

    /// Makes the driver import the node's own blocks from `local`.
    #[must_use]
    pub(crate) fn with_local(mut self, local: LocalInput) -> Self {
        self.local = Some(local);
        self
    }

    /// Counts what became of a block from `origin` when it is the node's own.
    fn record_local(&self, origin: Origin, outcome: LocalOutcome) {
        if origin == Origin::Local
            && let Some(local) = &self.local
        {
            local.record(outcome);
        }
    }

    /// The rules the driver derives from its `consensus`: the validator of a chunk's seals and the
    /// rules of the ancestor fetch, which omit the required blocks (Reth's `validate_header_range`
    /// would discard a whole batch for one; `import_connected` judges the block instead).
    fn rules_of(
        consensus: &Arc<EtcConsensus<EtcChainSpec>>,
    ) -> (Arc<dyn HeaderValidator<Header>>, Arc<dyn Consensus<Block>>) {
        (consensus.clone(), Arc::new(consensus.without_required_blocks()))
    }

    /// The required blocks: the set of the node's consensus ([`EtcConsensus::required_blocks`]),
    /// which the link is made over and `spawn_with` refuses another. The driver, its walks and the
    /// engine's backfill hold every chain, block and peer to it.
    fn required(&self) -> RequiredBlocks {
        self.link.required()
    }

    /// Replaces the probe the chunk's target is asked with ([`chain::ChainProbe`]).
    #[must_use]
    pub(crate) fn with_probe(mut self, probe: Arc<dyn ChainProbe>) -> Self {
        self.probe = probe;
        self
    }

    /// Runs until the node shuts down or the network stops. Shutdown races the whole of
    /// [`Self::step`]; dropping it is safe because the selects are cancel-safe and a handler awaits
    /// only the engine and `blocking` calls. `self` drops on return, which aborts the `Work` tasks.
    pub(crate) async fn run(
        mut self,
        mut announcements: broadcast::Receiver<EtcBlockAnnouncement>,
        mut peer_events: PeerEventStream,
        mut shutdown: Pin<&mut GracefulShutdown>,
    ) {
        info!(target: "etc::driver", "PoW driver started");
        let mut tick = tick_interval();
        let mut verdicts = self.link.subscribe();
        let guard = 'running: {
            // Restating the head starts the keep-alive clock; it waits for the engine,
            // which can be busy at startup, so it races shutdown like every handler.
            tokio::select! {
                guard = &mut shutdown => break 'running Some(guard),
                () = self.restate_head() => {}
            }
            loop {
                tokio::select! {
                    guard = &mut shutdown => break 'running Some(guard),
                    running = self.step(&mut announcements, &mut peer_events, &mut verdicts, &mut tick) => {
                        if !running {
                            break 'running None;
                        }
                    }
                }
            }
        };
        info!(target: "etc::driver", shutdown = guard.is_some(), "PoW driver stopped");
        // Dropping the guard tells the task manager that the driver finished shutting down.
        drop(guard);
    }

    /// Sends the forkchoice update for the local head, which restarts the keep-alive clock.
    async fn restate_head(&mut self) {
        if let Ok(head) = self.local_head() {
            self.send_forkchoice(head.hash()).await;
        }
    }

    /// Waits for the next event and handles it. Returns `false` once the network or the block
    /// import has stopped, which ends the driver. Every select branch is cancel-safe; a lagged
    /// announcement receiver is logged and the driver goes on, as peers announce their head again.
    async fn step(
        &mut self,
        announcements: &mut broadcast::Receiver<EtcBlockAnnouncement>,
        peer_events: &mut PeerEventStream,
        verdicts: &mut broadcast::Receiver<Verdict>,
        tick: &mut Interval,
    ) -> bool {
        // Verdicts come first, whatever else is ready: one is sent before the backfill tells the
        // engine it finished, and the target must be given up before the tick re-sends its update
        // (`Self::on_verdict`). Draining them before the select makes that order certain.
        loop {
            match verdicts.try_recv() {
                Ok(verdict) => self.on_verdict(verdict).await,
                Err(TryRecvError::Lagged(missed)) => self.on_verdicts_missed(missed),
                Err(TryRecvError::Empty | TryRecvError::Closed) => break,
            }
        }
        tokio::select! {
            verdict = verdicts.recv() => match verdict {
                Ok(verdict) => self.on_verdict(verdict).await,
                Err(RecvError::Lagged(missed)) => self.on_verdicts_missed(missed),
                // The link lives as long as the driver, which holds it.
                Err(RecvError::Closed) => {}
            },
            event = peer_events.next() => match event {
                Some(event) => self.on_peer_event(event).await,
                None => {
                    debug!(target: "etc::driver", "network stopped");
                    return false;
                }
            },
            announcement = announcements.recv() => match announcement {
                Ok(announcement) => self.on_announcement(announcement).await,
                Err(RecvError::Lagged(missed)) => {
                    warn!(target: "etc::driver", missed, "driver fell behind; missed block announcements")
                }
                Err(RecvError::Closed) => {
                    debug!(target: "etc::driver", "block import stopped");
                    return false;
                }
            },
            Some(fetched) = self.fetch_state.next_fetched() => self.on_fetched(fetched).await,
            Some(resolved) = self.sync.next_resolved() => self.on_resolved(resolved).await,
            Some(checked) = self.peer_state.next_checked() => self.on_checked(checked).await,
            // A closed or absent input disables the branch; it never stops the driver.
            Some(block) = next_local(&mut self.local) => self.import_local(block).await,
            _ = tick.tick() => self.on_tick().await,
        }
        true
    }

    /// Gives up a stalled sync target ([`catch_up::SYNC_TARGET_STALL`]), catches up with the best
    /// peer, imports the held future blocks that are due, retries deferred and postponed blocks
    /// and keeps the consensus-layer health check quiet.
    pub(crate) async fn on_tick(&mut self) {
        let now = Instant::now();
        self.peer_state.prune_cooldowns(now);
        self.expire_stalled_target();
        // A run in progress ends with the tree pruned (`LiveState::inserted`).
        if self.link.is_active() {
            self.live.forget_inserted();
        }
        self.catch_up().await;
        self.retry_future().await;
        self.reconsider_deferred().await;
        self.retry_postponed().await;
        if self.last_forkchoice.elapsed() >= KEEPALIVE
            && let Ok(head) = self.local_head()
        {
            self.send_forkchoice(head.hash()).await;
        }
        self.publish_view();
    }

    /// Sends the forkchoice update for `head` (zero safe and finalized hashes). `None` means the
    /// engine is gone or failed, which was logged.
    async fn send_forkchoice(&mut self, head: B256) -> Option<PayloadStatusEnum> {
        self.last_forkchoice = Instant::now();
        match self.engine.fork_choice_updated(forkchoice_state(head), None).await {
            Ok(updated) => {
                trace!(target: "etc::driver", %head, status = %updated.payload_status.status, "forkchoice updated");
                let status = updated.payload_status.status;
                if status == PayloadStatusEnum::Valid {
                    self.name_the_chunk_again(head).await;
                }
                Some(status)
            }
            Err(err) => {
                error!(target: "etc::driver", %err, %head, "forkchoice update failed");
                None
            }
        }
    }

    /// Whether the engine holds the block with `hash`: canonical through the
    /// provider, or inserted in this process. Not whether its total difficulty is stored: the TD
    /// table outlives the engine's side blocks (restart, backfill).
    fn has_block(&self, hash: B256) -> ProviderResult<bool> {
        engine_holds(self.live.was_inserted(&hash), &self.provider, hash)
    }

    /// The canonical head.
    fn local_head(&self) -> ProviderResult<SealedHeader> {
        local_head_of(&self.provider)
    }

    /// Stores `td` as the total difficulty of the block with `hash` on the executor's blocking
    /// pool.
    /// `Ok(false)` means the blocking task failed, which was logged: the step must not go on.
    async fn store_td(&self, hash: B256, td: U256) -> ProviderResult<bool> {
        let store = self.td.clone();
        match blocking(&self.executor, move || store.insert(hash, td)).await {
            Some(stored) => stored.map(|()| true),
            None => Ok(false),
        }
    }

    /// The canonical head with its total difficulty, `None` while the indexer has not reached the
    /// head's parent (after a backfill).
    fn local_head_td(&self) -> ProviderResult<(SealedHeader, Option<U256>)> {
        let head = self.local_head()?;
        let td = self.td.header_td_or_compute(head.hash())?;
        Ok((head, td))
    }
}

/// The next block from `local`, `None` when there is no input or its producers are gone.
async fn next_local(local: &mut Option<LocalInput>) -> Option<SealedBlock<Block>> {
    match local {
        Some(local) => local.recv().await,
        None => None,
    }
}

/// A required block at or below the local head for which the local chain has another hash.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct LocalMismatch {
    /// The required number.
    number: u64,
    /// The hash required there.
    required: B256,
    /// The hash of the local canonical block there.
    found: B256,
}

/// Compares the local canonical chain with the required blocks at or below the highest header the
/// database has: the best block, or the Headers checkpoint when higher (headers an interrupted
/// backfill sub-chunk wrote above `Finish`). Returns mismatches, lowest first.
fn audit_local_chain<P>(
    provider: &P,
    required: &RequiredBlocks,
) -> ProviderResult<Vec<LocalMismatch>>
where
    P: BlockHashReader + BlockNumReader + StageCheckpointReader,
{
    if required.is_empty() {
        return Ok(Vec::new());
    }
    let headers = provider
        .get_stage_checkpoint(StageId::Headers)?
        .map_or(0, |checkpoint| checkpoint.block_number);
    let head = provider.best_block_number()?.max(headers);
    let mut found = Vec::new();
    for block in required.up_to(head) {
        match provider.block_hash(block.number)? {
            Some(hash) if hash != block.hash => {
                found.push(LocalMismatch { number: block.number, required: block.hash, found: hash });
            }
            _ => {}
        }
    }
    Ok(found)
}

/// Runs [`audit_local_chain`] at startup and logs every mismatch as an error. It neither exits nor
/// unwinds: that is the operator's decision, and a heavier chain that holds the required block is
/// still adopted.
fn log_local_chain_audit<P>(provider: &P, required: &RequiredBlocks)
where
    P: BlockHashReader + BlockNumReader + StageCheckpointReader,
{
    match audit_local_chain(provider, required) {
        Ok(mismatches) => {
            for LocalMismatch { number, required, found } in mismatches {
                error!(target: "etc::driver", number, %required, %found, "the database is on a chain that does not hold a required block: block {number} is {found}, the required block is {required} (required by the chain's pins, by the checkpoint built into this release, or by --required-block-hashes). The node does not exit and does not unwind: the operator must decide (rewind the node below block {number}, use a datadir of the right chain, fix the --required-block-hashes pair if it is the one that is wrong, or, if the built-in checkpoint is the one that is wrong for this chain, start with --etc.no-checkpoint or RETC_NO_CHECKPOINT=1; the chain's pins stay either way). A heavier chain that holds the required block is still adopted");
            }
        }
        Err(err) => {
            error!(target: "etc::driver", %err, "failed to compare the local chain with the required blocks");
        }
    }
}

/// The local chain as the driver reads it, which the backfill compares a chunk with
/// ([`LocalChain`]): the provider is the node's `BlockchainProvider`, whose best block is the
/// engine's canonical head, in-memory blocks included.
struct ProviderChain<P> {
    provider: P,
    td: TdStore<P>,
}

impl<P> std::fmt::Debug for ProviderChain<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProviderChain").finish_non_exhaustive()
    }
}

impl<P> LocalChain for ProviderChain<P>
where
    P: ChainProvider,
{
    fn head_td(&self) -> ProviderResult<(SealedHeader, Option<U256>)> {
        let head = local_head_of(&self.provider)?;
        let td = self.td.header_td_or_compute(head.hash())?;
        Ok((head, td))
    }
}

/// The one answer of [`Driver::has_block`], also taken by the ancestor fetch on a snapshot of the
/// inserted hashes: `inserted` (the engine answered `VALID` for `hash` here) or the provider has
/// the header.
fn engine_holds<P: HeaderProvider<Header = Header>>(
    inserted: bool,
    provider: &P,
    hash: B256,
) -> ProviderResult<bool> {
    Ok(inserted || provider.header(hash)?.is_some())
}

/// The canonical head of `provider`.
fn local_head_of<P>(provider: &P) -> ProviderResult<SealedHeader>
where
    P: HeaderProvider<Header = Header> + BlockNumReader,
{
    let number = head_number(provider)?;
    provider.sealed_header(number)?.ok_or(ProviderError::HeaderNotFound(number.into()))
}

/// The head's number: the engine's, or the database's last block when the engine's is stale (a
/// backfill unwound the chain below it and its header is gone).
pub fn head_number<P: HeaderProvider + BlockNumReader>(provider: &P) -> ProviderResult<u64> {
    let best = provider.best_block_number()?;
    if provider.header_by_number(best)?.is_some() {
        return Ok(best);
    }
    provider.last_block_number()
}

/// Runs `f` on `executor`'s blocking pool, off the async thread, and waits for it. `None` means
/// the task panicked or was cancelled, which was logged; the caller treats its step as failed.
async fn blocking<T: Send + 'static>(
    executor: &TaskExecutor,
    f: impl FnOnce() -> T + Send + 'static,
) -> Option<T> {
    match executor.spawn_blocking(f).await {
        Ok(value) => Some(value),
        Err(err) => {
            error!(target: "etc::driver", %err, "blocking task failed");
            None
        }
    }
}

/// The result of work spawned with [`spawn_work`]: a future of the output of a task of its own.
/// Dropping it aborts the task, so work nobody waits for any more stops at its next await point.
struct Work<T> {
    /// The task, which aborts it on drop (a task that finished already ignores the abort).
    _task: AbortOnDropHandle<()>,
    /// Where the task sends its output.
    rx: oneshot::Receiver<T>,
}

impl<T> Future for Work<T> {
    /// The task's output; `None` when the task panicked or was stopped before it produced one.
    type Output = Option<T>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        // Both fields are `Unpin`, so no pin projection is needed.
        Pin::new(&mut self.rx).poll(cx).map(Result::ok)
    }
}

/// Spawns `fut` as its own task on `executor` and returns a future of its output (`None` when the
/// task panicked or the runtime is shutting down); dropping the future aborts the task. The task
/// runs whether or not the caller polls, so a download is not held up while the loop awaits.
fn spawn_work<T: Send + 'static>(
    executor: &TaskExecutor,
    fut: impl Future<Output = T> + Send + 'static,
) -> Work<T> {
    let (tx, rx) = oneshot::channel();
    let task = executor.spawn_task(async move {
        let _ = tx.send(fut.await);
    });
    Work { _task: AbortOnDropHandle::new(task), rx }
}

#[cfg(test)]
impl<P, C> Driver<P, C>
where
    P: SyncProvider,
    C: BlockClient<Block = Block> + 'static,
{
    /// Makes the driver validate with `consensus`, whatever it was built with: its consensus, the
    /// validator of its chunks' seals, the rules of its fetches and the required blocks of its
    /// link, all derived from it as [`Self::new`] derives them.
    pub(crate) fn use_consensus(&mut self, consensus: Arc<EtcConsensus<EtcChainSpec>>) {
        let (seals, download_consensus) = Self::rules_of(&consensus);
        self.link.replace_required(consensus.required_blocks().clone());
        self.seals = seals;
        self.download_consensus = download_consensus;
        self.consensus = consensus;
    }

    /// Drains [`FetchState::fetches`] and [`SyncState::resolutions`] until both are empty, handling
    /// what they produce as the loop does, which may start more of either. For tests, which call
    /// the handlers directly.
    async fn settle(&mut self) {
        loop {
            tokio::select! {
                Some(fetched) = self.fetch_state.next_fetched() => self.on_fetched(fetched).await,
                Some(resolved) = self.sync.next_resolved() => self.on_resolved(resolved).await,
                Some(checked) = self.peer_state.next_checked() => self.on_checked(checked).await,
                else => break,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::link::{is_far, unix_now, Chunk, VerdictKind};
    use alloy_consensus::BlockHeader;
    use alloy_eips::BlockNumHash;
    use alloy_primitives::map::B256Set;
    use alloy_primitives::U128;
    use etc_consensus::uncles::MAX_UNCLE_DEPTH;
    use reth_consensus::ConsensusError;
    use reth_network::{
        import::{BlockImportError, BlockValidation},
        types::BlockHashNumber,
    };
    use reth_network_api::events::PeerEvent;
    use reth_network_p2p::{
        download::DownloadClient,
        headers::client::{HeadersClient, HeadersRequest},
        priority::Priority,
    };
    use tokio::time::timeout;
    use super::catch_up::{
        Descent, Proof, ResolveOutcome, Resolved, Resolver, SyncProgress, SyncRequest, SyncTarget,
        Weighing, DEEP_WALK_COOLDOWN, STALLED_COOLDOWN, SYNC_TARGET_STALL, UNAVAILABLE_COOLDOWN,
        UNWIND_REFUSED_COOLDOWN, WALK_MIN_RATE, WALK_RATE_WINDOW, WALK_STALL,
    };
    use crate::link::FORK_VERIFY_DEPTH;
    use super::chain::{AimedHeaders, Far, ProbeFault, Unpenalised};
    use super::condemned::Walk;
    use super::live::{
        window_contains, FetchOutcome, InvalidBlock, RejectReason, WindowRules, INVALID_CAPACITY,
        MAX_ANCESTORS, MAX_DEFERRED_ATTEMPTS, MAX_POSTPONED_PER_PEER, MAX_POSTPONE_RETRIES,
    };
    use super::peers::{
        check_required_blocks, CheckFault, Checked, FetchKind, Fetched, PeerChecks, PeerCooldowns,
        PeerHead, CHECK_QUICK_TRIES, CHECK_RETRY, CHECK_SLOW_RETRY, CHECK_TIMEOUT,
        MAX_ANCESTOR_FETCHES, PEER_COOLDOWN, PEER_COOLDOWN_CAPACITY,
    };
    // The comparison of a chunk's tip with the other claimants (`super::rivals`), over a harness
    // of its own (`driver/tests/rivals.rs`).
    mod rivals;
    use crate::{
        link::pair,
        test_utils::{total_difficulty, FAST_BLOCK_TIME},
    };
    use alloy_consensus::{proofs::calculate_ommers_root, EMPTY_OMMER_ROOT_HASH, EMPTY_ROOT_HASH};
    use alloy_primitives::Address;
    use alloy_eips::BlockHashOrNumber;
    use alloy_rpc_types_engine::PayloadStatus;
    use etc_consensus::{
        difficulty::{calculate_difficulty, DifficultyParams},
        AncestorLookup, EtcConsensusError, SealCheckPolicy,
    };
    use etc_consensus::test_utils::{
        test_consensus, valid_chain, Source, SOURCES, STEADY_BLOCK_TIME,
    };
    use etc_engine::test_utils::{insert_canonical, test_store, TestFactory, TestStore};
    use reth_engine_primitives::{BeaconEngineMessage, OnForkChoiceUpdated};
    use reth_ethereum_primitives::BlockBody;
    use reth_network::import::BlockImportOutcome;
    use reth_network::types::{Capabilities, EthVersion, NewBlockHashes, UnifiedStatus};
    use reth_network_api::events::SessionInfo;
    use reth_network_p2p::{
        bodies::client::BodiesClient,
        error::RequestError,
        headers::client::HeadersFut,
        test_utils::TestFullBlockClient,
    };
    use reth_network_peers::{PeerId, WithPeerId};
    use reth_provider::{DBProvider, StageCheckpointWriter};
    use reth_stages_api::PipelineTarget;
    use reth_stages_types::StageCheckpoint;
    use futures::{future::BoxFuture, FutureExt};
    use std::assert_matches;
    use std::{
        fmt,
        ops::RangeInclusive,
        slice,
        sync::{
            atomic::{AtomicBool, AtomicUsize, Ordering},
            Mutex,
        },
    };
    use tokio::sync::mpsc::UnboundedReceiver;
    use tokio_stream::wrappers::UnboundedReceiverStream;

    /// What the mocked engine received: payload hashes in order and every forkchoice state.
    #[derive(Debug, Default)]
    struct Recorded {
        payloads: Vec<B256>,
        forkchoices: Vec<ForkchoiceState>,
        /// The hashes the engine answers `SYNCING` to a forkchoice update for. A test takes one
        /// out to let a sync go on, as the pipeline does when it reaches its target.
        syncing: B256Set,
        /// Forkchoice updates for these hashes get this answer, `None` being a failed call. Takes
        /// precedence over `syncing`.
        answered: std::collections::HashMap<B256, Option<PayloadStatusEnum>>,
        /// New payloads for these hashes get this answer. Takes precedence over `invalid`.
        payload_answers: std::collections::HashMap<B256, PayloadStatusEnum>,
    }

    /// An engine that accepts every payload except those in `invalid` or answered otherwise in
    /// `payload_answers`, reports forkchoice updates for hashes in `syncing` as `SYNCING` and all
    /// others valid, and records what it received.
    fn mock_engine(
        invalid: B256Set,
        syncing: B256Set,
    ) -> (ConsensusEngineHandle<EtcPayloadTypes>, Arc<Mutex<Recorded>>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let recorded = Arc::new(Mutex::new(Recorded { syncing, ..Default::default() }));
        tokio::spawn(serve_engine(rx, invalid, recorded.clone()));
        (ConsensusEngineHandle::new(tx), recorded)
    }

    async fn serve_engine(
        mut messages: UnboundedReceiver<BeaconEngineMessage<EtcPayloadTypes>>,
        invalid: B256Set,
        recorded: Arc<Mutex<Recorded>>,
    ) {
        while let Some(message) = messages.recv().await {
            match message {
                BeaconEngineMessage::NewPayload { payload, tx, .. } => {
                    let hash = payload.block.hash();
                    let mut recorded = recorded.lock().unwrap();
                    recorded.payloads.push(hash);
                    let status = if let Some(answer) = recorded.payload_answers.get(&hash) {
                        PayloadStatus::from_status(answer.clone())
                    } else if invalid.contains(&hash) {
                        PayloadStatus::from_status(PayloadStatusEnum::Invalid {
                            validation_error: "bad block".to_string(),
                        })
                    } else {
                        PayloadStatus::new(PayloadStatusEnum::Valid, Some(hash))
                    };
                    tx.send(Ok(status)).unwrap();
                }
                BeaconEngineMessage::ForkchoiceUpdated { state, tx, .. } => {
                    let mut recorded = recorded.lock().unwrap();
                    recorded.forkchoices.push(state);
                    let status = if let Some(answer) = recorded.answered.get(&state.head_block_hash)
                    {
                        let Some(answer) = answer.clone() else { continue };
                        answer
                    } else if recorded.syncing.contains(&state.head_block_hash) {
                        PayloadStatusEnum::Syncing
                    } else {
                        PayloadStatusEnum::Valid
                    };
                    tx.send(Ok(OnForkChoiceUpdated::valid(PayloadStatus::from_status(status))))
                        .unwrap();
                }
                BeaconEngineMessage::RethNewPayload { .. } => {
                    unreachable!("not sent by the driver")
                }
            }
        }
    }

    /// A progress snapshot with only the best block at `best`, as when no pipeline stage has a
    /// checkpoint.
    fn progress_at(best: u64) -> SyncProgress {
        SyncProgress { best, ..Default::default() }
    }

    /// A driver under test with what the mocked engine recorded and the block import's outcome
    /// queue.
    type TestDriver<C = TestFullBlockClient> =
        (Driver<TestFactory, C>, Arc<Mutex<Recorded>>, Outcomes);

    /// The block import's queue as the tests read it: a peer's block gets outcomes only, so an
    /// announcement there is a failure.
    struct Outcomes(mpsc::Receiver<BlockImportEvent<NewBlock<Block>>>);

    impl Outcomes {
        fn try_recv(
            &mut self,
        ) -> Result<BlockImportOutcome<NewBlock<Block>>, mpsc::error::TryRecvError> {
            self.0.try_recv().map(|event| match event {
                BlockImportEvent::Outcome(outcome) => outcome,
                BlockImportEvent::Announcement(_) => panic!("unexpected announcement"),
            })
        }
    }

    /// A driver over a fresh database with `canonical` indexed, serving blocks from `client`,
    /// which also serves the canonical chain like a peer would.
    fn driver(
        canonical: &[SealedHeader],
        client: &TestFullBlockClient,
        invalid: B256Set,
    ) -> TestDriver {
        driver_indexed(canonical, u64::MAX, client, invalid)
    }

    /// Like [`driver`], with only the first `indexed` canonical blocks' total difficulties
    /// stored, as after a backfill the indexer has not caught up with.
    fn driver_indexed(
        canonical: &[SealedHeader],
        indexed: u64,
        client: &TestFullBlockClient,
        invalid: B256Set,
    ) -> TestDriver {
        for header in canonical {
            client.insert(header.clone(), BlockBody::default());
        }
        driver_over(canonical, indexed, client.clone(), invalid, B256Set::default())
    }

    /// Like [`driver_indexed`] for any `client`, which has to serve the canonical chain itself.
    fn driver_over<C: BlockClient<Block = Block> + 'static>(
        canonical: &[SealedHeader],
        indexed: u64,
        client: C,
        invalid: B256Set,
        syncing: B256Set,
    ) -> TestDriver<C> {
        driver_over_with(test_consensus(), canonical, indexed, client, invalid, syncing)
    }

    /// Like [`driver_over`], built with `consensus`.
    fn driver_over_with<C: BlockClient<Block = Block> + 'static>(
        consensus: Arc<EtcConsensus<EtcChainSpec>>,
        canonical: &[SealedHeader],
        indexed: u64,
        client: C,
        invalid: B256Set,
        syncing: B256Set,
    ) -> TestDriver<C> {
        let (factory, store) = test_store();
        insert_canonical(&factory, canonical);
        store.index_canonical(indexed).unwrap();
        let (engine, recorded) = mock_engine(invalid, syncing);
        let (outcomes, pending) = mpsc::channel(64);
        let link = pair(consensus.required_blocks().clone()).0;
        let mut driver =
            Driver::new(engine, factory, consensus, client, outcomes, TaskExecutor::test(), link);
        // The incumbent keeps a full tie between other authors unless a test tosses the coin.
        *driver.live.coin_mut() = Box::new(|| false);
        (driver, recorded, Outcomes(pending))
    }

    /// A [`TestFullBlockClient`] that answers a request for the header of a withheld hash with
    /// no header, as a peer that does not have it; the test client panics on unknown hashes.
    #[derive(Clone, Debug, Default)]
    struct PartialClient {
        client: TestFullBlockClient,
        withheld: B256Set,
    }

    impl DownloadClient for PartialClient {
        fn report_bad_message(&self, peer_id: PeerId) {
            self.client.report_bad_message(peer_id)
        }

        fn num_connected_peers(&self) -> usize {
            self.client.num_connected_peers()
        }
    }

    impl HeadersClient for PartialClient {
        type Header = Header;
        type Output = <TestFullBlockClient as HeadersClient>::Output;

        fn get_headers_with_priority(
            &self,
            request: HeadersRequest,
            priority: Priority,
        ) -> Self::Output {
            if let BlockHashOrNumber::Hash(hash) = request.start
                && self.withheld.contains(&hash)
            {
                return futures::future::ready(Ok(WithPeerId::new(PeerId::random(), vec![])));
            }
            self.client.get_headers_with_priority(request, priority)
        }
    }

    impl BodiesClient for PartialClient {
        type Body = BlockBody;
        type Output = <TestFullBlockClient as BodiesClient>::Output;

        fn get_block_bodies_with_priority_and_range_hint(
            &self,
            hashes: Vec<B256>,
            priority: Priority,
            range_hint: Option<RangeInclusive<u64>>,
        ) -> Self::Output {
            self.client.get_block_bodies_with_priority_and_range_hint(hashes, priority, range_hint)
        }
    }

    impl BlockClient for PartialClient {
        type Block = Block;
    }

    /// A [`TestFullBlockClient`] whose peers never answer a request for the header of a stalled
    /// hash, as peers that are slow to serve it: the request waits for [`FETCH_TIMEOUT`].
    #[derive(Clone, Debug, Default)]
    struct StallingClient {
        client: TestFullBlockClient,
        stalled: B256Set,
    }

    impl DownloadClient for StallingClient {
        fn report_bad_message(&self, peer_id: PeerId) {
            self.client.report_bad_message(peer_id)
        }

        fn num_connected_peers(&self) -> usize {
            self.client.num_connected_peers()
        }
    }

    impl HeadersClient for StallingClient {
        type Header = Header;
        type Output = HeadersFut;

        fn get_headers_with_priority(
            &self,
            request: HeadersRequest,
            priority: Priority,
        ) -> Self::Output {
            if let BlockHashOrNumber::Hash(hash) = request.start
                && self.stalled.contains(&hash)
            {
                return Box::pin(futures::future::pending());
            }
            Box::pin(self.client.get_headers_with_priority(request, priority))
        }
    }

    impl BodiesClient for StallingClient {
        type Body = BlockBody;
        type Output = <TestFullBlockClient as BodiesClient>::Output;

        fn get_block_bodies_with_priority_and_range_hint(
            &self,
            hashes: Vec<B256>,
            priority: Priority,
            range_hint: Option<RangeInclusive<u64>>,
        ) -> Self::Output {
            self.client.get_block_bodies_with_priority_and_range_hint(hashes, priority, range_hint)
        }
    }

    impl BlockClient for StallingClient {
        type Block = Block;
    }

    /// How long the peers of [`ScriptedClient`], [`DelayedClient`] and [`MisledClient`] take to
    /// answer, on the paused clock. The walk's header downloader asks again for ever on a bad
    /// response; an instant answer would loop without the paused clock ever moving.
    const ANSWER_TIME: Duration = Duration::from_secs(1);

    /// A headers client whose peers answer every request with the same headers, after
    /// [`ANSWER_TIME`], as a response that crossed the network does.
    #[derive(Clone, Debug)]
    struct ScriptedClient {
        headers: Vec<Header>,
    }

    impl DownloadClient for ScriptedClient {
        fn report_bad_message(&self, _peer_id: PeerId) {}

        fn num_connected_peers(&self) -> usize {
            1
        }
    }

    impl HeadersClient for ScriptedClient {
        type Header = Header;
        type Output = HeadersFut;

        fn get_headers_with_priority(
            &self,
            _request: HeadersRequest,
            _priority: Priority,
        ) -> Self::Output {
            let headers = self.headers.clone();
            Box::pin(async move {
                tokio::time::sleep(ANSWER_TIME).await;
                Ok(WithPeerId::new(PeerId::random(), headers))
            })
        }
    }

    /// A [`TestFullBlockClient`] whose peers answer after [`ANSWER_TIME`], as a response that
    /// crossed the network does.
    #[derive(Clone, Debug, Default)]
    struct DelayedClient {
        client: TestFullBlockClient,
    }

    impl DownloadClient for DelayedClient {
        fn report_bad_message(&self, peer_id: PeerId) {
            self.client.report_bad_message(peer_id)
        }

        fn num_connected_peers(&self) -> usize {
            self.client.num_connected_peers()
        }
    }

    impl HeadersClient for DelayedClient {
        type Header = Header;
        type Output = HeadersFut;

        fn get_headers_with_priority(
            &self,
            request: HeadersRequest,
            priority: Priority,
        ) -> Self::Output {
            let response = self.client.get_headers_with_priority(request, priority);
            Box::pin(async move {
                tokio::time::sleep(ANSWER_TIME).await;
                response.await
            })
        }
    }

    impl BodiesClient for DelayedClient {
        type Body = BlockBody;
        type Output = <TestFullBlockClient as BodiesClient>::Output;

        fn get_block_bodies_with_priority_and_range_hint(
            &self,
            hashes: Vec<B256>,
            priority: Priority,
            range_hint: Option<RangeInclusive<u64>>,
        ) -> Self::Output {
            self.client.get_block_bodies_with_priority_and_range_hint(hashes, priority, range_hint)
        }
    }

    impl BlockClient for DelayedClient {
        type Block = Block;
    }

    /// A [`TestFullBlockClient`] whose peers serve a header asked for by hash, as they serve the
    /// head a peer claims, and never answer a request for a range of headers by number, which is
    /// how the walk asks for the rest of the chain.
    #[derive(Clone, Debug, Default)]
    struct SilentRangesClient {
        client: TestFullBlockClient,
    }

    impl DownloadClient for SilentRangesClient {
        fn report_bad_message(&self, peer_id: PeerId) {
            self.client.report_bad_message(peer_id)
        }

        fn num_connected_peers(&self) -> usize {
            self.client.num_connected_peers()
        }
    }

    impl HeadersClient for SilentRangesClient {
        type Header = Header;
        type Output = HeadersFut;

        fn get_headers_with_priority(
            &self,
            request: HeadersRequest,
            priority: Priority,
        ) -> Self::Output {
            if matches!(request.start, BlockHashOrNumber::Number(_)) {
                return Box::pin(futures::future::pending());
            }
            Box::pin(self.client.get_headers_with_priority(request, priority))
        }
    }

    impl BodiesClient for SilentRangesClient {
        type Body = BlockBody;
        type Output = <TestFullBlockClient as BodiesClient>::Output;

        fn get_block_bodies_with_priority_and_range_hint(
            &self,
            hashes: Vec<B256>,
            priority: Priority,
            range_hint: Option<RangeInclusive<u64>>,
        ) -> Self::Output {
            self.client.get_block_bodies_with_priority_and_range_hint(hashes, priority, range_hint)
        }
    }

    impl BlockClient for SilentRangesClient {
        type Block = Block;
    }

    /// The time [`DrippingClient`] takes to serve each request by number: just inside
    /// [`WALK_STALL`], so that no single wait for a batch ever stalls.
    const DRIP: Duration = Duration::from_secs(WALK_STALL.as_secs() - 1);

    /// A [`TestFullBlockClient`] that serves a peer that drip-feeds the walk: requests for headers
    /// by number are answered one at a time, each [`DRIP`] after the previous one, in the order
    /// made (from the top of the chain down). A header asked for by hash is served at once.
    #[derive(Clone, Debug, Default)]
    struct DrippingClient {
        client: TestFullBlockClient,
        /// The requests by number made so far.
        requests: Arc<AtomicUsize>,
    }

    impl DownloadClient for DrippingClient {
        fn report_bad_message(&self, peer_id: PeerId) {
            self.client.report_bad_message(peer_id)
        }

        fn num_connected_peers(&self) -> usize {
            self.client.num_connected_peers()
        }
    }

    impl HeadersClient for DrippingClient {
        type Header = Header;
        type Output = HeadersFut;

        fn get_headers_with_priority(
            &self,
            request: HeadersRequest,
            priority: Priority,
        ) -> Self::Output {
            let response = self.client.get_headers_with_priority(request.clone(), priority);
            if matches!(request.start, BlockHashOrNumber::Hash(_)) {
                return Box::pin(response);
            }
            let served = self.requests.fetch_add(1, Ordering::SeqCst) as u32 + 1;
            Box::pin(async move {
                tokio::time::sleep(DRIP * served).await;
                response.await
            })
        }
    }

    impl BodiesClient for DrippingClient {
        type Body = BlockBody;
        type Output = <TestFullBlockClient as BodiesClient>::Output;

        fn get_block_bodies_with_priority_and_range_hint(
            &self,
            hashes: Vec<B256>,
            priority: Priority,
            range_hint: Option<RangeInclusive<u64>>,
        ) -> Self::Output {
            self.client.get_block_bodies_with_priority_and_range_hint(hashes, priority, range_hint)
        }
    }

    impl BlockClient for DrippingClient {
        type Block = Block;
    }

    /// A [`TestFullBlockClient`] that counts the peers it is asked to penalise.
    #[derive(Clone, Debug, Default)]
    struct CountingClient {
        client: TestFullBlockClient,
        reported: Arc<AtomicUsize>,
    }

    impl DownloadClient for CountingClient {
        fn report_bad_message(&self, _peer_id: PeerId) {
            self.reported.fetch_add(1, Ordering::SeqCst);
        }

        fn num_connected_peers(&self) -> usize {
            // Not the inner client's, to show that the wrapper passes the call on.
            7
        }
    }

    impl HeadersClient for CountingClient {
        type Header = Header;
        type Output = <TestFullBlockClient as HeadersClient>::Output;

        fn get_headers_with_priority(
            &self,
            request: HeadersRequest,
            priority: Priority,
        ) -> Self::Output {
            self.client.get_headers_with_priority(request, priority)
        }
    }

    /// Any headers client, counting the peers it is asked to penalise. The walk of [`chain::collect`]
    /// hands its downloader an [`Unpenalised`] client, so what the downloader reports is counted
    /// here only when that wrapper is missing: the counter is what shows it is there.
    #[derive(Clone, Debug)]
    struct Counted<C> {
        client: C,
        reported: Arc<AtomicUsize>,
    }

    impl<C> Counted<C> {
        /// Wraps `client` with a counter at zero.
        fn new(client: C) -> Self {
            Self { client, reported: Arc::default() }
        }

        /// How many peers the downloader asked to penalise so far.
        fn reported(&self) -> usize {
            self.reported.load(Ordering::SeqCst)
        }
    }

    impl<C: DownloadClient> DownloadClient for Counted<C> {
        fn report_bad_message(&self, _peer_id: PeerId) {
            self.reported.fetch_add(1, Ordering::SeqCst);
        }

        fn num_connected_peers(&self) -> usize {
            self.client.num_connected_peers()
        }
    }

    impl<C: HeadersClient> HeadersClient for Counted<C> {
        type Header = C::Header;
        type Output = C::Output;

        fn get_headers_with_priority(
            &self,
            request: HeadersRequest,
            priority: Priority,
        ) -> Self::Output {
            self.client.get_headers_with_priority(request, priority)
        }
    }

    /// A [`DelayedClient`] whose peers answer the first request for headers by number with the
    /// `wrong` headers, which belong to another chain, as a peer on another fork does while a
    /// fork is being verified, and serve the underlying client's chain from then on.
    #[derive(Clone, Debug)]
    struct MisledClient {
        client: DelayedClient,
        /// The headers of the first response by number, falling.
        wrong: Vec<Header>,
        /// Whether that response was served.
        misled: Arc<AtomicBool>,
    }

    impl DownloadClient for MisledClient {
        fn report_bad_message(&self, peer_id: PeerId) {
            self.client.report_bad_message(peer_id)
        }

        fn num_connected_peers(&self) -> usize {
            self.client.num_connected_peers()
        }
    }

    impl HeadersClient for MisledClient {
        type Header = Header;
        type Output = HeadersFut;

        fn get_headers_with_priority(
            &self,
            request: HeadersRequest,
            priority: Priority,
        ) -> Self::Output {
            if matches!(request.start, BlockHashOrNumber::Number(_))
                && !self.misled.swap(true, Ordering::SeqCst)
            {
                let wrong = self.wrong.clone();
                return Box::pin(async move {
                    tokio::time::sleep(ANSWER_TIME).await;
                    Ok(WithPeerId::new(PeerId::random(), wrong))
                });
            }
            self.client.get_headers_with_priority(request, priority)
        }
    }

    /// A [`TestFullBlockClient`] that records the requests for headers by number, which is how the
    /// walk asks for everything but the head: the start and the number of headers of each, which
    /// fall from the start.
    #[derive(Clone, Debug, Default)]
    struct RecordingClient {
        client: TestFullBlockClient,
        requested: Arc<Mutex<Vec<(u64, u64)>>>,
    }

    impl RecordingClient {
        /// The lowest block number any request by number covers so far; `None` when there was
        /// none.
        fn lowest_requested(&self) -> Option<u64> {
            let requested = self.requested.lock().unwrap();
            requested.iter().map(|(start, limit)| start + 1 - limit).min()
        }

        /// Forgets the requests recorded so far.
        fn forget_requests(&self) {
            self.requested.lock().unwrap().clear();
        }
    }

    impl DownloadClient for RecordingClient {
        fn report_bad_message(&self, peer_id: PeerId) {
            self.client.report_bad_message(peer_id)
        }

        fn num_connected_peers(&self) -> usize {
            self.client.num_connected_peers()
        }
    }

    impl HeadersClient for RecordingClient {
        type Header = Header;
        type Output = <TestFullBlockClient as HeadersClient>::Output;

        fn get_headers_with_priority(
            &self,
            request: HeadersRequest,
            priority: Priority,
        ) -> Self::Output {
            if let BlockHashOrNumber::Number(start) = request.start {
                self.requested.lock().unwrap().push((start, request.limit));
            }
            self.client.get_headers_with_priority(request, priority)
        }
    }

    impl BodiesClient for RecordingClient {
        type Body = BlockBody;
        type Output = <TestFullBlockClient as BodiesClient>::Output;

        fn get_block_bodies_with_priority_and_range_hint(
            &self,
            hashes: Vec<B256>,
            priority: Priority,
            range_hint: Option<RangeInclusive<u64>>,
        ) -> Self::Output {
            self.client.get_block_bodies_with_priority_and_range_hint(hashes, priority, range_hint)
        }
    }

    impl BlockClient for RecordingClient {
        type Block = Block;
    }

    /// The `NewBlock` announcement of `header` by `peer`, claiming `td`.
    fn announce(peer: PeerId, header: &SealedHeader, td: U256) -> EtcBlockAnnouncement {
        EtcBlockAnnouncement::Block {
            peer,
            hash: header.hash(),
            block: Arc::new(NewBlock {
                block: Block { header: header.clone_header(), body: BlockBody::default() },
                td: td.to::<U128>(),
            }),
        }
    }

    /// The session event of `peer` whose `Status` claims `td` at `head`.
    fn session(peer: PeerId, head: &SealedHeader, td: Option<U256>) -> PeerEvent {
        let status =
            UnifiedStatus { blockhash: head.hash(), total_difficulty: td, ..Default::default() };
        PeerEvent::SessionEstablished(SessionInfo {
            peer_id: peer,
            remote_addr: "127.0.0.1:30303".parse().unwrap(),
            client_version: "retc/v0.1.0".into(),
            capabilities: Arc::new(Capabilities::from(vec![EthVersion::Eth68.into()])),
            status: Arc::new(status),
            version: EthVersion::Eth68,
            peer_kind: Default::default(),
        })
    }

    /// Hands `announcement` to `driver` and runs the fetches and sync resolutions it starts to
    /// completion, as the driver's loop does between events.
    async fn deliver<C: BlockClient<Block = Block> + 'static>(
        driver: &mut Driver<TestFactory, C>,
        announcement: EtcBlockAnnouncement,
    ) {
        driver.on_announcement(announcement).await;
        driver.settle().await;
        assert!(driver.fetch_state.fetching().is_empty());
        assert!(driver.sync.resolving().is_none());
    }

    /// The reason the driver rejected a block for, from the import outcome it reported.
    fn reject_reason(outcome: BlockImportOutcome<NewBlock<Block>>) -> String {
        match outcome.result.unwrap_err() {
            BlockImportError::Other(err) => err.downcast::<InvalidBlock>().unwrap().to_string(),
            BlockImportError::Consensus(err) => panic!("not an InvalidBlock: {err}"),
        }
    }

    #[test]
    fn fork_choice_prefers_more_work_then_the_lower_number() {
        let head = (U256::from(1000), 10);
        assert!(is_better_head((U256::from(1001), 11), head));
        assert!(is_better_head((U256::from(1001), 9), head));
        assert!(!is_better_head((U256::from(999), 9), head));
        // Ties: the lower number wins, the local head stays otherwise.
        assert!(is_better_head((U256::from(1000), 9), head));
        assert!(!is_better_head((U256::from(1000), 10), head));
        assert!(!is_better_head((U256::from(1000), 11), head));
    }

    #[test]
    fn forkchoice_state_never_names_safe_or_finalized_blocks() {
        let state = forkchoice_state(B256::repeat_byte(1));
        assert_eq!(state.head_block_hash, B256::repeat_byte(1));
        assert_eq!(state.safe_block_hash, B256::ZERO);
        assert_eq!(state.finalized_block_hash, B256::ZERO);
    }

    #[tokio::test]
    async fn claimed_total_difficulty_is_held_to_the_verified_work_not_to_a_bound() {
        // The claim is only a hint, and no bound from the local head's difficulty applies: a
        // block far ahead with an absurd claim, a plausible claim for the next block and a sibling
        // at the same height are all decided by the work the walk verified.
        let canonical = valid_chain(None, 5, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let run = |tip: SealedHeader, claim: U256, serve: Vec<SealedHeader>| {
            let canonical = canonical.clone();
            async move {
                let client = RecordingClient::default();
                for header in &serve {
                    client.client.insert(header.clone(), BlockBody::default());
                }
                let (mut driver, recorded, _outcomes) = driver_over(
                    &canonical,
                    u64::MAX,
                    client.clone(),
                    B256Set::default(),
                    B256Set::default(),
                );
                let peer = PeerId::random();
                driver.on_peer_event(session(peer, &tip, Some(claim))).await;
                driver.settle().await;
                let named = recorded.lock().unwrap().forkchoices.clone();
                let cooling = (
                    driver.sync.unavailable().contains_key(&tip.hash()),
                    driver.peer_state.is_peer_cooling(&peer)
                );
                (named, cooling, client.lowest_requested())
            }
        };

        // A block 1026 ahead with an absurd claim: the walk is made (the claim does not stop it)
        // and refuses the claim, which exceeds the work it verified.
        let far = valid_chain(canonical.last(), 1026, STEADY_BLOCK_TIME, 1);
        let tip = far.last().unwrap().clone();
        let with_canonical = |headers: &[SealedHeader]| -> Vec<SealedHeader> {
            canonical.iter().chain(headers).cloned().collect()
        };
        let (named, cooling, lowest) =
            run(tip.clone(), U256::MAX, with_canonical(&far)).await;
        assert!(named.is_empty(), "an absurd claim was followed");
        assert_eq!(cooling, (true, true));
        assert!(lowest.is_some(), "no walk was made for the absurd claim");

        // The same head with the claim its chain carries is followed.
        let work = head_td + total_difficulty(&far);
        let (named, cooling, _) = run(tip.clone(), work, with_canonical(&far)).await;
        assert_eq!(named, [forkchoice_state(tip.hash())]);
        assert_eq!(cooling, (false, false));

        // A plausible claim for the next block is followed; an absurd one is just as: its parent
        // is known, so the block's real total difficulty is what counts and the claim is ignored.
        let next = valid_chain(canonical.last(), 1, STEADY_BLOCK_TIME, 2).remove(0);
        for claim in [head_td + next.difficulty, U256::MAX] {
            let served = with_canonical(slice::from_ref(&next));
            let (named, cooling, lowest) = run(next.clone(), claim, served).await;
            assert_eq!(named, [forkchoice_state(next.hash())]);
            assert_eq!(cooling, (false, false));
            assert_eq!(lowest, None, "a head on a known parent was walked");
        }

        // A sibling at the same height, on a parent the node does not have, with an absurd claim.
        let side = valid_chain(Some(&canonical[2]), 2, STEADY_BLOCK_TIME, 3);
        assert_eq!(side[1].number, canonical[4].number);
        // The peer serves the fork with the canonical blocks below it only: the walk asks for the
        // headers by number, which the test client cannot tell apart above the fork point.
        let served: Vec<_> = canonical[..=2].iter().chain(&side).cloned().collect();
        let (named, cooling, lowest) = run(side[1].clone(), U256::MAX, served).await;
        assert!(named.is_empty());
        assert_eq!(cooling, (true, true));
        assert!(lowest.is_some());
    }

    #[tokio::test]
    async fn announced_blocks_extend_the_head_and_side_blocks_are_kept() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();

        // A child of the head with more total difficulty becomes the head.
        let next = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let next_td = head_td + next.difficulty;
        deliver(&mut driver, announce(peer, &next, next_td)).await;
        // A competing block 3 with the head's total difficulty and number loses the tie and
        // stays a side block.
        let side = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 1).remove(0);
        assert_eq!(side.difficulty, canonical[3].difficulty);
        deliver(&mut driver, announce(peer, &side, head_td)).await;
        // Announcing it again does nothing.
        deliver(&mut driver, announce(peer, &side, head_td)).await;

        let recorded = recorded.lock().unwrap();
        assert_eq!(recorded.payloads, [next.hash(), side.hash()]);
        assert_eq!(recorded.forkchoices, [forkchoice_state(next.hash())]);
        assert_eq!(driver.td.header_td(next.hash()).unwrap(), Some(next_td));
        assert_eq!(driver.td.header_td(side.hash()).unwrap(), Some(head_td));
        // Both were relayed as hashes.
        for hash in [next.hash(), side.hash()] {
            let outcome = outcomes.try_recv().unwrap();
            assert_eq!(outcome.peer, peer);
            assert_matches!(
                outcome.result,
                Ok(BlockValidation::ValidBlock { block }) if block.hash == hash
            );
        }
        assert!(outcomes.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_block_fetched_by_hash_is_relayed_in_full_then_by_hash() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let next = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let client = TestFullBlockClient::default();
        client.insert(next.clone(), BlockBody::default());
        let (mut driver, _recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let hashes =
            NewBlockHashes(vec![BlockHashNumber { hash: next.hash(), number: next.number }]);

        deliver(&mut driver, EtcBlockAnnouncement::Hashes { peer: PeerId::random(), hashes }).await;

        let full = outcomes.try_recv().unwrap().result;
        let hash = next.hash();
        assert_matches!(full, Ok(BlockValidation::ValidHeader { block }) if block.hash == hash);
        let announced = outcomes.try_recv().unwrap().result;
        assert_matches!(announced, Ok(BlockValidation::ValidBlock { block }) if block.hash == hash);
        assert!(outcomes.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_side_block_more_than_seven_behind_the_head_is_not_relayed() {
        let canonical = valid_chain(None, 20, STEADY_BLOCK_TIME, 0);
        let head = canonical.last().unwrap().number;
        let client = TestFullBlockClient::default();
        let (mut driver, _recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();
        // The sibling of the block 7 behind the head is relayed, the one 8 behind is not.
        for (behind, relayed) in [(7, true), (8, false)] {
            let parent = &canonical[canonical.len() - 1 - behind - 1];
            let side = valid_chain(Some(parent), 1, STEADY_BLOCK_TIME, 1).remove(0);
            assert_eq!(side.number + behind as u64, head);
            let td = total_difficulty(&canonical[..canonical.len() - behind - 1]) + side.difficulty;
            deliver(&mut driver, announce(peer, &side, td)).await;
            assert_eq!(outcomes.try_recv().is_ok(), relayed, "{behind} behind");
        }
    }

    /// Makes `driver` read the clock from the returned cell, set to `at`, which a test moves.
    fn clock_at<C: BlockClient<Block = Block> + 'static>(
        driver: &mut Driver<TestFactory, C>,
        at: u64,
    ) -> Arc<std::sync::atomic::AtomicU64> {
        let now = Arc::new(std::sync::atomic::AtomicU64::new(at));
        let reader = now.clone();
        *driver.live.clock_mut() =
            Box::new(move || reader.load(std::sync::atomic::Ordering::SeqCst));
        now
    }

    /// Moves the clock of [`clock_at`] to `at`.
    fn set_clock(now: &std::sync::atomic::AtomicU64, at: u64) {
        now.store(at, std::sync::atomic::Ordering::SeqCst);
    }

    #[tokio::test]
    async fn a_near_future_block_is_queued_and_imported_on_the_tick_once_valid() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let next = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let next_td = total_difficulty(&canonical) + next.difficulty;
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let now = clock_at(&mut driver, next.timestamp - 20);

        deliver(&mut driver, announce(PeerId::random(), &next, next_td)).await;
        assert!(recorded.lock().unwrap().payloads.is_empty());
        assert_eq!(driver.live.future().len(), 1);
        assert!(driver.live.invalid().is_empty());
        // Not valid yet at 16 s ahead: a tick keeps it.
        set_clock(&now, next.timestamp - 16);
        driver.on_tick().await;
        assert!(recorded.lock().unwrap().payloads.is_empty());

        set_clock(&now, next.timestamp - 14);
        driver.on_tick().await;
        assert_eq!(recorded.lock().unwrap().payloads, [next.hash()]);
        assert_eq!(heads(&recorded), [next.hash()]);
        assert!(driver.live.future().is_empty());
        // It was future on arrival: not relayed.
        assert!(outcomes.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_child_of_a_queued_block_is_queued_without_fetching_and_imported_after_it() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let family = valid_chain(Some(&canonical[3]), 2, STEADY_BLOCK_TIME, 0);
        let td = total_difficulty(&canonical);
        // The client serves nothing else: a fetch for the parent would panic.
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let now = clock_at(&mut driver, family[0].timestamp - 16);
        let peer = PeerId::random();

        deliver(&mut driver, announce(peer, &family[0], td + family[0].difficulty)).await;
        let child_td = td + family[0].difficulty + family[1].difficulty;
        driver.on_announcement(announce(peer, &family[1], child_td)).await;
        assert!(driver.fetch_state.fetching().is_empty());
        assert_eq!(driver.live.future().len(), 2);

        // Both are due: the parent goes first.
        set_clock(&now, family[1].timestamp - 10);
        driver.on_tick().await;
        let hashes: Vec<_> = family.iter().map(|h| h.hash()).collect();
        assert_eq!(recorded.lock().unwrap().payloads, hashes);
        assert!(driver.live.future().is_empty());
        assert!(outcomes.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_child_valid_on_arrival_queued_behind_its_parent_is_relayed_on_import() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let family = valid_chain(Some(&canonical[3]), 2, STEADY_BLOCK_TIME, 0);
        let td = total_difficulty(&canonical);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let now = clock_at(&mut driver, family[0].timestamp - 16);
        let peer = PeerId::random();
        deliver(&mut driver, announce(peer, &family[0], td + family[0].difficulty)).await;

        // The clock passes both before the tick: the child is valid on arrival but the parent is
        // still held.
        set_clock(&now, family[1].timestamp - 10);
        let child_td = td + family[0].difficulty + family[1].difficulty;
        driver.on_announcement(announce(peer, &family[1], child_td)).await;
        assert_eq!(driver.live.future().len(), 2);
        driver.on_tick().await;

        assert_eq!(recorded.lock().unwrap().payloads.len(), 2);
        // Its parent had no header when it arrived, so the edge sent nothing: full, then hash.
        let hash = family[1].hash();
        let outcome = outcomes.try_recv().unwrap();
        assert_matches!(
            outcome.result,
            Ok(BlockValidation::ValidHeader { block }) if block.hash == hash
        );
        let outcome = outcomes.try_recv().unwrap();
        assert_matches!(
            outcome.result,
            Ok(BlockValidation::ValidBlock { block }) if block.hash == hash
        );
        assert!(outcomes.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_queued_hash_announced_again_is_not_fetched() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let next = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let td = total_difficulty(&canonical) + next.difficulty;
        let client = TestFullBlockClient::default();
        let (mut driver, _recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        clock_at(&mut driver, next.timestamp - 20);
        let peer = PeerId::random();
        deliver(&mut driver, announce(peer, &next, td)).await;

        driver.on_announcement(announce(peer, &next, td)).await;
        let hashes =
            NewBlockHashes(vec![BlockHashNumber { hash: next.hash(), number: next.number }]);
        driver.on_announcement(EtcBlockAnnouncement::Hashes { peer, hashes }).await;
        assert!(driver.fetch_state.fetching().is_empty());
        assert_eq!(driver.live.future().len(), 1);
    }

    #[tokio::test]
    async fn a_future_block_breaking_the_parent_rules_is_refused_not_queued() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let next = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let header = Header { difficulty: next.difficulty + U256::from(1), ..next.clone_header() };
        let bad = SealedHeader::seal_slow(header);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        clock_at(&mut driver, bad.timestamp - 20);
        let peer = PeerId::random();

        deliver(&mut driver, announce(peer, &bad, total_difficulty(&canonical))).await;

        assert!(driver.live.future().is_empty());
        assert!(driver.live.invalid().contains(&bad.hash()));
        let outcome = outcomes.try_recv().unwrap();
        assert_eq!(outcome.peer, peer);
        assert!(outcome.result.is_err());
        assert!(recorded.lock().unwrap().payloads.is_empty());
    }

    #[tokio::test]
    async fn a_hash_fetched_future_block_is_seal_checked_before_queueing() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let next = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let strict = Arc::new(
            EtcConsensus::with_required(etc_chainspec::MORDOR.clone(), RequiredBlocks::none())
                .with_seal_policy(SealCheckPolicy::Full),
        );
        let hashes = || {
            EtcBlockAnnouncement::Hashes {
                peer: PeerId::random(),
                hashes: NewBlockHashes(vec![BlockHashNumber {
                    hash: next.hash(),
                    number: next.number,
                }]),
            }
        };
        // The fixture's seal is not valid: a seal-checking driver refuses it, one that does not
        // check seals holds it.
        for (consensus, held) in [(strict, 0), (test_consensus(), 1)] {
            let client = TestFullBlockClient::default();
            client.insert(next.clone(), BlockBody::default());
            let (mut driver, recorded, mut outcomes) = driver_over_with(
                consensus,
                &canonical,
                u64::MAX,
                client,
                B256Set::default(),
                B256Set::default(),
            );
            clock_at(&mut driver, next.timestamp - 20);

            deliver(&mut driver, hashes()).await;

            assert_eq!(driver.live.future().len(), held);
            assert_eq!(driver.live.invalid().contains(&next.hash()), held == 0);
            assert_eq!(outcomes.try_recv().is_ok(), held == 0);
            assert!(recorded.lock().unwrap().payloads.is_empty());
        }
    }

    #[tokio::test]
    async fn the_future_queue_holds_256_and_evicts_the_oldest() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let td = total_difficulty(&canonical);
        let client = TestFullBlockClient::default();
        let (mut driver, _recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let siblings: Vec<_> = (0..257)
            .map(|salt| valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, salt).remove(0))
            .collect();
        clock_at(&mut driver, siblings[0].timestamp - 20);
        let peer = PeerId::random();
        for sibling in &siblings {
            driver.on_announcement(announce(peer, sibling, td + sibling.difficulty)).await;
        }
        assert_eq!(driver.live.future().len(), 256);
        assert!(driver.live.future().peek(&siblings[0].hash()).is_none());
        assert!(driver.live.future().peek(&siblings[256].hash()).is_some());
    }

    #[tokio::test]
    async fn a_future_block_on_a_parent_without_a_header_is_dropped() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let side = valid_chain(Some(&canonical[2]), 2, STEADY_BLOCK_TIME, 1);
        let td = total_difficulty(&canonical[..3]);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        clock_at(&mut driver, side[1].timestamp - 20);
        let peer = PeerId::random();
        // The engine holds the first side block; the provider has no header for it.
        deliver(&mut driver, announce(peer, &side[0], td + side[0].difficulty)).await;
        assert_eq!(recorded.lock().unwrap().payloads, [side[0].hash()]);
        let _relayed = outcomes.try_recv().unwrap();

        let child_td = td + side[0].difficulty + side[1].difficulty;
        deliver(&mut driver, announce(peer, &side[1], child_td)).await;

        assert!(driver.live.future().is_empty());
        assert_eq!(recorded.lock().unwrap().payloads, [side[0].hash()]);
        assert!(outcomes.try_recv().is_err());
        assert!(driver.live.invalid().is_empty());
    }

    #[tokio::test]
    async fn a_future_block_with_an_unknown_parent_fetches_no_ancestors() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let family = valid_chain(Some(&canonical[3]), 2, STEADY_BLOCK_TIME, 0);
        let td = total_difficulty(&canonical) + family[0].difficulty + family[1].difficulty;
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        clock_at(&mut driver, family[1].timestamp - 20);

        driver.on_announcement(announce(PeerId::random(), &family[1], td)).await;

        assert!(driver.fetch_state.fetching().is_empty());
        assert!(driver.live.future().is_empty());
        assert!(recorded.lock().unwrap().payloads.is_empty());
        assert!(outcomes.try_recv().is_err());
    }

    #[tokio::test]
    async fn queued_blocks_wait_while_a_backfill_run_is_active() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let next = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let td = total_difficulty(&canonical) + next.difficulty;
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let now = clock_at(&mut driver, next.timestamp - 20);
        deliver(&mut driver, announce(PeerId::random(), &next, td)).await;

        set_clock(&now, next.timestamp - 10);
        driver.link.backfill_end().force_active(true);
        driver.on_tick().await;
        assert!(recorded.lock().unwrap().payloads.is_empty());
        assert_eq!(driver.live.future().len(), 1);

        driver.link.backfill_end().force_active(false);
        driver.on_tick().await;
        assert_eq!(recorded.lock().unwrap().payloads, [next.hash()]);
    }

    #[tokio::test]
    async fn a_queued_block_is_not_a_catch_up_head_and_is_stored_once() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let next = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let head_td = total_difficulty(&canonical);
        let client = TestFullBlockClient::default();
        let (mut driver, _recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        clock_at(&mut driver, next.timestamp - 20);
        let peer = PeerId::random();
        driver.on_peer_event(session(peer, &canonical[3], Some(head_td))).await;
        let announcement = announce(peer, &next, head_td + next.difficulty);
        let EtcBlockAnnouncement::Block { block: message, .. } = &announcement else { panic!() };
        let message = message.clone();
        driver.on_announcement(announcement).await;
        assert_eq!(driver.live.future().len(), 1);
        // The peer's claim is the queued block, which the tick imports: nothing to resolve.
        assert!(driver.catch_up_target().unwrap().is_none());
        // Only the test holds the message.
        assert_eq!(Arc::strong_count(&message), 1);
    }

    #[tokio::test]
    async fn a_queued_block_the_engine_only_buffers_stays_queued() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let next = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let td = total_difficulty(&canonical) + next.difficulty;
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let now = clock_at(&mut driver, next.timestamp - 20);
        deliver(&mut driver, announce(PeerId::random(), &next, td)).await;

        // Its time has come, but the engine still answers `SYNCING` after a run.
        set_clock(&now, next.timestamp - 10);
        recorded
            .lock()
            .unwrap()
            .payload_answers
            .insert(next.hash(), PayloadStatusEnum::Syncing);
        driver.on_tick().await;
        assert_eq!(recorded.lock().unwrap().payloads, [next.hash()]);
        assert_eq!(driver.live.future().len(), 1);

        recorded.lock().unwrap().payload_answers.clear();
        driver.on_tick().await;
        assert_eq!(recorded.lock().unwrap().payloads, [next.hash(), next.hash()]);
        assert!(driver.live.future().is_empty());
    }

    #[tokio::test]
    async fn deep_fork_is_connected_oldest_first_before_the_fork_choice() {
        // Canonical chain of 70 blocks; a side chain forks at block 64 and grows 405 blocks of
        // rising difficulty, high enough that no ancestor batch reaches the test genesis (which has
        // no seal). The engine is mocked: that Reth unwinds its persisted chain is the e2e's job.
        let canonical = valid_chain(None, 70, STEADY_BLOCK_TIME, 0);
        let side = valid_chain(Some(&canonical[64]), 405, FAST_BLOCK_TIME, 1);
        let client = TestFullBlockClient::default();
        for header in &side {
            client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();
        let tip = side.last().unwrap();
        let fork_td = total_difficulty(&canonical[..=64]);
        let side_td = fork_td + total_difficulty(&side);
        assert!(side_td > total_difficulty(&canonical));
        assert_eq!(tip.number - canonical[69].number, 400);

        // Only the tip is announced; the driver fetches the 404 missing ancestors and inserts
        // them oldest first before deciding on the verified total difficulty.
        deliver(&mut driver, announce(peer, tip, side_td)).await;

        let recorded = recorded.lock().unwrap();
        let expected: Vec<_> = side.iter().map(|h| h.hash()).collect();
        assert_eq!(recorded.payloads, expected);
        assert_eq!(recorded.forkchoices, [forkchoice_state(tip.hash())]);
        assert_eq!(driver.td.header_td(tip.hash()).unwrap(), Some(side_td));
        assert_eq!(
            driver.td.header_td(side[0].hash()).unwrap(),
            Some(fork_td + side[0].difficulty)
        );
        // The mocked engine leaves the provider's head at block 69, so the tip is outside the
        // relay window (32 ahead) and nothing is relayed.
        assert!(outcomes.try_recv().is_err());
    }

    #[tokio::test]
    async fn every_forkchoice_update_has_zero_safe_and_finalized_hashes() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();

        // Keep-alive for the local head.
        driver.last_forkchoice = Instant::now() - KEEPALIVE;
        driver.on_tick().await;
        // Tip following.
        let next = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 1).remove(0);
        let next_td = head_td + next.difficulty;
        deliver(&mut driver, announce(peer, &next, next_td)).await;
        // Hash announcement, fetched from the peer.
        let after = valid_chain(Some(&next), 1, STEADY_BLOCK_TIME, 1).remove(0);
        client.insert(after.clone(), BlockBody::default());
        deliver(
            &mut driver,
            EtcBlockAnnouncement::Hashes {
                peer,
                hashes: NewBlockHashes(vec![BlockHashNumber {
                    hash: after.hash(),
                    number: after.number,
                }]),
            },
        )
        .await;
        // Catch-up to a peer's head far above (the test client looks a block up by number first,
        // so the chains of one test must not share block numbers). The mocked engine does not move
        // the local head, so the peer serves the whole chain down to it.
        client.insert(next.clone(), BlockBody::default());
        let far = valid_chain(Some(&after), 50, STEADY_BLOCK_TIME, 1);
        for header in &far {
            client.insert(header.clone(), BlockBody::default());
        }
        let target = far.last().unwrap();
        let far_td = next_td + after.difficulty + total_difficulty(&far);
        driver.on_peer_event(session(peer, target, Some(far_td))).await;
        driver.settle().await;

        let recorded = recorded.lock().unwrap();
        assert_eq!(
            recorded.forkchoices.iter().map(|s| s.head_block_hash).collect::<Vec<_>>(),
            [canonical[2].hash(), next.hash(), after.hash(), target.hash()]
        );
        for state in &recorded.forkchoices {
            assert_eq!(state.safe_block_hash, B256::ZERO);
            assert_eq!(state.finalized_block_hash, B256::ZERO);
        }
        assert_eq!(recorded.payloads, [next.hash(), after.hash()]);
    }

    #[tokio::test]
    async fn catch_up_targets_the_best_peer_and_skips_known_or_lighter_heads() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let far = valid_chain(Some(&canonical[2]), 40, STEADY_BLOCK_TIME, 0);
        for header in &far {
            client.insert(header.clone(), BlockBody::default());
        }
        let (lighter, heavier, stale, boaster) =
            (PeerId::random(), PeerId::random(), PeerId::random(), PeerId::random());

        // A peer at our own head, and one claiming less work than we have: no sync.
        driver.on_peer_event(session(stale, &canonical[2], Some(head_td))).await;
        driver.on_peer_event(session(lighter, &far[0], Some(head_td - far[0].difficulty))).await;
        assert!(recorded.lock().unwrap().forkchoices.is_empty());
        assert_eq!(*driver.sync.sync_target(), None);

        // A peer claiming the most work for a head we already have is passed over for the next
        // heaviest peer, whose head becomes the target; the engine reports it valid at once
        // here, so the target is reached.
        let target = far.last().unwrap();
        let far_td = head_td + total_difficulty(&far);
        driver.on_peer_event(session(boaster, &canonical[2], Some(far_td + U256::from(1)))).await;
        assert!(recorded.lock().unwrap().forkchoices.is_empty());
        driver.on_peer_event(session(heavier, target, Some(far_td))).await;
        driver.settle().await;
        assert_eq!(recorded.lock().unwrap().forkchoices, [forkchoice_state(target.hash())]);
        assert_eq!(*driver.sync.sync_target(), None);

        // A peer whose head fails the header rules (zero difficulty here) is dropped as a sync
        // source, the head remembered as invalid and the peer penalised with the header error.
        let ghost = PeerId::random();
        let mut bad = valid_chain(Some(target), 1, STEADY_BLOCK_TIME, 7).remove(0).unseal();
        bad.difficulty = U256::ZERO;
        let bad = SealedHeader::seal_slow(bad);
        client.insert(bad.clone(), BlockBody::default());
        driver.on_peer_event(session(ghost, &bad, Some(U256::MAX))).await;
        driver.settle().await;
        assert!(driver.live.invalid().contains(&bad.hash()));
        assert!(!driver.peer_state.peers().contains_key(&ghost));
        assert!(driver.peer_state.is_peer_cooling(&ghost));
        assert_eq!(recorded.lock().unwrap().forkchoices.len(), 1);
        let outcome = outcomes.try_recv().unwrap();
        assert_eq!(outcome.peer, ghost);
        let err = driver.consensus.validate_header(&bad).unwrap_err();
        assert_eq!(reject_reason(outcome), format!("invalid block {}: {err}", bad.hash()));
    }

    #[tokio::test]
    async fn deep_announcements_are_weighed_against_the_head_before_they_are_followed() {
        // A side chain forking at block 64 whose tip is more than MAX_ANCESTORS blocks from the
        // nearest known block, so announcing the tip yields a too deep outcome.
        let canonical = valid_chain(None, 70, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let side =
            valid_chain(Some(&canonical[64]), MAX_ANCESTORS as usize + 50, STEADY_BLOCK_TIME, 1);
        // The peers serve the side chain with the canonical blocks below it, up to the fork at
        // 64, and not the canonical blocks above: their numbers 65..=69 are also numbers of the
        // side chain, which the test client cannot tell apart when it looks a header up by number.
        let client = TestFullBlockClient::default();
        for header in canonical[..=64].iter().chain(&side) {
            client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded, _outcomes) =
            driver_over(&canonical, u64::MAX, client, B256Set::default(), B256Set::default());
        let tip = side.last().unwrap();
        let side_td = total_difficulty(&canonical[..=64]) + total_difficulty(&side);
        assert!(side_td > head_td);

        // A hash announcement carries no total difficulty, and a peer the driver does not track
        // (dropped as a sync source, or announcing before its session event) has none either:
        // nothing is followed, not even as a target with zero work.
        let untracked = PeerId::random();
        deliver(
            &mut driver,
            EtcBlockAnnouncement::Hashes {
                peer: untracked,
                hashes: NewBlockHashes(vec![BlockHashNumber {
                    hash: tip.hash(),
                    number: tip.number,
                }]),
            },
        )
        .await;
        assert!(recorded.lock().unwrap().forkchoices.is_empty());
        assert_eq!(*driver.sync.sync_target(), None);
        assert!(!driver.peer_state.peers().contains_key(&untracked));

        // A claim of at most the local head's work is not followed. The peers are connected, as
        // every announcing peer is (only a connected peer's head is ever replaced).
        let local_head = canonical.last().unwrap();
        let lying = PeerId::random();
        driver.on_peer_event(session(lying, local_head, Some(head_td))).await;
        deliver(&mut driver, announce(lying, tip, head_td)).await;
        assert!(recorded.lock().unwrap().forkchoices.is_empty());
        assert_eq!(*driver.sync.sync_target(), None);

        // A claim of more work becomes the target once the work is verified: the side chain is
        // walked down to block 64, whose total difficulty is stored. Its exact work is claimed.
        let honest = PeerId::random();
        driver.on_peer_event(session(honest, local_head, Some(head_td))).await;
        deliver(&mut driver, announce(honest, tip, side_td)).await;
        assert_eq!(recorded.lock().unwrap().forkchoices, [forkchoice_state(tip.hash())]);
        assert_eq!(driver.peer_state.peers().get(&honest).map(|head| head.td), Some(side_td));
    }

    #[tokio::test]
    async fn a_peer_whose_head_nobody_serves_stays_a_sync_source() {
        // The head in a peer's Status was orphaned or superseded, and no peer serves it any
        // more. The peer is healthy and keeps the total difficulty it claimed; it is skipped as a
        // sync source for PEER_COOLDOWN.
        tokio::time::pause();
        let canonical = valid_chain(None, 70, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let stale = valid_chain(Some(&canonical[68]), 1, STEADY_BLOCK_TIME, 5).remove(0);
        let side =
            valid_chain(Some(&canonical[64]), MAX_ANCESTORS as usize + 50, STEADY_BLOCK_TIME, 1);
        let client = TestFullBlockClient::default();
        for header in canonical[..=64].iter().chain(&side) {
            client.insert(header.clone(), BlockBody::default());
        }
        // The peers serve the side chain only, see `deep_announcements_are_weighed_...`.
        let client =
            PartialClient { client: client.clone(), withheld: B256Set::from_iter([stale.hash()]) };
        let (mut driver, recorded, _outcomes) =
            driver_over(&canonical, u64::MAX, client, B256Set::default(), B256Set::default());
        let tip = side.last().unwrap();
        let side_td = total_difficulty(&canonical[..=64]) + total_difficulty(&side);
        let stale_td = head_td + U256::from(100);

        let peer = PeerId::random();
        driver.on_peer_event(session(peer, &stale, Some(stale_td))).await;
        driver.settle().await;
        assert!(recorded.lock().unwrap().forkchoices.is_empty());
        assert_eq!(
            driver.peer_state.peers().get(&peer).map(|head| (head.td, head.hash)),
            Some((stale_td, stale.hash()))
        );
        assert!(driver.sync.unavailable().contains_key(&stale.hash()));
        assert!(driver.peer_state.is_peer_cooling(&peer));

        // The hash is not asked for again on every tick.
        assert!(driver.catch_up_target().unwrap().is_none());
        driver.on_tick().await;
        assert!(driver.peer_state.peers().contains_key(&peer));

        // Its announcement does not replace the hash while the peer is on cooldown ...
        deliver(&mut driver, announce(peer, tip, side_td)).await;
        assert_eq!(
            driver.peer_state.peers().get(&peer).map(|head| (head.td, head.hash)),
            Some((stale_td, stale.hash()))
        );
        assert!(recorded.lock().unwrap().forkchoices.is_empty());

        // ... and afterwards it replaces the hash and is followed with the claimed work.
        tokio::time::advance(PEER_COOLDOWN + Duration::from_secs(1)).await;
        deliver(&mut driver, announce(peer, tip, side_td)).await;
        assert_eq!(
            driver.peer_state.peers().get(&peer).map(|head| (head.td, head.hash)),
            Some((side_td, tip.hash()))
        );
        assert_eq!(recorded.lock().unwrap().forkchoices, [forkchoice_state(tip.hash())]);

        // After the cooldown the hash is tried again.
        driver.sync.unavailable_mut().insert(stale.hash(), Instant::now());
        *driver.sync.sync_target_mut() = None;
        driver.peer_state.peers_mut().insert(peer, PeerHead { td: stale_td, hash: stale.hash() });
        assert_eq!(
            driver.catch_up_target().unwrap().map(|(peer, head)| (peer, head.hash)),
            Some((peer, stale.hash()))
        );
    }

    #[tokio::test]
    async fn a_far_head_is_named_once_and_no_checkpoint_before_it() {
        // The chunks are the backfill's ([`crate::backfill`]), so the driver names no header of
        // the head's chain at multiples of a chunk: it names the head, once.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let (mut driver, recorded, _client) = far_driver(&canonical, &[&canonical, &far], 3);
        let far_td = total_difficulty(&canonical) + total_difficulty(&far);

        driver.on_peer_event(session(PeerId::random(), tip, Some(far_td))).await;
        driver.settle().await;

        assert_eq!(heads(&recorded), [tip.hash()]);
        assert_eq!(*driver.sync.sync_target(), None);
    }

    #[tokio::test]
    async fn a_long_sync_names_only_the_head_and_resends_it_until_the_engine_answers_valid() {
        // A heavier fork of 20 blocks leaves the local chain at block 5 of 10. The engine answers
        // SYNCING until the test lets it through. Only the head is named, on every tick, and a
        // valid answer ends the sync and drops what is left of the chunk.
        let canonical = valid_chain(None, 10, STEADY_BLOCK_TIME, 0);
        let fork = valid_chain(Some(&canonical[5]), 20, FAST_BLOCK_TIME, 1);
        let tip = fork.last().unwrap();
        let (mut driver, recorded, _client) =
            far_driver(&canonical, &[&canonical[..=5], &fork], 3);
        recorded.lock().unwrap().syncing.insert(tip.hash());
        let fork_td = total_difficulty(&canonical[..=5]) + total_difficulty(&fork);
        assert!(fork_td > total_difficulty(&canonical));
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(fork_td))).await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [tip.hash()]);
        let target = driver.sync.sync_target().clone().unwrap();
        assert_eq!((target.head, target.head_number, target.has_chunk), (tip.hash(), 25, true));
        assert_eq!(target.work, fork_td);

        // While the engine is syncing the head is sent again on every tick, and the chunk stays.
        driver.on_tick().await;
        driver.on_tick().await;
        assert_eq!(heads(&recorded), [tip.hash(); 3]);
        assert_eq!(driver.link.chunk_tip(), Some(tip.hash()));

        recorded.lock().unwrap().syncing.remove(&tip.hash());
        driver.on_tick().await;
        assert_eq!(heads(&recorded), [tip.hash(); 4]);
        assert_eq!(*driver.sync.sync_target(), None);
        assert_eq!(driver.link.chunk_tip(), None);
    }

    #[tokio::test]
    async fn the_sync_target_is_resent_after_the_peers_heads_move() {
        // The fixture of `a_long_sync_names_only_the_head_and_resends_it_until_the_engine_answers_valid`.
        // Peers announce blocks during a long sync, so no candidate has the sync target's head any
        // more; the target must be sent again all the same, or `SYNC_TARGET_STALL` gives it up.
        let canonical = valid_chain(None, 10, STEADY_BLOCK_TIME, 0);
        let fork = valid_chain(Some(&canonical[5]), 20, FAST_BLOCK_TIME, 1);
        let tip = fork.last().unwrap();
        let (mut driver, recorded, _client) =
            far_driver(&canonical, &[&canonical[..=5], &fork], 3);
        recorded.lock().unwrap().syncing.insert(tip.hash());
        let fork_td = total_difficulty(&canonical[..=5]) + total_difficulty(&fork);
        let peer = PeerId::random();
        driver.on_peer_event(session(peer, tip, Some(fork_td))).await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [tip.hash()]);

        // The peer announces a newer, heavier head that nobody serves, and so claims a head that
        // is not the target's and is skipped as a candidate, as one that is not served is.
        let moved = B256::repeat_byte(0x99);
        driver
            .peer_state
            .peers_mut()
            .insert(peer, PeerHead { td: fork_td + U256::from(1_000), hash: moved });
        driver.sync.unavailable_mut().insert(moved, Instant::now() + UNAVAILABLE_COOLDOWN);
        assert!(driver.catch_up_target().unwrap().is_none());
        driver.on_tick().await;
        assert!(driver.sync.resolving().is_none());
        assert_eq!(heads(&recorded), [tip.hash(); 2]);

        // The same while the local head's total difficulty is not indexed (as after a backfill
        // chunk): the target is not canonical, so it cannot be held to beating the local head and
        // nothing is sent; it is kept.
        let above = valid_chain(canonical.last(), 2, STEADY_BLOCK_TIME, 7);
        insert_canonical(&driver.provider, &above);
        assert_eq!(driver.local_head_td().unwrap().1, None);
        assert!(driver.catch_up_target().unwrap().is_none());
        driver.on_tick().await;
        assert_eq!(heads(&recorded), [tip.hash(); 2]);
        assert!(driver.sync.sync_target().is_some());
        assert!(!driver.peer_state.is_peer_cooling(&peer));

        // Once the indexer has reached the head, the next tick sends the target again.
        driver.td.index_canonical(u64::MAX).unwrap();
        assert!(driver.local_head_td().unwrap().1.is_some());
        driver.on_tick().await;
        assert_eq!(heads(&recorded), [tip.hash(); 3]);
        assert_eq!(driver.sync.sync_target().as_ref().map(|t| t.peer), Some(peer));
        assert!(!driver.peer_state.is_peer_cooling(&peer));
    }

    #[tokio::test]
    async fn a_newer_head_waits_while_the_chunk_of_the_sync_target_waits_in_the_link() {
        // A sync to a head at 20 is in progress, the engine still syncing to it. The chunk in the
        // link belongs to that head and to the backfill that takes it, so a peer announcing a head
        // three blocks above it starts no resolution; it is resolved once the sync is over.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let extension = valid_chain(far.last(), 3, STEADY_BLOCK_TIME, 0);
        let (mut driver, recorded, client) =
            far_driver(&canonical, &[&canonical, &far, &extension], 3);
        let (tip, new_tip) = (far.last().unwrap(), extension.last().unwrap());
        recorded.lock().unwrap().syncing.insert(tip.hash());
        let far_td = total_difficulty(&canonical) + total_difficulty(&far);
        let peer = PeerId::random();
        driver.on_peer_event(session(peer, tip, Some(far_td))).await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [tip.hash()]);
        let target = driver.sync.sync_target().clone().unwrap();
        client.forget_requests();

        let new_td = far_td + total_difficulty(&extension);
        driver.on_peer_event(session(peer, new_tip, Some(new_td))).await;
        driver.on_tick().await;
        driver.settle().await;

        assert!(driver.sync.resolving().is_none());
        assert!(requested_numbers(&client).is_empty(), "the newer head was walked");
        assert_eq!(
            driver.sync.sync_target().as_ref().map(|t| (t.head, t.has_chunk)),
            Some((tip.hash(), true))
        );
        assert_eq!(driver.link.chunk_tip(), Some(tip.hash()));
        assert!(heads(&recorded).iter().all(|head| *head == tip.hash()), "another head was named");
        assert_eq!(driver.sync.sync_target().as_ref().unwrap().progress_at, target.progress_at);

        // When the engine reaches the head the target ends and its chunk goes with it; the newer
        // head is resolved at once, by the same tick.
        recorded.lock().unwrap().syncing.remove(&tip.hash());
        driver.on_tick().await;
        driver.settle().await;
        assert_eq!(heads(&recorded).last(), Some(&new_tip.hash()));
    }

    #[tokio::test]
    async fn a_low_work_chain_claimed_heavier_is_refused_before_anything_is_named() {
        // A peer serves a chain of 18 blocks on the local head and claims one more than its real
        // total difficulty, enough to win the ranking of the peers. The walk reaches the claimed
        // head, and the claim is held to the work it verified, before anything is named.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let far = valid_chain(Some(&canonical[2]), 18, 900, 0);
        let (mut driver, recorded, _client) = far_driver(&canonical, &[&canonical, &far], 3);
        let tip = far.last().unwrap();
        let real_td = head_td + total_difficulty(&far);
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(real_td + U256::from(1)))).await;
        driver.settle().await;

        assert!(heads(&recorded).is_empty(), "the chain was named");
        assert_eq!(*driver.sync.sync_target(), None);
        assert!(driver.peer_state.is_peer_cooling(&peer), "the peer is not cooling");
        assert!(
            driver.sync.unavailable().contains_key(&tip.hash()),
            "the claimed head is not cooling"
        );
        assert!(driver.catch_up_target().unwrap().is_none());
        assert_eq!(slot(&driver), None);
    }

    #[tokio::test]
    async fn a_lighter_sibling_is_not_claimed_into_canonicality() {
        // A peer claims more work for a sibling of the head whose parent's total difficulty is
        // known: the driver computes the sibling's real total difficulty and refuses to sync
        // when it is lighter than the local head's.
        let canonical = valid_chain(None, 5, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let side = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 1);
        let uncle = &side[0];
        assert_eq!(uncle.number, canonical[4].number);
        assert_eq!(uncle.difficulty, canonical[4].difficulty);
        // The client serves the sibling only: it shares its number with canonical block 4, and
        // the test client answers a request by hash with the first header of that number.
        let client = TestFullBlockClient::default();
        client.insert(uncle.clone(), BlockBody::default());
        let (mut driver, recorded, _outcomes) = driver_over(
            &canonical,
            u64::MAX,
            client,
            B256Set::default(),
            B256Set::default(),
        );

        let peer = PeerId::random();
        driver.on_peer_event(session(peer, uncle, Some(head_td + U256::from(100)))).await;
        driver.settle().await;

        assert!(recorded.lock().unwrap().forkchoices.is_empty());
        assert_eq!(*driver.sync.sync_target(), None);
        // The verdict is on the hash (its real total difficulty does not beat the local head's)
        // and on the peer's false claim, as in `follow`: both cool down, so another peer claiming
        // the same head is not resolved again every tick.
        assert!(driver.sync.unavailable().contains_key(&uncle.hash()), "the head is not cooling");
        assert!(driver.peer_state.is_peer_cooling(&peer), "the peer is not cooling");
        assert!(driver.catch_up_target().unwrap().is_none());
    }

    #[tokio::test]
    async fn a_head_on_a_known_parent_is_not_named_while_the_local_td_is_not_indexed() {
        // Only the first five of ten canonical blocks are indexed, so the local head's total
        // difficulty is unknown. A sibling of an old block carries a high claim; its parent's total
        // difficulty is known, so no walk is made, and the head must not be named.
        let canonical = valid_chain(None, 10, STEADY_BLOCK_TIME, 0);
        let side = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 1).remove(0);
        // The client serves the sibling only: it shares its number with canonical block 4, which
        // the test client would otherwise resolve in any order.
        let client = TestFullBlockClient::default();
        client.insert(side.clone(), BlockBody::default());
        let (mut driver, recorded, _outcomes) =
            driver_over(&canonical, 5, client, B256Set::default(), B256Set::default());
        assert_eq!(driver.local_head_td().unwrap().1, None);
        assert!(driver.td.header_td(canonical[3].hash()).unwrap().is_some());
        let peer = PeerId::random();
        let claimed = total_difficulty(&canonical) + U256::from(1_000_000);
        // The peer is connected, so only the missing comparison can stop the head.
        driver.peer_state.peers_mut().insert(peer, PeerHead { td: claimed, hash: side.hash() });

        driver.start_resolution(SyncRequest { peer, hash: side.hash(), td: claimed });
        driver.settle().await;

        assert!(recorded.lock().unwrap().forkchoices.is_empty(), "the head was named");
        assert_eq!(*driver.sync.sync_target(), None);
        assert!(driver.sync.unavailable().contains_key(&side.hash()), "the head is not cooling");
        assert!(
            !driver.peer_state.is_peer_cooling(&peer),
            "the peer was blamed for the missing index"
        );
    }

    #[tokio::test]
    async fn a_refused_walk_is_not_overridden_by_a_parent_that_became_known() {
        // The resolution walked and was refused. By the time it is handled the parent's total
        // difficulty is known and the head's doubled difficulty, which breaks the parent rules,
        // would make it heavier than the local head: the refusal stands, it was never checked.
        let canonical = valid_chain(None, 5, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let mut header =
            valid_chain(Some(&canonical[4]), 1, STEADY_BLOCK_TIME, 1).remove(0).unseal();
        header.difficulty *= U256::from(2);
        let forged = SealedHeader::seal_slow(header);
        assert!(driver
            .consensus
            .validate_header_against_parent(&forged, &canonical[4])
            .is_err());
        assert!(driver.td.header_td(canonical[4].hash()).unwrap().is_some());
        let peer = PeerId::random();
        let claimed = head_td + forged.difficulty;
        driver.peer_state.peers_mut().insert(peer, PeerHead { td: claimed, hash: forged.hash() });

        driver
            .on_head_resolved(
                peer,
                forged.hash(),
                claimed,
                ResolveOutcome::Target {
                    hash: forged.hash(),
                    number: forged.number,
                    weighing: Weighing::Walked(Descent::Refused("headers unavailable"), None),
                },
            )
            .await;

        assert!(recorded.lock().unwrap().forkchoices.is_empty(), "the head was named");
        assert_eq!(*driver.sync.sync_target(), None);
        assert!(driver.peer_state.is_peer_cooling(&peer), "the peer is not cooling");
        assert!(driver.sync.unavailable().contains_key(&forged.hash()), "the head is not cooling");
    }

    #[tokio::test]
    async fn a_syncing_target_is_kept_and_resent() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let far = valid_chain(Some(&canonical[2]), 40, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let client = TestFullBlockClient::default();
        for header in canonical.iter().chain(&far) {
            client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded, _outcomes) = driver_over(
            &canonical,
            u64::MAX,
            client,
            B256Set::default(),
            B256Set::from_iter([tip.hash()]),
        );
        let peer = PeerId::random();

        // The engine answers SYNCING for the tip, so the target is kept and the forkchoice
        // update is resent on the next tick instead of being dropped.
        driver.on_peer_event(session(peer, tip, Some(head_td + total_difficulty(&far)))).await;
        driver.settle().await;
        assert!(driver.sync.sync_target().is_some());
        let sent = recorded.lock().unwrap().forkchoices.len();
        driver.on_tick().await;
        let forkchoices = recorded.lock().unwrap().forkchoices.clone();
        assert_eq!(forkchoices.len(), sent + 1);
        assert_eq!(forkchoices.last().unwrap().head_block_hash, tip.hash());
        assert!(driver.sync.sync_target().is_some());
    }

    #[tokio::test]
    async fn a_disconnected_sync_source_does_not_exclude_honest_peers() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let far = valid_chain(Some(&canonical[2]), 40, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        // The honest peer is one block ahead of the far peer, so the chains served do not share
        // block numbers, which the test client needs.
        let honest = valid_chain(Some(tip), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let client = TestFullBlockClient::default();
        for header in canonical.iter().chain(&far).chain([&honest]) {
            client.insert(header.clone(), BlockBody::default());
        }
        // The far head's parent is unknown, so the work behind it is verified by walking down to
        // the local head before it becomes the target.
        let (mut driver, recorded, _outcomes) = driver_over(
            &canonical,
            u64::MAX,
            client,
            B256Set::default(),
            B256Set::from_iter([tip.hash()]),
        );
        let peer = PeerId::random();
        driver.on_peer_event(session(peer, tip, Some(head_td + total_difficulty(&far)))).await;
        driver.settle().await;
        assert!(driver.sync.sync_target().is_some());
        driver.on_peer_event(PeerEvent::SessionClosed { peer_id: peer, reason: None }).await;
        assert!(driver.sync.sync_target().is_none(), "a disconnected source keeps its target");
        let honest_td = head_td + total_difficulty(&far) + honest.difficulty;
        driver.on_peer_event(session(PeerId::random(), &honest, Some(honest_td))).await;
        driver.settle().await;
        assert!(
            recorded.lock().unwrap().forkchoices.iter().any(|f| f.head_block_hash == honest.hash()),
            "disconnected SYNCING target still prevents honest catch-up"
        );
    }

    #[tokio::test]
    async fn a_far_head_dated_ahead_is_synced_up_to_its_parent() {
        // A claimed head whose clock is ahead of ours is valid moments later: never cached as
        // invalid, its peer neither dropped nor penalised, and its valid prefix is synced now. The
        // claim stays, and is resolved again once the target is reached.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let mut far = valid_chain(Some(&canonical[2]), 17, STEADY_BLOCK_TIME, 0);
        let parent = far.last().unwrap().clone();
        let future = dated(&parent, now() + 60, 0);
        far.push(future.clone());
        let (mut driver, recorded, _client) = far_driver(&canonical, &[&canonical, &far], 3);
        let peer = PeerId::random();
        let td = total_difficulty(&canonical) + total_difficulty(&far);

        driver.on_peer_event(session(peer, &future, Some(td))).await;
        driver.settle().await;

        assert!(!driver.live.invalid().contains(&future.hash()), "a future head cached invalid");
        assert!(driver.peer_state.peers().contains_key(&peer));
        assert!(!driver.peer_state.is_peer_cooling(&peer), "the peer is cooling");
        assert_eq!(heads(&recorded).first(), Some(&parent.hash()));
        assert!(!heads(&recorded).contains(&future.hash()));
    }

    #[tokio::test]
    async fn an_absurd_claim_does_not_starve_honest_peers() {
        let canonical = valid_chain(None, 5, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        // The liar's head is on a fork of block 2 whose parent the node does not have.
        let far = valid_chain(Some(&canonical[2]), 2, STEADY_BLOCK_TIME, 1);
        let tip = far.last().unwrap();
        let honest = valid_chain(Some(&canonical[4]), 1, STEADY_BLOCK_TIME, 2);
        // The test client looks a header up by number when it answers a request, so no two
        // headers it serves may share one: the fork is served with the canonical blocks below
        // it, and the honest head is above them all.
        let client = TestFullBlockClient::default();
        for header in canonical[..=2].iter().chain(&far).chain(&honest) {
            client.insert(header.clone(), BlockBody::default());
        }
        // The far head's parent is unknown, so its chain is walked, and its absurd claimed total
        // difficulty is refused by the walk's verified work (after it, not by a bound before
        // it) instead of starving the honest peer.
        let (mut driver, recorded, _outcomes) =
            driver_over(&canonical, u64::MAX, client, B256Set::default(), B256Set::default());
        let liar = PeerId::random();
        driver.on_peer_event(session(liar, tip, Some(U128::MAX.to::<U256>()))).await;
        driver.settle().await;
        assert!(driver.sync.sync_target().is_none());
        assert!(recorded.lock().unwrap().forkchoices.is_empty());
        assert!(driver.sync.unavailable().contains_key(&tip.hash()), "the head is not cooling");
        assert!(driver.peer_state.is_peer_cooling(&liar), "the peer is not cooling");
        driver
            .on_peer_event(session(
                PeerId::random(),
                &honest[0],
                Some(head_td + honest[0].difficulty),
            ))
            .await;
        driver.settle().await;
        assert!(
            recorded
                .lock()
                .unwrap()
                .forkchoices
                .iter()
                .any(|f| f.head_block_hash == honest[0].hash()),
            "the refused claim remains the top peer and starves honest catch-up"
        );
    }

    #[tokio::test]
    async fn blocks_beyond_the_ancestor_limit_are_not_downloaded() {
        // During a backfill the head stays far behind the network's, and every announced block
        // is farther from it than MAX_ANCESTORS. The far chain's headers are served (the catch-up
        // TD verification walks them), but the driver must not download their bodies.
        let canonical = valid_chain(None, 70, STEADY_BLOCK_TIME, 0);
        let head = canonical.last().unwrap();
        let head_td = total_difficulty(&canonical);
        let far = valid_chain(Some(head), MAX_ANCESTORS as usize + 2, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        for header in &far {
            client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let tip = far.last().unwrap();
        assert_eq!(tip.number, head.number + MAX_ANCESTORS + 2);

        let peer = PeerId::random();
        driver.on_peer_event(session(peer, head, Some(head_td))).await;
        let announcement = announce(peer, tip, head_td + total_difficulty(&far));
        timeout(Duration::from_secs(5), deliver(&mut driver, announcement))
            .await
            .expect("the ancestors of a block beyond the limit were requested");
        assert_eq!(recorded.lock().unwrap().forkchoices, [forkchoice_state(tip.hash())]);
        assert!(recorded.lock().unwrap().payloads.is_empty());

        // The farthest block that still connects is fetched with its ancestors and imported.
        let last = &far[far.len() - 2];
        assert_eq!(last.number, head.number + MAX_ANCESTORS + 1);
        let announcement = announce(peer, last, head_td + total_difficulty(&far[..far.len() - 1]));
        deliver(&mut driver, announcement).await;
        assert_eq!(recorded.lock().unwrap().payloads.len(), MAX_ANCESTORS as usize + 1);
    }

    #[tokio::test]
    async fn a_sync_target_is_resent_and_only_a_heavier_head_replaces_it() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let (target, stale, heavier) = (
            valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 1).remove(0),
            valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 2).remove(0),
            valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 3).remove(0),
        );
        let target_td = head_td + U256::from(100);
        *driver.sync.sync_target_mut() = Some(SyncTarget {
            peer: PeerId::random(),
            head: target.hash(),
            head_number: target.number,
            claim: target.hash(),
            claim_td: target_td,
            work: target_td,
            has_chunk: false,
            progress: progress_at(canonical[2].number),
            progress_at: Instant::now(),
            walk: None,
        });
        let (holder, lagging, leader) = (PeerId::random(), PeerId::random(), PeerId::random());
        driver
            .peer_state.peers_mut()
            .insert(lagging, PeerHead { td: target_td - U256::from(1), hash: stale.hash() });

        // The engine is still syncing to the target, so the driver keeps it.
        recorded.lock().unwrap().syncing.insert(target.hash());

        // The stale head of a lighter peer is not fetched (nobody serves it here, which would
        // drop the peer) and not sent, but the target is sent again although no peer claims it.
        assert!(driver.catch_up_target().unwrap().is_none());
        timeout(Duration::from_secs(5), driver.on_tick())
            .await
            .expect("the lagging peer's head was requested");
        assert!(driver.peer_state.peers().contains_key(&lagging));
        assert_eq!(recorded.lock().unwrap().forkchoices, [forkchoice_state(target.hash())]);

        // The target is sent again, once, for the peer that has it as its head too: it is the
        // candidate, and its head is the target's, so no resolution starts for it.
        driver
            .peer_state
            .peers_mut()
            .insert(holder, PeerHead { td: target_td, hash: target.hash() });
        assert_eq!(
            driver.catch_up_target().unwrap().map(|(peer, head)| (peer, head.hash)),
            Some((holder, target.hash()))
        );
        driver.on_tick().await;
        assert!(driver.sync.resolving().is_none());
        assert_eq!(
            recorded.lock().unwrap().forkchoices,
            [forkchoice_state(target.hash()), forkchoice_state(target.hash())]
        );

        // A peer claiming more work than the target replaces it.
        client.insert(heavier.clone(), BlockBody::default());
        *driver.sync.sync_target_mut() = Some(SyncTarget {
            peer: PeerId::random(),
            head: target.hash(),
            head_number: target.number,
            claim: target.hash(),
            claim_td: target_td,
            work: target_td,
            has_chunk: false,
            progress: progress_at(canonical[2].number),
            progress_at: Instant::now(),
            walk: None,
        });
        driver
            .peer_state.peers_mut()
            .insert(leader, PeerHead { td: target_td + U256::from(1), hash: heavier.hash() });
        assert_eq!(
            driver.catch_up_target().unwrap().map(|(peer, head)| (peer, head.hash)),
            Some((leader, heavier.hash()))
        );
        driver.on_tick().await;
        driver.settle().await;
        // The old target is sent again on the tick, then the heavier head is resolved and named.
        assert_eq!(
            recorded.lock().unwrap().forkchoices,
            [target.hash(), target.hash(), target.hash(), heavier.hash()].map(forkchoice_state)
        );
    }

    #[tokio::test]
    async fn a_resent_target_that_no_longer_beats_the_local_head_is_dropped() {
        // The local head moves on and becomes heavier than the target's verified work while the
        // engine syncs. The engine never compares total difficulty, so the tick must not send the
        // target again: it is given up, the peer neither dropped nor put on cooldown.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let client = TestFullBlockClient::default();
        let target = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 1).remove(0);
        let target_td = head_td + U256::from(100);
        let (mut driver, recorded, _outcomes) = driver_over(
            &canonical,
            u64::MAX,
            client,
            B256Set::default(),
            B256Set::from_iter([target.hash()]),
        );
        let peer = PeerId::random();
        driver.peer_state.peers_mut().insert(peer, PeerHead { td: target_td, hash: target.hash() });
        *driver.sync.sync_target_mut() = Some(SyncTarget {
            peer,
            head: target.hash(),
            head_number: target.number,
            claim: target.hash(),
            claim_td: target_td,
            work: target_td,
            has_chunk: false,
            progress: progress_at(canonical[2].number),
            progress_at: Instant::now(),
            walk: None,
        });

        // While the target beats the local head it is sent every tick.
        driver.on_tick().await;
        assert_eq!(recorded.lock().unwrap().forkchoices, [forkchoice_state(target.hash())]);
        assert!(driver.sync.sync_target().is_some());

        // The local head becomes heavier than the target's work, at the same number.
        let above = valid_chain(canonical.last(), 1, STEADY_BLOCK_TIME, 7);
        insert_canonical(&driver.provider, &above);
        driver.td.index_canonical(u64::MAX).unwrap();
        let (local, local_td) = driver.local_head_td().unwrap();
        assert!(!is_better_head((target_td, target.number), (local_td.unwrap(), local.number)));

        driver.on_tick().await;
        assert_eq!(
            recorded.lock().unwrap().forkchoices,
            [forkchoice_state(target.hash())],
            "a target that does not beat the local head was sent again"
        );
        assert_eq!(*driver.sync.sync_target(), None);
        assert!(driver.peer_state.peers().contains_key(&peer));
        assert!(!driver.peer_state.is_peer_cooling(&peer));
    }

    #[tokio::test]
    async fn a_target_with_a_chunk_that_no_longer_beats_the_local_head_is_dropped_with_its_chunk() {
        // As above for a far head whose chunk is in the link: the update is not sent again, the
        // target is given up and the chunk, which nothing will take, is dropped. The peer is not
        // blamed.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let (mut driver, recorded, _client) = far_driver(&canonical, &[&canonical, &far], 3);
        recorded.lock().unwrap().syncing.insert(tip.hash());
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        let peer = PeerId::random();
        driver.on_peer_event(session(peer, tip, Some(td))).await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [tip.hash()]);
        assert_eq!(driver.link.chunk_tip(), Some(tip.hash()));

        // The local head becomes heavier than the far head's work.
        let heavy = SealedHeader::seal_slow(Header {
            number: 3,
            parent_hash: canonical[2].hash(),
            difficulty: td,
            ..Default::default()
        });
        insert_canonical(&driver.provider, slice::from_ref(&heavy));
        driver.td.index_canonical(u64::MAX).unwrap();

        driver.on_tick().await;

        assert_eq!(heads(&recorded), [tip.hash()], "a target that does not beat the local head was sent");
        assert_eq!(*driver.sync.sync_target(), None);
        assert_eq!(driver.link.chunk_tip(), None);
        assert!(driver.peer_state.peers().contains_key(&peer));
        assert!(!driver.peer_state.is_peer_cooling(&peer));
    }

    #[tokio::test]
    async fn a_target_is_not_resent_while_the_local_head_is_not_indexed_unless_it_was_reached() {
        // Without the local head's total difficulty a non-canonical target cannot be held to beating
        // it, so it is kept and not sent. A target that is the local chain's own block is sent all
        // the same: it cannot make a lighter chain canonical, and the engine's answer ends the sync.
        let canonical = valid_chain(None, 5, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[4]), 3, STEADY_BLOCK_TIME, 0);
        let (head, peer) = (far.last().unwrap(), PeerId::random());
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) = driver_over(
            &canonical,
            3,
            client,
            B256Set::default(),
            B256Set::from_iter([head.hash()]),
        );
        assert_eq!(driver.local_head_td().unwrap().1, None);
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        driver.peer_state.peers_mut().insert(peer, PeerHead { td, hash: head.hash() });
        let sync_target = |head: &SealedHeader, work: U256| SyncTarget {
            peer,
            head: head.hash(),
            head_number: head.number,
            claim: head.hash(),
            claim_td: td,
            work,
            has_chunk: false,
            progress: progress_at(canonical[4].number),
            progress_at: Instant::now(),
            walk: None,
        };
        *driver.sync.sync_target_mut() = Some(sync_target(head, td));

        driver.on_tick().await;
        assert!(recorded.lock().unwrap().forkchoices.is_empty());
        assert!(driver.sync.sync_target().is_some());

        driver.td.index_canonical(u64::MAX).unwrap();
        driver.on_tick().await;
        assert_eq!(recorded.lock().unwrap().forkchoices, [forkchoice_state(head.hash())]);

        // The target is a block of the local chain: sent while the indexer has not caught up.
        let reached = canonical.last().unwrap();
        let (mut driver, recorded, _outcomes) = driver_over(
            &canonical,
            3,
            TestFullBlockClient::default(),
            B256Set::default(),
            B256Set::default(),
        );
        driver.peer_state.peers_mut().insert(peer, PeerHead { td, hash: reached.hash() });
        *driver.sync.sync_target_mut() = Some(sync_target(reached, total_difficulty(&canonical)));
        assert_eq!(driver.local_head_td().unwrap().1, None);
        driver.on_tick().await;
        assert_eq!(recorded.lock().unwrap().forkchoices, [forkchoice_state(reached.hash())]);
        assert_eq!(*driver.sync.sync_target(), None);
    }

    #[tokio::test]
    async fn no_catch_up_while_the_head_total_difficulty_is_not_indexed() {
        // Five canonical blocks of which only the first three are indexed, as after a backfill:
        // neither the head's total difficulty nor its parent's is stored.
        let canonical = valid_chain(None, 5, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) =
            driver_indexed(&canonical, 3, &client, B256Set::default());
        assert_eq!(driver.local_head_td().unwrap().1, None);
        let far = valid_chain(Some(&canonical[4]), 40, STEADY_BLOCK_TIME, 0);
        for header in &far {
            client.insert(header.clone(), BlockBody::default());
        }
        let target = far.last().unwrap();
        let far_td = total_difficulty(&canonical) + total_difficulty(&far);
        let peer = PeerId::random();

        // The peer's claim cannot be compared with the local chain's work, so it is not
        // followed, although it is heavier.
        driver.on_peer_event(session(peer, target, Some(far_td))).await;
        driver.on_tick().await;
        assert!(recorded.lock().unwrap().forkchoices.is_empty());
        assert_eq!(*driver.sync.sync_target(), None);

        // Once the indexer reaches the head, the next tick compares and catches up.
        driver.td.index_canonical(u64::MAX).unwrap();
        assert_eq!(driver.local_head_td().unwrap().1, Some(total_difficulty(&canonical)));
        driver.on_tick().await;
        driver.settle().await;
        assert_eq!(recorded.lock().unwrap().forkchoices, [forkchoice_state(target.hash())]);
    }

    #[tokio::test]
    async fn blocks_off_an_unindexed_head_stay_side_blocks_until_it_is_indexed() {
        let canonical = valid_chain(None, 5, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) =
            driver_indexed(&canonical, 3, &client, B256Set::default());
        let peer = PeerId::random();
        // A heavier side chain forking at the last indexed block: its blocks' total difficulty
        // is known, the head's is not.
        let side = valid_chain(Some(&canonical[2]), 2, FAST_BLOCK_TIME, 1);
        let fork_td = total_difficulty(&canonical[..=2]);
        let side_td = fork_td + total_difficulty(&side);
        assert!(side_td > total_difficulty(&canonical));

        // The first side block is inserted and stored, but not made the head: the comparison
        // cannot be made.
        deliver(&mut driver, announce(peer, &side[0], fork_td + side[0].difficulty)).await;
        assert_eq!(recorded.lock().unwrap().payloads, [side[0].hash()]);
        assert!(recorded.lock().unwrap().forkchoices.is_empty());
        assert_eq!(
            driver.td.header_td(side[0].hash()).unwrap(),
            Some(fork_td + side[0].difficulty)
        );

        // With the head indexed, the next side block is compared and wins.
        driver.td.index_canonical(u64::MAX).unwrap();
        deliver(&mut driver, announce(peer, &side[1], side_td)).await;
        assert_eq!(recorded.lock().unwrap().payloads, [side[0].hash(), side[1].hash()]);
        assert_eq!(recorded.lock().unwrap().forkchoices, [forkchoice_state(side[1].hash())]);
    }

    #[tokio::test]
    async fn importing_on_an_unindexed_parent_stores_the_parent_first() {
        // The head (block 4) is canonical but not indexed yet, its parent is. A child announced now
        // has a computable total difficulty, and storing it before the head's would leave a hole
        // the indexer's binary search can skip (`TdStore::indexed_frontier`).
        let canonical = valid_chain(None, 5, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) =
            driver_indexed(&canonical, 4, &client, B256Set::default());
        assert_eq!(driver.td.header_td(canonical[4].hash()).unwrap(), None);
        let head_td = total_difficulty(&canonical);
        let peer = PeerId::random();

        let next = valid_chain(Some(&canonical[4]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let next_td = head_td + next.difficulty;
        deliver(&mut driver, announce(peer, &next, next_td)).await;
        assert_eq!(recorded.lock().unwrap().payloads, [next.hash()]);
        assert_eq!(driver.td.header_td(canonical[4].hash()).unwrap(), Some(head_td));
        assert_eq!(driver.td.header_td(next.hash()).unwrap(), Some(next_td));
        // The head's total difficulty is known through its stored parent, so the block becomes
        // the head.
        assert_eq!(recorded.lock().unwrap().forkchoices, [forkchoice_state(next.hash())]);

        // The chain grows on the new head and the indexer finds every block stored or stores it.
        let more = valid_chain(Some(&next), 4, STEADY_BLOCK_TIME, 0);
        insert_canonical(&driver.provider, std::slice::from_ref(&next));
        insert_canonical(&driver.provider, &more);
        assert_eq!(driver.td.index_canonical(u64::MAX).unwrap().map(|i| i.blocks), Some(6..=9));
        let mut td = U256::ZERO;
        for header in canonical.iter().chain([&next]).chain(&more) {
            td += header.difficulty;
            assert_eq!(driver.td.header_td(header.hash()).unwrap(), Some(td), "{}", header.number);
        }
    }

    #[tokio::test]
    async fn invalid_blocks_penalise_the_peer_and_are_not_retried() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let bad = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 3).remove(0);
        let (mut driver, recorded, mut outcomes) =
            driver(&canonical, &client, B256Set::from_iter([bad.hash()]));
        let peer = PeerId::random();
        let td = total_difficulty(&canonical) + bad.difficulty;

        deliver(&mut driver, announce(peer, &bad, td)).await;
        deliver(&mut driver, announce(peer, &bad, td)).await;

        assert_eq!(recorded.lock().unwrap().payloads, [bad.hash()]);
        assert!(recorded.lock().unwrap().forkchoices.is_empty());
        let outcome = outcomes.try_recv().unwrap();
        assert_eq!(outcome.peer, peer);
        assert_eq!(reject_reason(outcome), format!("invalid block {}: bad block", bad.hash()));
        assert!(outcomes.try_recv().is_err());
        assert_eq!(driver.td.header_td(bad.hash()).unwrap(), None);
    }

    #[tokio::test]
    async fn descendants_of_an_invalid_block_are_rejected_without_insertion() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        // A chain on the head whose first block the engine rejects (above the head, as the test
        // client looks blocks up by number).
        let side = valid_chain(Some(&canonical[2]), 3, STEADY_BLOCK_TIME, 2);
        for header in &side {
            client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded, mut outcomes) =
            driver(&canonical, &client, B256Set::from_iter([side[0].hash()]));
        let peer = PeerId::random();
        let td = total_difficulty(&canonical) + total_difficulty(&side);

        // The second side block connects through the first, which the engine rejects.
        deliver(&mut driver, announce(peer, &side[1], td - side[2].difficulty)).await;
        assert_eq!(recorded.lock().unwrap().payloads, [side[0].hash()]);
        assert_eq!(
            reject_reason(outcomes.try_recv().unwrap()),
            format!("invalid block {}: bad block", side[0].hash())
        );
        // The third is rejected before anything is inserted, because its fetched ancestors
        // include the invalid block.
        deliver(&mut driver, announce(peer, &side[2], td)).await;
        assert_eq!(recorded.lock().unwrap().payloads, [side[0].hash()]);
        assert!(recorded.lock().unwrap().forkchoices.is_empty());
        assert_eq!(
            reject_reason(outcomes.try_recv().unwrap()),
            format!("invalid block {}: descends from an invalid block", side[2].hash())
        );
        assert!(driver.live.invalid().contains(&side[2].hash()));
        assert!(outcomes.try_recv().is_err());
    }

    /// A side chain of `count` blocks off `canonical[fork]` (the fork block's descendants), as
    /// blocks, with the total difficulty of the fork block.
    fn side_blocks(
        canonical: &[SealedHeader],
        fork: usize,
        count: usize,
        block_time: u64,
    ) -> (Vec<SealedBlock<Block>>, U256) {
        let side = valid_chain(Some(&canonical[fork]), count, block_time, 1);
        (side.iter().map(own_block).collect(), total_difficulty(&canonical[..=fork]))
    }

    /// Connects `side`'s last block through the others, as a fetch of its ancestors delivers them.
    async fn connect_side(
        driver: &mut Driver<TestFactory, TestFullBlockClient>,
        side: &[SealedBlock<Block>],
        parent_td: U256,
    ) {
        let (tip, ancestors) = side.split_last().unwrap();
        let ancestors = ancestors.iter().rev().cloned().collect();
        let peer = PeerId::random();
        driver.import_connected(peer, tip.clone(), ancestors, parent_td, None).await.unwrap();
    }

    /// The total difficulty of `blocks` above a block of total difficulty `base`.
    fn td_above(base: U256, blocks: &[SealedBlock<Block>]) -> U256 {
        blocks.iter().fold(base, |td, block| td + block.difficulty())
    }

    #[tokio::test]
    async fn an_invalid_ancestor_offers_the_valid_ancestors_below_it() {
        // A heavier side chain off block 1 whose third block the engine rejects: the second
        // becomes the head, heavier than the local one.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let (side, base) = side_blocks(&canonical, 1, 4, FAST_BLOCK_TIME);
        assert!(td_above(base, &side[..2]) > total_difficulty(&canonical));
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) =
            driver(&canonical, &client, B256Set::from_iter([side[2].hash()]));

        connect_side(&mut driver, &side, base).await;

        let recorded_payloads = recorded.lock().unwrap().payloads.clone();
        assert_eq!(recorded_payloads, [side[0].hash(), side[1].hash(), side[2].hash()]);
        assert_eq!(heads(&recorded), [side[1].hash()]);
        assert!(driver.live.invalid().contains(&side[2].hash()));
    }

    #[tokio::test]
    async fn a_lighter_valid_prefix_is_not_offered_into_the_head() {
        // A side chain off block 1 as heavy per block as the canonical one: its first block is
        // lighter than the head, two blocks above it.
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let (side, base) = side_blocks(&canonical, 1, 3, STEADY_BLOCK_TIME);
        assert!(td_above(base, &side[..1]) < total_difficulty(&canonical));
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) =
            driver(&canonical, &client, B256Set::from_iter([side[1].hash()]));

        connect_side(&mut driver, &side, base).await;

        assert_eq!(recorded.lock().unwrap().payloads, [side[0].hash(), side[1].hash()]);
        assert!(heads(&recorded).is_empty());
    }

    #[tokio::test]
    async fn an_ancestor_the_precheck_refuses_offers_the_ancestors_below_it() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let (mut side, base) = side_blocks(&canonical, 1, 4, FAST_BLOCK_TIME);
        // A difficulty its parent does not give it.
        let difficulty = side[2].difficulty() + U256::from(1);
        let header = Header { difficulty, ..side[2].header().clone() };
        side[2] = own_block(&SealedHeader::seal_slow(header));
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());

        connect_side(&mut driver, &side, base).await;

        assert_eq!(recorded.lock().unwrap().payloads, [side[0].hash(), side[1].hash()]);
        assert_eq!(heads(&recorded), [side[1].hash()]);
        assert!(driver.live.invalid().contains(&side[2].hash()));
    }

    #[tokio::test]
    async fn an_ancestor_in_the_future_offers_the_ancestors_below_it() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let (mut side, base) = side_blocks(&canonical, 1, 4, FAST_BLOCK_TIME);
        let header = Header { timestamp: unix_now() + 3_600, ..side[2].header().clone() };
        side[2] = own_block(&SealedHeader::seal_slow(header));
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());

        connect_side(&mut driver, &side, base).await;

        assert_eq!(recorded.lock().unwrap().payloads, [side[0].hash(), side[1].hash()]);
        assert_eq!(heads(&recorded), [side[1].hash()]);
        // Nothing is judged: the block is valid moments later.
        assert!(!driver.live.invalid().contains(&side[2].hash()));
    }

    #[tokio::test]
    async fn an_ancestor_the_engine_buffers_or_answers_transiently_offers_the_ones_below_it() {
        // `SYNCING` drops the batch; a transient error postpones the tip.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let (side, base) = side_blocks(&canonical, 1, 4, FAST_BLOCK_TIME);
        let transient = EtcConsensusError::UncleAncestorsUnavailable {
            block: side[2].hash(),
            missing: side[2].parent_hash(),
        };
        let validation_error = ConsensusError::from(transient).to_string();
        let answers =
            [(PayloadStatusEnum::Syncing, 0), (PayloadStatusEnum::Invalid { validation_error }, 1)];
        for (answer, postponed) in answers {
            let client = TestFullBlockClient::default();
            let (mut driver, recorded, mut outcomes) =
                driver(&canonical, &client, B256Set::default());
            recorded.lock().unwrap().payload_answers.insert(side[2].hash(), answer.clone());

            connect_side(&mut driver, &side, base).await;

            let payloads = recorded.lock().unwrap().payloads.clone();
            assert_eq!(payloads, [side[0].hash(), side[1].hash(), side[2].hash()], "{answer:?}");
            assert_eq!(heads(&recorded), [side[1].hash()], "{answer:?}");
            assert_eq!(driver.live.postponed().len(), postponed, "{answer:?}");
            assert!(driver.live.invalid().is_empty(), "{answer:?}");
            assert!(outcomes.try_recv().is_err(), "{answer:?}");
        }
    }

    #[tokio::test]
    async fn an_ancestor_known_invalid_is_not_sent_and_the_ones_below_it_are_offered() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let (side, base) = side_blocks(&canonical, 1, 4, FAST_BLOCK_TIME);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = Origin::Peer(PeerId::random());
        driver.reject(peer, side[2].hash(), RejectReason::InvalidAncestor);

        connect_side(&mut driver, &side, base).await;

        assert_eq!(recorded.lock().unwrap().payloads, [side[0].hash(), side[1].hash()]);
        assert_eq!(heads(&recorded), [side[1].hash()]);
        let rejected = std::iter::from_fn(|| outcomes.try_recv().ok()).map(reject_reason).last();
        assert_eq!(
            rejected,
            Some(format!("invalid block {}: descends from an invalid block", side[3].hash()))
        );
    }

    #[tokio::test]
    async fn an_invalid_tip_offers_the_last_ancestor() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let (side, base) = side_blocks(&canonical, 1, 4, FAST_BLOCK_TIME);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) =
            driver(&canonical, &client, B256Set::from_iter([side[3].hash()]));

        connect_side(&mut driver, &side, base).await;

        assert_eq!(recorded.lock().unwrap().payloads.len(), 4);
        assert_eq!(heads(&recorded), [side[2].hash()]);
    }

    #[tokio::test]
    async fn a_deferred_tip_stays_the_deferred_block_after_its_ancestor_is_offered() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let (side, base) = side_blocks(&canonical, 1, 4, FAST_BLOCK_TIME);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        recorded.lock().unwrap().syncing.insert(side[3].hash());

        connect_side(&mut driver, &side, base).await;

        assert_eq!(heads(&recorded), [side[3].hash(), side[2].hash()]);
        let tip = (side[3].hash(), td_above(base, &side), side[3].number());
        assert_eq!(*driver.live.deferred(), Some(tip));
    }

    #[tokio::test]
    async fn an_ancestor_at_a_full_tie_with_the_head_tosses_the_coin_once() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let (side, base) = side_blocks(&canonical, 2, 2, STEADY_BLOCK_TIME);
        assert_eq!(td_above(base, &side[..1]), total_difficulty(&canonical));
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) =
            driver(&canonical, &client, B256Set::from_iter([side[1].hash()]));
        let tosses = Arc::new(AtomicUsize::new(0));
        let counted = tosses.clone();
        *driver.live.coin_mut() = Box::new(move || counted.fetch_add(1, Ordering::Relaxed) == 0);

        connect_side(&mut driver, &side, base).await;

        assert_eq!(heads(&recorded), [side[0].hash()]);
        assert_eq!(tosses.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn an_invalid_child_of_a_known_side_block_offers_nothing() {
        // The side block was compared with the head when it came in.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let (side, base) = side_blocks(&canonical, 1, 2, FAST_BLOCK_TIME);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) =
            driver(&canonical, &client, B256Set::from_iter([side[1].hash()]));
        let peer = Origin::Peer(PeerId::random());
        let parent = Some(canonical[1].clone());
        driver.import(peer, side[0].clone(), base, parent, None, true).await.unwrap();
        let heads_before = heads(&recorded);

        let parent = Some(side[0].clone_sealed_header());
        let parent_td = td_above(base, &side[..1]);
        driver.import(peer, side[1].clone(), parent_td, parent, None, true).await.unwrap();

        assert_eq!(heads(&recorded), heads_before);
        assert!(driver.live.invalid().contains(&side[1].hash()));
    }

    #[tokio::test]
    async fn fetches_run_alongside_the_loop_and_are_not_duplicated() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();
        let next = valid_chain(Some(&canonical[2]), 2, STEADY_BLOCK_TIME, 0);
        for header in &next {
            client.insert(header.clone(), BlockBody::default());
        }

        // Announcing a block with an unknown parent starts a fetch and returns at once; a second
        // announcement of the same block while it is in flight starts none.
        let announcement = announce(peer, &next[1], head_td + total_difficulty(&next));
        driver.on_announcement(announcement.clone()).await;
        assert_eq!(driver.fetch_state.fetching().len(), 1);
        assert_eq!(driver.fetch_state.fetches().len(), 1);
        driver.on_announcement(announcement).await;
        assert_eq!(driver.fetch_state.fetches().len(), 1);
        assert!(recorded.lock().unwrap().payloads.is_empty());

        // The loop imports the fetched blocks when the fetch completes.
        let fetched = driver.fetch_state.next_fetched().await.unwrap();
        driver.on_fetched(fetched).await;
        assert!(driver.fetch_state.fetching().is_empty());
        assert_eq!(recorded.lock().unwrap().payloads, [next[0].hash(), next[1].hash()]);
        assert_eq!(recorded.lock().unwrap().forkchoices, [forkchoice_state(next[1].hash())]);
    }

    #[tokio::test]
    async fn peers_without_total_difficulty_are_not_sync_sources() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();
        let far = valid_chain(Some(&canonical[2]), 2, STEADY_BLOCK_TIME, 0);
        driver.on_peer_event(session(peer, &far[1], None)).await;
        assert!(driver.peer_state.peers().is_empty());
        assert!(recorded.lock().unwrap().forkchoices.is_empty());

        driver.on_peer_event(session(peer, &far[1], Some(U256::from(1)))).await;
        assert_eq!(driver.peer_state.peers().len(), 1);
        driver.on_peer_event(PeerEvent::SessionClosed { peer_id: peer, reason: None }).await;
        assert!(driver.peer_state.peers().is_empty());
    }

    #[tokio::test]
    async fn a_head_nobody_serves_does_not_block_the_event_loop() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let stalled = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 5).remove(0);
        let next = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 6).remove(0);
        let client = StallingClient {
            client: TestFullBlockClient::default(),
            stalled: B256Set::from_iter([stalled.hash()]),
        };
        for header in &canonical {
            client.client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded, _outcomes) =
            driver_over(&canonical, u64::MAX, client, B256Set::default(), B256Set::default());
        let (slow, other) = (PeerId::random(), PeerId::random());

        // The peer's head is not served: the handler would wait out FETCH_TIMEOUT if it fetched
        // the header itself. It returns at once and leaves the fetch running.
        timeout(
            Duration::from_secs(5),
            driver.on_peer_event(session(slow, &stalled, Some(head_td + U256::from(100)))),
        )
        .await
        .expect("the handler waited for the network");
        assert_eq!(*driver.sync.resolving(), Some(stalled.hash()));
        assert_eq!(driver.sync.resolutions().len(), 1);

        // Another peer's announcement is processed meanwhile.
        timeout(
            Duration::from_secs(5),
            driver.on_announcement(announce(other, &next, head_td + next.difficulty)),
        )
        .await
        .expect("the announcement waited for the resolution");
        assert_eq!(recorded.lock().unwrap().forkchoices, [forkchoice_state(next.hash())]);
        assert_eq!(driver.td.header_td(next.hash()).unwrap(), Some(head_td + next.difficulty));

        // The resolution is still waiting for the head.
        assert!(driver.sync.next_resolved().now_or_never().is_none());
        assert_eq!(driver.sync.resolutions().len(), 1);
        assert_eq!(*driver.sync.resolving(), Some(stalled.hash()));
        assert!(driver.sync.sync_target().is_none());
    }

    #[tokio::test]
    async fn at_most_one_sync_resolution_is_in_flight() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let first = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 1).remove(0);
        let second = valid_chain(Some(&first), 1, STEADY_BLOCK_TIME, 1).remove(0);
        let client = TestFullBlockClient::default();
        for header in [&first, &second] {
            client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let first_td = head_td + first.difficulty;
        let second_td = first_td + second.difficulty;
        let (lighter, heavier) = (PeerId::random(), PeerId::random());

        // Two peers connect back to back, the second with a heavier head: the second does not
        // start a resolution of its own while the first one is in flight.
        driver.on_peer_event(session(lighter, &first, Some(first_td))).await;
        assert_eq!(*driver.sync.resolving(), Some(first.hash()));
        driver.on_peer_event(session(heavier, &second, Some(second_td))).await;
        assert_eq!(*driver.sync.resolving(), Some(first.hash()));
        assert_eq!(driver.sync.resolutions().len(), 1);

        // The first resolution syncs to its head; the heavier head waits for the next tick.
        driver.settle().await;
        assert_eq!(recorded.lock().unwrap().forkchoices, [forkchoice_state(first.hash())]);
        assert!(driver.sync.resolving().is_none());
        driver.on_tick().await;
        assert_eq!(*driver.sync.resolving(), Some(second.hash()));
        assert_eq!(driver.sync.resolutions().len(), 1);
        driver.settle().await;
        assert_eq!(
            recorded.lock().unwrap().forkchoices,
            [forkchoice_state(first.hash()), forkchoice_state(second.hash())]
        );
    }

    #[tokio::test]
    async fn a_block_with_a_known_parent_and_a_wrong_number_never_reaches_the_engine() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();

        // A child of the head that claims a far higher number: the engine would verify its seal
        // (and build the epoch cache of that number) before it looked at the parent.
        let mut header =
            valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 0).remove(0).unseal();
        header.number += 5000;
        let bad = SealedHeader::seal_slow(header);
        deliver(&mut driver, announce(peer, &bad, head_td + bad.difficulty)).await;

        assert!(recorded.lock().unwrap().payloads.is_empty(), "the block reached the engine");
        assert!(recorded.lock().unwrap().forkchoices.is_empty());
        let outcome = outcomes.try_recv().unwrap();
        assert_eq!(outcome.peer, peer);
        assert!(reject_reason(outcome).starts_with(&format!("invalid block {}:", bad.hash())));
        assert!(driver.live.invalid().contains(&bad.hash()));
        assert!(outcomes.try_recv().is_err());
        assert_eq!(driver.td.header_td(bad.hash()).unwrap(), None);
    }

    #[tokio::test]
    async fn precheck_applies_the_parent_rules_when_the_parent_is_at_hand() {
        // The ancestors of `import_connected` go through the same method with the previous block
        // of the batch as parent. They cannot be driven through a fetch here: the fetch client
        // already validates a batch's internal links and retries until it gets a valid one.
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (driver, _recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let parent = &canonical[3];
        let child = valid_chain(Some(parent), 1, STEADY_BLOCK_TIME, 1).remove(0);
        let block = |header: SealedHeader| {
            SealedBlock::new_unchecked(
                Block { header: header.clone_header(), body: BlockBody::default() },
                header.hash(),
            )
        };

        assert!(driver.precheck(&block(child.clone()), Some(parent)).unwrap().is_ok());

        let mut header = child.clone_header();
        header.difficulty += U256::from(1);
        let wrong_difficulty = block(SealedHeader::seal_slow(header));
        assert_matches!(
            driver.precheck(&wrong_difficulty, Some(parent)).unwrap(),
            Err(RejectReason::Header(_))
        );

        let mut header = child.clone_header();
        header.number += 1;
        let wrong_number = block(SealedHeader::seal_slow(header));
        assert_matches!(
            driver.precheck(&wrong_number, Some(parent)).unwrap(),
            Err(RejectReason::Header(_))
        );
        // Without the parent the same block is judged by its distance to the head only.
        assert!(driver.precheck(&wrong_number, None).unwrap().is_ok());
    }

    #[tokio::test]
    async fn precheck_applies_the_window_even_when_the_parent_is_at_hand() {
        // Every historic canonical block is a known parent, so the parent rules alone would let a
        // child of a block in any old epoch through to the engine, which verifies its seal first.
        let canonical = valid_chain(None, MAX_ANCESTORS as usize + 20, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (driver, _recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let head = canonical.last().unwrap().number;
        let block = |header: SealedHeader| {
            SealedBlock::new_unchecked(
                Block { header: header.clone_header(), body: BlockBody::default() },
                header.hash(),
            )
        };
        let child_of = |parent: &SealedHeader, salt: u64| {
            block(valid_chain(Some(parent), 1, STEADY_BLOCK_TIME, salt).remove(0))
        };

        // A valid child of a parent more than `MAX_ANCESTORS` below the head: outside the window.
        let old_parent = &canonical[2];
        assert!(old_parent.number + MAX_ANCESTORS < head);
        let old = child_of(old_parent, 1);
        assert!(driver
            .consensus
            .validate_header_against_parent(old.sealed_header(), old_parent)
            .is_ok());
        assert_matches!(
            driver.precheck(&old, Some(old_parent)).unwrap(),
            Err(RejectReason::OutsideWindow { number, head: h }) if number == old.number() && h == head
        );

        // The edge: a child whose number is exactly `MAX_ANCESTORS` below the head is inside, one
        // block lower is outside.
        let edge_parent = &canonical[(head - MAX_ANCESTORS - 1) as usize];
        let edge = child_of(edge_parent, 2);
        assert_eq!(edge.number() + MAX_ANCESTORS, head);
        assert!(driver.precheck(&edge, Some(edge_parent)).unwrap().is_ok());
        let below_parent = &canonical[(head - MAX_ANCESTORS - 2) as usize];
        let below = child_of(below_parent, 3);
        assert_matches!(
            driver.precheck(&below, Some(below_parent)).unwrap(),
            Err(RejectReason::OutsideWindow { .. })
        );

        // A child of a block 10 below the head is inside the window.
        let near_parent = &canonical[(head - 10) as usize];
        assert!(driver.precheck(&child_of(near_parent, 4), Some(near_parent)).unwrap().is_ok());

        // The parent rules still come first: a wrong difficulty on an old parent is a header error.
        let mut header = valid_chain(Some(old_parent), 1, STEADY_BLOCK_TIME, 5).remove(0).unseal();
        header.difficulty += U256::from(1);
        let wrong = block(SealedHeader::seal_slow(header));
        assert_matches!(
            driver.precheck(&wrong, Some(old_parent)).unwrap(),
            Err(RejectReason::Header(_))
        );
    }

    #[tokio::test]
    async fn a_block_on_an_old_canonical_parent_never_reaches_the_engine() {
        let canonical = valid_chain(None, MAX_ANCESTORS as usize + 20, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();

        // A child of block 3 that follows the parent rules: the engine would verify its seal at a
        // historic epoch (building that cache) before it looked at the head.
        let old = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 1).remove(0);
        deliver(&mut driver, announce(peer, &old, head_td)).await;

        assert!(recorded.lock().unwrap().payloads.is_empty(), "the block reached the engine");
        assert!(recorded.lock().unwrap().forkchoices.is_empty());
        // The window is a property of the local head, not of the block: nothing is cached as
        // invalid, and the peer is not reported (the network block import ignores such blocks
        // without a penalty too: an honest peer may announce a stale uncle).
        assert!(
            outcomes.try_recv().is_err(),
            "the peer was reported for a block outside the window"
        );
        assert!(!driver.live.invalid().contains(&old.hash()));
        assert_eq!(driver.td.header_td(old.hash()).unwrap(), None);

        // A child of a block 10 below the head is still imported.
        let near = valid_chain(Some(&canonical[canonical.len() - 11]), 1, STEADY_BLOCK_TIME, 2)
            .remove(0);
        deliver(&mut driver, announce(peer, &near, head_td)).await;
        assert_eq!(recorded.lock().unwrap().payloads, [near.hash()]);
    }

    #[tokio::test]
    async fn an_ancestor_outside_the_window_is_dropped_before_the_engine() {
        // The ancestors of a connected block go through the same precheck as the block. The fetch
        // cannot deliver ancestors this far from the head (Reth's `FullBlockClient` retries a bad
        // batch for ever), so its outcome is built by hand and handed to `on_fetched`.
        let canonical = valid_chain(None, MAX_ANCESTORS as usize + 20, STEADY_BLOCK_TIME, 0);
        let head = canonical.last().unwrap();
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();
        let block = |header: &SealedHeader| {
            SealedBlock::new_unchecked(
                Block { header: header.clone_header(), body: BlockBody::default() },
                header.hash(),
            )
        };

        // A branch of three blocks on canonical block 2, which the node knows, and the announced
        // block on top of it. Every link obeys the parent rules, so the window is the only rule
        // the ancestors break (blocks 3 to 5 against a head more than `MAX_ANCESTORS` above them).
        let parent = &canonical[2];
        let branch = valid_chain(Some(parent), 4, STEADY_BLOCK_TIME, 1);
        let (ancestors, announced) = (&branch[..3], &branch[3]);
        for (ancestor, below) in ancestors.iter().zip([parent, &branch[0], &branch[1]]) {
            assert!(driver.consensus.validate_header_against_parent(ancestor, below).is_ok());
        }
        assert!(driver.consensus.validate_header_against_parent(announced, &branch[2]).is_ok());
        assert!(announced.number + MAX_ANCESTORS < head.number, "the branch is inside the window");
        assert!(driver.has_block(parent.hash()).unwrap());
        let parent_td = driver.td.header_td(parent.hash()).unwrap().unwrap();
        let fetched = Fetched {
            peer,
            hash: announced.hash(),
            announced: None,
            kind: FetchKind::Ancestors,
            outcome: FetchOutcome::Connected {
                block: block(announced),
                // Newest first, as `fetch_ancestors` returns them.
                ancestors: ancestors.iter().rev().map(block).collect(),
                parent_td,
            },
        };

        driver.on_fetched(fetched).await;

        // The oldest ancestor is the first one checked, and is the one that fails. Nothing reached
        // the engine, which would have built the Etchash epoch cache of the old height to check
        // the seal before it looked at the parent.
        assert!(recorded.lock().unwrap().payloads.is_empty(), "an ancestor reached the engine");
        assert!(recorded.lock().unwrap().forkchoices.is_empty());
        // The oldest ancestor is the one that failed the window. That is the local head's doing,
        // not the block's: no hash is cached as invalid and nobody is reported.
        for header in &branch {
            assert!(!driver.live.invalid().contains(&header.hash()), "{}", header.number);
        }
        assert!(outcomes.try_recv().is_err(), "the peer was reported for the window");
        for header in &branch {
            assert_eq!(driver.td.header_td(header.hash()).unwrap(), None, "{}", header.number);
        }
    }

    #[tokio::test]
    async fn a_block_on_a_side_parent_must_be_inside_the_window_around_the_head() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();

        // A side-branch parent the provider does not see but whose total difficulty is stored,
        // as one the driver inserted earlier.
        let side_parent = B256::repeat_byte(0x55);
        driver.td.insert(side_parent, head_td).unwrap();
        driver.live.record_inserted(side_parent);
        let on_side = |number: u64, nonce: u64| {
            let header = Header {
                parent_hash: side_parent,
                number,
                difficulty: U256::from(1),
                nonce: nonce.into(),
                ommers_hash: alloy_consensus::EMPTY_OMMER_ROOT_HASH,
                transactions_root: alloy_consensus::EMPTY_ROOT_HASH,
                ..Default::default()
            };
            SealedHeader::seal_slow(header)
        };

        // Far above the head: not sent to the engine, and neither cached as invalid nor reported:
        // the window is a property of the local head, not of the block.
        let far = on_side(canonical[3].number + MAX_ANCESTORS + 2, 1);
        deliver(&mut driver, announce(peer, &far, head_td)).await;
        assert!(recorded.lock().unwrap().payloads.is_empty(), "a far block reached the engine");
        assert!(outcomes.try_recv().is_err(), "the peer was reported for the window");
        assert!(!driver.live.invalid().contains(&far.hash()));

        // Inside the window: sent to the engine.
        let near = on_side(canonical[3].number + 1, 2);
        deliver(&mut driver, announce(peer, &near, head_td)).await;
        assert_eq!(recorded.lock().unwrap().payloads, [near.hash()]);
    }

    /// A canonical chain of 40 blocks and a heavier fork of 11 blocks that attaches 10 blocks
    /// below its head (at block 29): one block more of the same difficulty. `client` serves the
    /// fork's chain (the fork and the canonical blocks up to the fork point), because the test
    /// client cannot tell canonical blocks above the fork point from the fork's.
    fn heavier_fork(client: &TestFullBlockClient) -> (Vec<SealedHeader>, Vec<SealedHeader>) {
        let canonical = valid_chain(None, 40, FAST_BLOCK_TIME, 0);
        let fork = valid_chain(Some(&canonical[29]), 11, FAST_BLOCK_TIME, 1);
        for header in canonical[..=29].iter().chain(&fork) {
            client.insert(header.clone(), BlockBody::default());
        }
        let fork_td = total_difficulty(&canonical[..=29]) + total_difficulty(&fork);
        assert!(fork_td > total_difficulty(&canonical));
        (canonical, fork)
    }

    /// Whether the mocked engine received a forkchoice update naming one of `headers`.
    fn named(recorded: &Mutex<Recorded>, headers: &[SealedHeader]) -> bool {
        recorded
            .lock()
            .unwrap()
            .forkchoices
            .iter()
            .any(|state| headers.iter().any(|h| h.hash() == state.head_block_hash))
    }

    #[tokio::test]
    async fn a_longer_but_lighter_fork_is_not_followed() {
        // The canonical difficulty rises block by block for 1500 blocks. A fork attaching 10 blocks
        // below the head lowers it with 15 minute gaps: one block longer but with less work, and
        // its peer claims more than the local head has. The claim must not decide.
        let canonical = valid_chain(None, 1500, FAST_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let fork = valid_chain(Some(&canonical[1489]), 11, 900, 1);
        let head = canonical.last().unwrap();
        let tip = fork.last().unwrap();
        assert_eq!(tip.number, head.number + 1);
        let fork_td = total_difficulty(&canonical[..=1489]) + total_difficulty(&fork);
        assert!(fork_td < head_td, "the fork is not lighter");
        let client = TestFullBlockClient::default();
        for header in canonical[..=1489].iter().chain(&fork) {
            client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded, _outcomes) =
            driver_over(&canonical, u64::MAX, client, B256Set::default(), B256Set::default());
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(head_td + U256::from(1)))).await;
        driver.settle().await;

        assert!(!named(&recorded, &fork), "a fork block was named by a forkchoice update");
        assert!(recorded.lock().unwrap().forkchoices.is_empty());
        assert!(
            driver.sync.unavailable().contains_key(&tip.hash()),
            "the claimed head is not cooling down"
        );
        assert_eq!(*driver.sync.sync_target(), None);
        // It is not asked for again while it cools down.
        assert!(driver.catch_up_target().unwrap().is_none());
    }

    #[tokio::test]
    async fn a_heavier_fork_is_followed_after_its_work_is_verified() {
        let client = TestFullBlockClient::default();
        let (canonical, fork) = heavier_fork(&client);
        let head_td = total_difficulty(&canonical);
        let (mut driver, recorded, _outcomes) =
            driver_over(&canonical, u64::MAX, client, B256Set::default(), B256Set::default());
        let tip = fork.last().unwrap();
        let peer = PeerId::random();

        // The peer claims barely more than the local head, much less than the fork has: the
        // verified work decides.
        driver.on_peer_event(session(peer, tip, Some(head_td + U256::from(1)))).await;
        driver.settle().await;

        assert_eq!(recorded.lock().unwrap().forkchoices, [forkchoice_state(tip.hash())]);
        assert!(!driver.sync.unavailable().contains_key(&tip.hash()));
        assert_eq!(*driver.sync.sync_target(), None);
    }

    #[tokio::test]
    async fn an_extension_is_followed_without_a_td_claim_being_trusted() {
        // A peer 2000 blocks ahead claims one unit more total difficulty than the local head has,
        // a fraction of what its chain carries. The walk down from its head reaches the local head
        // and that is all the proof an extension needs.
        let canonical = valid_chain(None, 5, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let extension = valid_chain(Some(&canonical[4]), 2000, STEADY_BLOCK_TIME, 1);
        let tip = extension.last().unwrap();
        let client = TestFullBlockClient::default();
        for header in canonical.iter().chain(&extension) {
            client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded, _outcomes) =
            driver_over(&canonical, u64::MAX, client, B256Set::default(), B256Set::default());
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(head_td + U256::from(1)))).await;
        driver.settle().await;

        assert_eq!(recorded.lock().unwrap().forkchoices, [forkchoice_state(tip.hash())]);
        assert!(!driver.sync.unavailable().contains_key(&tip.hash()));
    }

    /// A canonical chain of 3 blocks and an extension of its head by 5 blocks, within one chunk,
    /// served by `client` together with the canonical chain (the walk fetches the local head
    /// too). Returns both and the extension's real total difficulty.
    fn extension_of_the_head(
        client: &TestFullBlockClient,
    ) -> (Vec<SealedHeader>, Vec<SealedHeader>, U256) {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let extension = valid_chain(Some(&canonical[2]), 5, STEADY_BLOCK_TIME, 1);
        for header in canonical.iter().chain(&extension) {
            client.insert(header.clone(), BlockBody::default());
        }
        let real_td = total_difficulty(&canonical) + total_difficulty(&extension);
        (canonical, extension, real_td)
    }

    #[tokio::test]
    async fn an_extension_whose_claim_exceeds_its_work_is_refused() {
        let client = TestFullBlockClient::default();
        let (canonical, extension, real_td) = extension_of_the_head(&client);
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let tip = extension.last().unwrap();
        let peer = PeerId::random();

        // The chain on the local head carries `real_td`; the peer claims one unit more, enough
        // to win the ranking of the peers, which is the claim's only use.
        driver.on_peer_event(session(peer, tip, Some(real_td + U256::from(1)))).await;
        driver.settle().await;

        assert!(!named(&recorded, &extension), "an extension was named by a forkchoice update");
        assert!(recorded.lock().unwrap().forkchoices.is_empty());
        assert!(
            driver.sync.unavailable().contains_key(&tip.hash()),
            "the claimed head is not cooling"
        );
        assert!(driver.peer_state.is_peer_cooling(&peer), "the peer is not cooling");
        assert_eq!(*driver.sync.sync_target(), None);
        assert!(driver.catch_up_target().unwrap().is_none());
    }

    /// An extension of `canonical`'s head by `count` blocks whose last header obeys the parent
    /// rules but fails the header rules on its own (extra data over the limit, standing in for a
    /// forged seal: the test consensus checks none). Returns the extension and its total
    /// difficulty above the local head; `client` serves it.
    fn extension_with_a_bad_tip(
        client: &TestFullBlockClient,
        canonical: &[SealedHeader],
        count: usize,
    ) -> (Vec<SealedHeader>, U256) {
        let mut extension =
            valid_chain(canonical.last(), count, STEADY_BLOCK_TIME, 1);
        let mut header = extension.pop().unwrap().clone_header();
        header.extra_data = vec![0u8; 33].into();
        extension.push(SealedHeader::seal_slow(header));
        for header in canonical.iter().chain(&extension) {
            client.insert(header.clone(), BlockBody::default());
        }
        let tip = extension.last().unwrap();
        assert!(test_consensus().validate_header(tip).is_err());
        assert!(!Consensus::<Block>::is_transient_error(
            &*test_consensus(),
            &test_consensus().validate_header(tip).unwrap_err()
        ));
        (extension.clone(), total_difficulty(&extension))
    }

    #[tokio::test]
    async fn a_head_far_above_the_local_head_is_seal_checked_before_it_is_named() {
        // The peer's head is 1100 blocks above the local head: far, so not checked when fetched,
        // and within a chunk, so it is the update's target. Only the header itself is invalid: the
        // walk proves an extension, and the target's own check must still stop it.
        let canonical = valid_chain(None, 5, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (extension, extension_td) = extension_with_a_bad_tip(&client, &canonical, 1100);
        let tip = extension.last().unwrap();
        assert!(tip.number > canonical[4].number + MAX_ANCESTORS + 1);
        let (mut driver, recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();

        // The exact work: the claim passes every other check.
        driver
            .on_peer_event(session(peer, tip, Some(total_difficulty(&canonical) + extension_td)))
            .await;
        driver.settle().await;

        assert!(!named(&recorded, &extension), "a head failing the header rules was named");
        assert!(recorded.lock().unwrap().forkchoices.is_empty());
        assert!(driver.peer_state.is_peer_cooling(&peer), "the peer is not cooling");
        assert_eq!(*driver.sync.sync_target(), None);
        assert!(driver.live.invalid().contains(&tip.hash()));
        assert!(outcomes.try_recv().unwrap().result.is_err());
    }

    #[tokio::test]
    async fn a_head_on_an_old_canonical_parent_with_a_forged_difficulty_is_never_named() {
        // The peer's head builds on canonical block 3 of a 20-block chain, so it is not checked when
        // fetched. Its parent's total difficulty is known, so no walk proves it, and its difficulty
        // is the peer's word: the parent rules must catch it before it is added to the parent's.
        let canonical = valid_chain(None, 20, STEADY_BLOCK_TIME, 0);
        let honest = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 1).remove(0);
        assert_eq!(
            honest.difficulty,
            test_consensus().next_difficulty(canonical[3].header(), honest.timestamp)
        );
        let mut forged = honest.clone_header();
        forged.difficulty = U256::from(1) << 200;
        let forged = SealedHeader::seal_slow(forged);
        assert!(forged.difficulty > test_consensus().next_difficulty(canonical[3].header(), forged.timestamp));
        assert!(forged.number < canonical[19].number - MAX_UNCLE_DEPTH, "the head is near");
        // The client serves the forged header only: it shares its number with canonical block 4,
        // which the test client would resolve first.
        let client = TestFullBlockClient::default();
        client.insert(forged.clone(), BlockBody::default());
        let (mut driver, recorded, mut outcomes) =
            driver_over(&canonical, u64::MAX, client, B256Set::default(), B256Set::default());
        let peer = PeerId::random();
        let claimed = total_difficulty(&canonical) + forged.difficulty;

        driver.on_peer_event(session(peer, &forged, Some(claimed))).await;
        driver.settle().await;

        assert!(recorded.lock().unwrap().forkchoices.is_empty(), "a forged head was named");
        assert!(!named(&recorded, slice::from_ref(&forged)));
        assert!(driver.live.invalid().contains(&forged.hash()));
        assert!(
            driver.peer_state.is_peer_cooling(&peer)
                || !driver.peer_state.peers().contains_key(&peer),
            "the peer was neither removed nor cooling"
        );
        assert_eq!(*driver.sync.sync_target(), None);
        assert!(outcomes.try_recv().unwrap().result.is_err());
    }

    #[tokio::test]
    async fn a_far_head_whose_header_fails_the_rules_is_never_named() {
        // The head is 1100 blocks above the local head: a far head, one chunk. It fails the header
        // rules but obeys the parent rules, and every header of the chunk is checked before
        // anything is named: nothing is handed over, the head is rejected, nothing was sent.
        let canonical = valid_chain(None, 5, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (extension, extension_td) = extension_with_a_bad_tip(&client, &canonical, 1100);
        let tip = extension.last().unwrap();
        let (mut driver, recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();

        driver
            .on_peer_event(session(peer, tip, Some(total_difficulty(&canonical) + extension_td)))
            .await;
        driver.settle().await;

        assert!(recorded.lock().unwrap().forkchoices.is_empty(), "the head was named");
        assert_eq!(*driver.sync.sync_target(), None);
        assert!(driver.peer_state.is_peer_cooling(&peer), "the peer is not cooling");
        assert!(!driver.peer_state.peers().contains_key(&peer));
        assert!(driver.live.invalid().contains(&tip.hash()));
        assert!(outcomes.try_recv().unwrap().result.is_err());
        assert_eq!(slot(&driver), None);
    }

    #[tokio::test]
    async fn a_header_of_the_chunk_with_a_bad_seal_ends_the_sync_though_the_head_is_fine() {
        // The head is 8 blocks above the local head (far, with the threshold lowered), and block 7
        // of its chain has no valid seal (the policy checks one seal in seven) while obeying the
        // parent rules and the seal-free rules the walk applies. The head passes its own check,
        // so only the seal verification of the whole chunk stops the sync.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let chain = valid_chain(Some(&canonical[2]), 8, STEADY_BLOCK_TIME, 1);
        let spec = test_consensus().chain_spec().clone();
        let consensus = Arc::new(
            EtcConsensus::with_required(spec, RequiredBlocks::none())
                .with_seal_policy(SealCheckPolicy::Sampled { interval: 7, full_from: u64::MAX }),
        );
        let (bad, tip) = (&chain[4], chain.last().unwrap());
        assert_eq!(bad.number, 7);
        let error = consensus.validate_header(bad).unwrap_err();
        assert!(!Consensus::<Block>::is_transient_error(&*consensus, &error));
        assert!(consensus.validate_header(tip).is_ok());
        let client = TestFullBlockClient::default();
        for header in canonical.iter().chain(&chain) {
            client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded, mut outcomes) = driver_over_with(
            consensus,
            &canonical,
            u64::MAX,
            client,
            B256Set::default(),
            B256Set::default(),
        );
        *driver.sync.backfill_threshold_mut() = 3;
        let peer = PeerId::random();
        let work = total_difficulty(&canonical) + total_difficulty(&chain);

        driver.on_peer_event(session(peer, tip, Some(work))).await;
        driver.settle().await;

        assert!(recorded.lock().unwrap().forkchoices.is_empty(), "a bad chain was named");
        assert_eq!(*driver.sync.sync_target(), None);
        assert!(!driver.peer_state.peers().contains_key(&peer), "the peer is still a sync source");
        assert!(driver.peer_state.is_peer_cooling(&peer), "the peer is not cooling");
        // The hash of the bad header is rejected, and the claim cooled: the chain the head
        // commits to has a bad header.
        assert!(driver.live.invalid().contains(&bad.hash()));
        assert!(driver.sync.unavailable().contains_key(&tip.hash()));
        assert_eq!(
            reject_reason(outcomes.try_recv().unwrap()),
            format!("invalid block {}: {error}", bad.hash())
        );
        assert_eq!(slot(&driver), None);
    }

    #[tokio::test]
    async fn an_extension_whose_claim_is_its_exact_work_is_followed() {
        let client = TestFullBlockClient::default();
        let (canonical, extension, real_td) = extension_of_the_head(&client);
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let tip = extension.last().unwrap();
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(real_td))).await;
        driver.settle().await;

        assert_eq!(recorded.lock().unwrap().forkchoices, [forkchoice_state(tip.hash())]);
        assert!(!driver.sync.unavailable().contains_key(&tip.hash()));
        assert!(!driver.peer_state.is_peer_cooling(&peer));
    }

    #[tokio::test]
    async fn an_extension_is_refused_while_the_local_total_difficulty_is_not_indexed() {
        // Nothing of the local chain is indexed, so the extension's work is unknown: the hash
        // cools down, the peer does not (it did nothing wrong).
        let client = TestFullBlockClient::default();
        let (canonical, extension, _real_td) = extension_of_the_head(&client);
        let tip = extension.last().unwrap();
        let (mut driver, recorded, _outcomes) =
            driver_indexed(&canonical, 0, &client, B256Set::default());
        let peer = PeerId::random();
        let resolution = SyncRequest { peer, hash: tip.hash(), td: U256::from(1) };
        driver
            .peer_state
            .peers_mut()
            .insert(peer, PeerHead { td: U256::from(1), hash: tip.hash() });

        driver.start_resolution(resolution);
        driver.settle().await;

        assert!(recorded.lock().unwrap().forkchoices.is_empty());
        assert!(driver.sync.unavailable().contains_key(&tip.hash()));
        assert!(!driver.peer_state.is_peer_cooling(&peer));
        assert_eq!(*driver.sync.sync_target(), None);
    }

    #[tokio::test]
    async fn a_fork_whose_claim_exceeds_its_work_is_refused() {
        let client = TestFullBlockClient::default();
        let (canonical, fork) = heavier_fork(&client);
        let fork_td = total_difficulty(&canonical[..=29]) + total_difficulty(&fork);
        let (mut driver, recorded, _outcomes) =
            driver_over(&canonical, u64::MAX, client, B256Set::default(), B256Set::default());
        let tip = fork.last().unwrap();
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(fork_td + U256::from(1)))).await;
        driver.settle().await;

        assert!(!named(&recorded, &fork));
        assert!(driver.sync.unavailable().contains_key(&tip.hash()));
        assert!(driver.peer_state.is_peer_cooling(&peer));
        assert_eq!(*driver.sync.sync_target(), None);
    }

    #[tokio::test]
    async fn a_fork_whose_claim_is_its_exact_work_is_followed() {
        let client = TestFullBlockClient::default();
        let (canonical, fork) = heavier_fork(&client);
        let fork_td = total_difficulty(&canonical[..=29]) + total_difficulty(&fork);
        let (mut driver, recorded, _outcomes) =
            driver_over(&canonical, u64::MAX, client, B256Set::default(), B256Set::default());
        let tip = fork.last().unwrap();
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(fork_td))).await;
        driver.settle().await;

        assert_eq!(recorded.lock().unwrap().forkchoices, [forkchoice_state(tip.hash())]);
        assert!(!driver.peer_state.is_peer_cooling(&peer));
    }

    #[tokio::test]
    async fn a_fork_whose_headers_are_not_served_is_refused() {
        tokio::time::pause();
        let underlying = TestFullBlockClient::default();
        let (canonical, fork) = heavier_fork(&underlying);
        let tip = fork.last().unwrap();
        // The peers serve the head, which is asked for by hash, but none of the headers below it,
        // which the walk asks for by number: it gives up after `WALK_STALL`.
        let client = SilentRangesClient { client: underlying };
        let (mut driver, recorded, _outcomes) =
            driver_over(&canonical, u64::MAX, client, B256Set::default(), B256Set::default());
        let peer = PeerId::random();

        let started = Instant::now();
        driver
            .on_peer_event(session(peer, tip, Some(total_difficulty(&canonical) + U256::from(1))))
            .await;
        driver.settle().await;

        assert!(started.elapsed() >= WALK_STALL);
        assert!(!named(&recorded, &fork));
        assert!(driver.sync.unavailable().contains_key(&tip.hash()));
        assert_eq!(*driver.sync.sync_target(), None);
        // The peer stays a sync source, on cooldown: the head may simply be stale.
        assert!(driver.peer_state.peers().contains_key(&peer));
        assert!(driver.peer_state.is_peer_cooling(&peer));
    }

    #[tokio::test]
    async fn a_fork_deeper_than_the_verify_depth_is_refused() {
        // The fork attaches at block 29 under a head at block 39, 10 blocks down: a verify depth
        // of 10 reaches it, one of 9 does not.
        for (depth, followed) in [(10, true), (9, false)] {
            let client = TestFullBlockClient::default();
            let (canonical, fork) = heavier_fork(&client);
            let tip = fork.last().unwrap();
            let (mut driver, recorded, _outcomes) =
                driver_over(&canonical, u64::MAX, client, B256Set::default(), B256Set::default());
            *driver.sync.verify_depth_mut() = depth;
            let peer = PeerId::random();

            let claim = total_difficulty(&canonical) + U256::from(1);
            driver.on_peer_event(session(peer, tip, Some(claim))).await;
            driver.settle().await;

            assert_eq!(named(&recorded, &fork), followed, "verify depth {depth}");
            assert_eq!(
                driver.sync.unavailable().contains_key(&tip.hash()),
                !followed,
                "depth {depth}"
            );
        }
    }

    /// Runs [`chain::resolve_near`] for `target` over `client` with the executor and consensus of
    /// the tests, `max_depth` blocks below `store`'s local head, whose headers' seals are checked
    /// by `seals`.
    async fn near_with<C: HeadersClient<Header = Header> + Clone + 'static>(
        client: &C,
        (factory, store): &(TestFactory, TestStore),
        target: &SealedHeader,
        max_depth: u64,
        seals: Arc<dyn HeaderValidator<Header>>,
    ) -> Far {
        let link = pair(RequiredBlocks::none()).0;
        let resolver = Resolver {
            executor: TaskExecutor::test(),
            client: client.clone(),
            consensus: test_consensus(),
            provider: factory.clone(),
            store: store.clone(),
            seals,
            link,
            chunk: CHUNK,
            min_chunk: 1,
            trusted: RequiredBlocks::none(),
            max_fork_depth: MAX_FORK_DEPTH,
            probe: Arc::new(ClientProbe(client.clone())),
            view: SyncViewTx::default(),
            deep_walk: true,
            claimant: None,
        };
        let local = local_head_of(factory).unwrap();
        chain::resolve_near(&resolver, &local, target, None, max_depth).await
    }

    /// What [`chain::resolve_near`] proved about `target`, as a [`Descent`]: a total difficulty
    /// that is not indexed is a deferral.
    async fn work_of<C: HeadersClient<Header = Header> + Clone + 'static>(
        client: &C,
        stores: &(TestFactory, TestStore),
        target: &SealedHeader,
        max_depth: u64,
    ) -> Descent {
        match near_with(client, stores, target, max_depth, test_consensus()).await {
            Far::Proven { td, attached_at, .. } => {
                Descent::Proven(Proof { td, attached_at })
            }
            Far::Refused(reason) => Descent::Refused(reason),
            Far::TdUnknown | Far::LocalTdUnknown => Descent::Deferred("not indexed"),
            other => panic!("unexpected {other:?}"),
        }
    }

    /// A store of eight canonical blocks, all indexed.
    fn eight_canonical_blocks() -> (Vec<SealedHeader>, (TestFactory, TestStore)) {
        let canonical = valid_chain(None, 8, STEADY_BLOCK_TIME, 0);
        let (factory, store) = test_store();
        insert_canonical(&factory, &canonical);
        store.index_canonical(u64::MAX).unwrap();
        (canonical, (factory, store))
    }

    /// A provider whose in-memory head number is `.1`, whatever the database holds.
    #[derive(Clone)]
    struct EngineHead(TestFactory, u64);

    impl HeaderProvider for EngineHead {
        type Header = Header;

        fn header(&self, hash: B256) -> ProviderResult<Option<Header>> {
            self.0.header(hash)
        }

        fn header_by_number(&self, number: u64) -> ProviderResult<Option<Header>> {
            self.0.header_by_number(number)
        }

        fn headers_range(
            &self,
            range: impl std::ops::RangeBounds<u64>,
        ) -> ProviderResult<Vec<Header>> {
            self.0.headers_range(range)
        }

        fn sealed_header(&self, number: u64) -> ProviderResult<Option<SealedHeader>> {
            self.0.sealed_header(number)
        }

        fn sealed_headers_while(
            &self,
            range: impl std::ops::RangeBounds<u64>,
            predicate: impl FnMut(&SealedHeader) -> bool,
        ) -> ProviderResult<Vec<SealedHeader>> {
            self.0.sealed_headers_while(range, predicate)
        }
    }

    impl BlockHashReader for EngineHead {
        fn block_hash(&self, number: u64) -> ProviderResult<Option<B256>> {
            self.0.block_hash(number)
        }

        fn canonical_hashes_range(&self, start: u64, end: u64) -> ProviderResult<Vec<B256>> {
            self.0.canonical_hashes_range(start, end)
        }
    }

    impl BlockNumReader for EngineHead {
        fn chain_info(&self) -> ProviderResult<reth_chainspec::ChainInfo> {
            self.0.chain_info()
        }

        fn best_block_number(&self) -> ProviderResult<u64> {
            Ok(self.1)
        }

        fn last_block_number(&self) -> ProviderResult<u64> {
            self.0.last_block_number()
        }

        fn block_number(&self, hash: B256) -> ProviderResult<Option<u64>> {
            self.0.block_number(hash)
        }
    }

    #[test]
    fn the_head_is_the_engines_while_its_header_is_stored() {
        let (canonical, (factory, _)) = eight_canonical_blocks();
        let provider = EngineHead(factory, 5);
        assert_eq!(head_number(&provider).unwrap(), 5);
        assert_eq!(local_head_of(&provider).unwrap().hash(), canonical[5].hash());
    }

    #[test]
    fn the_head_is_the_databases_when_the_engines_header_is_gone() {
        let (canonical, (factory, _)) = eight_canonical_blocks();
        // A backfill unwound the chain below the engine's head of 1540.
        let provider = EngineHead(factory, 1540);
        assert_eq!(head_number(&provider).unwrap(), 7);
        assert_eq!(local_head_of(&provider).unwrap().hash(), canonical[7].hash());
    }

    #[tokio::test]
    async fn the_work_of_a_fork_is_the_stored_total_difficulty_plus_the_walked_headers() {
        let (canonical, stores) = eight_canonical_blocks();

        // Forks of 5 blocks and 1100 (two requests of headers, and a batch of the walk) attaching
        // to block 2, whose stored total difficulty includes its own difficulty and is not added
        // again. The peer serves the fork with the canonical blocks below it.
        for count in [5, 1100] {
            let fork = valid_chain(Some(&canonical[2]), count, FAST_BLOCK_TIME, 1);
            let client = TestFullBlockClient::default();
            for header in canonical[..=2].iter().chain(&fork) {
                client.insert(header.clone(), BlockBody::default());
            }
            let descent =
                work_of(&client, &stores, fork.last().unwrap(), FORK_VERIFY_DEPTH)
                    .await;
            let expected = total_difficulty(&canonical[..=2]) + total_difficulty(&fork);
            let proof = Proof { td: expected, attached_at: 2 };
            assert_eq!(descent, Descent::Proven(proof), "{count} blocks");
        }

        // A chain on the local head is an extension, however many requests it takes. Its work is
        // the local head's total difficulty plus the walked headers above the local head: the
        // local head's own difficulty is not added twice.
        let extension = valid_chain(Some(&canonical[7]), 1100, STEADY_BLOCK_TIME, 1);
        let client = TestFullBlockClient::default();
        for header in canonical.iter().chain(&extension) {
            client.insert(header.clone(), BlockBody::default());
        }
        let tip = extension.last().unwrap();
        assert_eq!(tip.number, 1107);
        let descent = work_of(&client, &stores, tip, FORK_VERIFY_DEPTH).await;
        let expected = total_difficulty(&canonical) + total_difficulty(&extension);
        let proof = Proof { td: expected, attached_at: 7 };
        assert_eq!(descent, Descent::Proven(proof));
    }

    #[tokio::test]
    async fn a_near_walk_keeps_the_hash_and_total_difficulty_of_each_walked_block() {
        let (canonical, stores) = eight_canonical_blocks();
        let fork = valid_chain(Some(&canonical[2]), 5, FAST_BLOCK_TIME, 1);
        let client = TestFullBlockClient::default();
        for header in canonical[..=2].iter().chain(&fork) {
            client.insert(header.clone(), BlockBody::default());
        }
        let tip = fork.last().unwrap();

        let far = near_with(&client, &stores, tip, FORK_VERIFY_DEPTH, test_consensus()).await;

        let Far::Proven { td, attached_at, walk } = far else { panic!("unexpected {far:?}") };
        let base = total_difficulty(&canonical[..=2]);
        assert_eq!((td, attached_at), (base + total_difficulty(&fork), 2));
        assert_eq!(*walk, Walk::of(base, &fork));
        let below_tip = (fork[3].hash(), td - tip.difficulty, fork[3].number);
        assert_eq!(walk.parent_of(tip.num_hash()), Some(below_tip));
    }

    #[tokio::test]
    async fn a_near_target_keeps_its_walk_and_a_chunk_no_longer_far_leaves_one() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let base = total_difficulty(&canonical[..1]);
        let fork = valid_chain(Some(&canonical[0]), 5, FAST_BLOCK_TIME, 1);
        let tip = fork.last().unwrap();
        let td = base + total_difficulty(&fork);
        let expected = Walk::of(base, &fork);
        let chunk_base = crate::link::ChunkBase { number: 0, hash: canonical[0].hash(), td: base };
        for chunked in [false, true] {
            let client = TestFullBlockClient::default();
            let (mut driver, recorded, _outcomes) =
                driver(&canonical, &client, B256Set::default());
            recorded.lock().unwrap().syncing.insert(tip.hash());
            let peer = PeerId::random();
            driver.peer_state.peers_mut().insert(peer, PeerHead { td, hash: tip.hash() });
            let proof = Proof { td, attached_at: 0 };
            let weighing = if chunked {
                let chunk = Chunk::new(chunk_base, fork.clone()).unwrap();
                Weighing::Chunk { proof, chunk }
            } else {
                Weighing::Walked(Descent::Proven(proof), Some(Arc::new(expected.clone())))
            };
            let outcome = ResolveOutcome::Target { hash: tip.hash(), number: tip.number, weighing };

            driver.on_head_resolved(peer, tip.hash(), td, outcome).await;

            let target = driver.sync.sync_target().clone().expect("a target");
            assert!(!target.has_chunk);
            assert_eq!(target.walk.as_deref(), Some(&expected), "chunked: {chunked}");
        }
    }

    #[tokio::test]
    async fn a_short_extension_does_not_download_below_the_local_head() {
        // A chain of 1,100 blocks on a local chain of 8, with a verify depth of 90,000 that
        // reaches below the genesis block: the headers below the local head are not asked for, they
        // were the whole of the walk's base.
        let (canonical, stores) = eight_canonical_blocks();
        let extension = valid_chain(Some(&canonical[7]), 1100, STEADY_BLOCK_TIME, 1);
        let client = RecordingClient::default();
        for header in canonical.iter().chain(&extension) {
            client.client.insert(header.clone(), BlockBody::default());
        }
        let tip = extension.last().unwrap();

        let descent = work_of(&client, &stores, tip, 90_000).await;

        let work = total_difficulty(&canonical) + total_difficulty(&extension);
        let proof = Proof { td: work, attached_at: 7 };
        assert_eq!(descent, Descent::Proven(proof));
        assert!(!client.requested.lock().unwrap().is_empty());
        assert_eq!(client.lowest_requested(), Some(canonical[7].number + 1));
    }

    #[tokio::test]
    async fn a_near_fork_downloads_each_header_once_across_its_legs() {
        // A fork of 1,100 blocks attaches at block 2 under a local head at block 7. Its first leg
        // goes down to the local head, the second continues below the lowest header held, so no
        // number is requested twice.
        let (canonical, stores) = eight_canonical_blocks();
        let fork = valid_chain(Some(&canonical[2]), 1100, FAST_BLOCK_TIME, 1);
        let client = RecordingClient::default();
        for header in canonical[..=2].iter().chain(&fork) {
            client.client.insert(header.clone(), BlockBody::default());
        }
        let tip = fork.last().unwrap();

        let descent = work_of(&client, &stores, tip, FORK_VERIFY_DEPTH).await;

        let work = total_difficulty(&canonical[..=2]) + total_difficulty(&fork);
        assert_eq!(
            descent,
            Descent::Proven(Proof { td: work, attached_at: 2 })
        );
        let numbers = requested_numbers(&client);
        assert!(each_once(&numbers), "{numbers:?}");
        // The fork's headers, the local head's number included (the fork replaces blocks 3 to 7).
        assert_eq!(numbers.iter().filter(|number| **number > 2).count(), fork.len() - 1);
    }

    #[tokio::test]
    async fn a_near_walk_checks_seals_lowest_first_only_after_linkage_and_a_forgery_costs_one() {
        let (canonical, stores) = eight_canonical_blocks();
        let fork = valid_chain(Some(&canonical[2]), 1100, FAST_BLOCK_TIME, 1);
        let tip = fork.last().unwrap();
        let client = TestFullBlockClient::default();
        for header in canonical[..=2].iter().chain(&fork) {
            client.insert(header.clone(), BlockBody::default());
        }

        // Every header the walk held is checked, once, at the numbers linkage fixed: from the
        // attachment's child to the head, none at or below the attachment.
        let seals = Arc::new(RecordingSeals::default());
        let far = near_with(&client, &stores, tip, FORK_VERIFY_DEPTH, seals.clone()).await;
        assert_matches!(far, Far::Proven { attached_at: 2, .. });
        let checked = seals.numbers.lock().unwrap().clone();
        assert_eq!(checked.first(), Some(&3), "the lowest header is checked first");
        assert_eq!(seals.checked(), (3..=tip.number).collect::<Vec<_>>());
        assert_eq!(checked.len(), fork.len(), "a seal was checked twice");

        // A chain forged except for its head costs one seal, the lowest header's.
        let forger = Arc::new(OnlyThisSeal { accepted: tip.hash(), calls: AtomicUsize::new(0) });
        let far = near_with(&client, &stores, tip, FORK_VERIFY_DEPTH, forger.clone()).await;
        let Far::Invalid { number, hash, .. } = far else { panic!("{far:?}") };
        assert_eq!((number, hash), (3, fork[0].hash()));
        assert_eq!(forger.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_near_head_that_is_not_linked_to_the_local_chain_costs_no_seal() {
        // Nobody serves the headers below the head: the walk gives up, and no seal was checked at
        // a number the peer chose.
        tokio::time::pause();
        let (canonical, stores) = eight_canonical_blocks();
        let fork = valid_chain(Some(&canonical[2]), 5, FAST_BLOCK_TIME, 1);
        let client = SilentRangesClient::default();
        for header in canonical[..=2].iter().chain(&fork) {
            client.client.insert(header.clone(), BlockBody::default());
        }
        let seals = Arc::new(RecordingSeals::default());
        let far =
            near_with(&client, &stores, fork.last().unwrap(), FORK_VERIFY_DEPTH, seals.clone())
                .await;
        assert_matches!(far, Far::Refused("headers unavailable"));
        assert!(seals.numbers.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_near_fork_that_is_not_heavier_than_the_local_head_is_refused_before_any_seal() {
        // The fork builds on block 2 with 5 slow blocks: it carries less work than the 5 blocks
        // it replaces. It is refused after the walk, and its seals are not paid for.
        let (canonical, stores) = eight_canonical_blocks();
        let fork = valid_chain(Some(&canonical[2]), 5, 900, 1);
        let client = TestFullBlockClient::default();
        for header in canonical[..=2].iter().chain(&fork) {
            client.insert(header.clone(), BlockBody::default());
        }
        let seals = Arc::new(RecordingSeals::default());
        let far =
            near_with(&client, &stores, fork.last().unwrap(), FORK_VERIFY_DEPTH, seals.clone())
                .await;
        assert_matches!(far, Far::Refused("verified chain is not heavier than the local head"));
        assert!(seals.numbers.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn the_target_being_on_the_local_chain_adds_nothing() {
        let (canonical, stores) = eight_canonical_blocks();
        let client = TestFullBlockClient::default();
        for header in &canonical {
            client.insert(header.clone(), BlockBody::default());
        }
        let head = &canonical[7];

        let descent = work_of(&client, &stores, head, 1).await;
        let proof = Proof { td: total_difficulty(&canonical), attached_at: 7 };
        assert_eq!(descent, Descent::Proven(proof));

        // A target on the local chain is its own attachment, whatever the depth: its stored total
        // difficulty is the proof (the driver's comparison with the local head refuses it).
        let descent = work_of(&client, &stores, &canonical[3], 4).await;
        let proof = Proof { td: total_difficulty(&canonical[..=3]), attached_at: 3 };
        assert_eq!(descent, Descent::Proven(proof));

        // A target at or below the lowest block the walk may attach to that is not on the local
        // chain is not above the depth, and nothing is downloaded for it.
        let sibling = valid_chain(Some(&canonical[2]), 1, FAST_BLOCK_TIME, 1).remove(0);
        assert_eq!(sibling.number, 3);
        let descent = work_of(&client, &stores, &sibling, 4).await;
        assert_eq!(descent, Descent::Refused("the target is not above the verify depth"));

        // The attachment block's total difficulty not being indexed leaves the work unknown.
        let unindexed = test_store();
        insert_canonical(&unindexed.0, &canonical);
        unindexed.1.index_canonical(0).unwrap();
        let descent = work_of(&client, &unindexed, head, 1).await;
        assert_eq!(descent, Descent::Deferred("not indexed"));
    }

    #[tokio::test]
    async fn a_walk_that_breaks_the_difficulty_rules_never_ends() {
        // The header downloader retries a response that fails the parent rules for ever, so a
        // descent that breaks the difficulty rules never delivers: the walk gives up after
        // `WALK_STALL`. The paused clock moves while the peers' answers are on their way.
        tokio::time::pause();
        let (canonical, stores) = eight_canonical_blocks();
        let stalled = Descent::Refused("headers unavailable");
        let walk = |fork: Vec<SealedHeader>| {
            let client = DelayedClient::default();
            for header in canonical[..=2].iter().chain(&fork) {
                client.client.insert(header.clone(), BlockBody::default());
            }
            let stores = stores.clone();
            async move {
                let tip = fork.last().unwrap().clone();
                work_of(&client, &stores, &tip, FORK_VERIFY_DEPTH).await
            }
        };

        // A header in the middle of the walk claims twice the difficulty the rules give it, and
        // the headers above it are re-linked to it.
        let fork = valid_chain(Some(&canonical[2]), 6, FAST_BLOCK_TIME, 1);
        let mut forged = fork[..3].to_vec();
        for (i, original) in fork[3..].iter().enumerate() {
            let mut header = original.clone_header();
            header.parent_hash = forged.last().unwrap().hash();
            if i == 0 {
                header.difficulty *= U256::from(2);
            }
            forged.push(SealedHeader::seal_slow(header));
        }
        let started = Instant::now();
        assert_eq!(walk(forged).await, stalled);
        assert!(started.elapsed() >= WALK_STALL, "the walk gave up early");

        // The first header the downloader delivers is held to the rules against the block above it,
        // a pair it never compares: one block with twice the difficulty is refused at once, not
        // after the stall.
        let mut header = valid_chain(Some(&canonical[2]), 1, FAST_BLOCK_TIME, 1)[0].clone_header();
        header.difficulty *= U256::from(2);
        let forged = SealedHeader::seal_slow(header);
        let started = Instant::now();
        assert_eq!(
            walk(vec![forged]).await,
            Descent::Refused("a header breaks the parent rules")
        );
        assert!(started.elapsed() < WALK_STALL, "the walk waited for the stall");

        // A response that does not link to the header it was asked below: the peers answer with a
        // chain of their own, for the head too.
        let fork = valid_chain(Some(&canonical[2]), 6, FAST_BLOCK_TIME, 1);
        let other = valid_chain(Some(&canonical[2]), 6, FAST_BLOCK_TIME, 2);
        let client = ScriptedClient {
            headers: other[..5].iter().rev().map(SealedHeader::clone_header).collect(),
        };
        let tip = fork.last().unwrap();
        let descent = work_of(&client, &stores, tip, FORK_VERIFY_DEPTH).await;
        assert_eq!(descent, stalled);
    }

    #[tokio::test]
    async fn a_walk_nobody_serves_is_refused_after_the_stall() {
        tokio::time::pause();
        let (canonical, stores) = eight_canonical_blocks();
        let fork = valid_chain(Some(&canonical[2]), 5, FAST_BLOCK_TIME, 1);
        let client = SilentRangesClient::default();
        for header in canonical[..=2].iter().chain(&fork) {
            client.client.insert(header.clone(), BlockBody::default());
        }
        let tip = fork.last().unwrap();

        // The head is served and the ranges below it never are: the walk waits, and gives up once
        // the clock has passed `WALK_STALL`. Nothing but the walk's own timer is pending, so the
        // paused clock jumps to it when the runtime is idle, and no time passes besides.
        let started = Instant::now();
        let descent = work_of(&client, &stores, tip, FORK_VERIFY_DEPTH).await;

        assert_eq!(descent, Descent::Refused("headers unavailable"));
        let elapsed = started.elapsed();
        assert!(elapsed >= WALK_STALL, "the walk gave up early: {elapsed:?}");
        assert!(
            elapsed < WALK_STALL + Duration::from_secs(1),
            "the walk gave up late: {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn a_walk_served_too_slowly_is_refused_when_its_rate_falls_under_the_floor() {
        // A peer serves a valid extension of 3,000 headers, one request of 1,000 every `WALK_STALL`
        // minus a second: no wait ever reaches the stall, so only the rate floor ends the walk. The
        // first window (the grace period) ends with 1,000 headers, far under it.
        tokio::time::pause();
        let (canonical, stores) = eight_canonical_blocks();
        let extension = valid_chain(Some(&canonical[7]), 3000, STEADY_BLOCK_TIME, 1);
        let client = DrippingClient::default();
        for header in canonical.iter().chain(&extension) {
            client.client.insert(header.clone(), BlockBody::default());
        }
        let tip = extension.last().unwrap();
        assert!(DRIP < WALK_STALL, "a single batch would stall");
        assert!(DRIP < WALK_RATE_WINDOW, "the first batch comes after the window");
        assert!(
            1_000 < WALK_MIN_RATE * WALK_RATE_WINDOW.as_secs(),
            "one batch in the window is not under the floor"
        );

        // The first batch arrives after `DRIP`, inside the first window; the window ends with the
        // walk waiting for the second.
        let started = Instant::now();
        let descent = work_of(&client, &stores, tip, FORK_VERIFY_DEPTH).await;

        assert_eq!(descent, Descent::Refused("headers too slow"));
        let elapsed = started.elapsed();
        assert!(elapsed >= WALK_RATE_WINDOW, "the walk gave up before the window: {elapsed:?}");
        assert!(
            elapsed < WALK_RATE_WINDOW + Duration::from_secs(1),
            "the walk gave up late: {elapsed:?}"
        );
    }

    /// A [`TestFullBlockClient`] that serves a peer on a schedule: the `k`th request by number is
    /// answered `at(k)` after the first one was made (k from 1), whatever the order the walk made
    /// them in. A header asked for by hash is served at once.
    #[derive(Clone)]
    struct PacedClient {
        client: TestFullBlockClient,
        at: Arc<dyn Fn(u32) -> Duration + Send + Sync>,
        start: Arc<Mutex<Option<Instant>>>,
        requests: Arc<AtomicUsize>,
    }

    impl std::fmt::Debug for PacedClient {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("PacedClient")
        }
    }

    impl PacedClient {
        fn new(at: impl Fn(u32) -> Duration + Send + Sync + 'static) -> Self {
            Self {
                client: TestFullBlockClient::default(),
                at: Arc::new(at),
                start: Arc::default(),
                requests: Arc::default(),
            }
        }
    }

    impl DownloadClient for PacedClient {
        fn report_bad_message(&self, peer_id: PeerId) {
            self.client.report_bad_message(peer_id)
        }

        fn num_connected_peers(&self) -> usize {
            self.client.num_connected_peers()
        }
    }

    impl HeadersClient for PacedClient {
        type Header = Header;
        type Output = HeadersFut;

        fn get_headers_with_priority(
            &self,
            request: HeadersRequest,
            priority: Priority,
        ) -> Self::Output {
            let response = self.client.get_headers_with_priority(request.clone(), priority);
            if matches!(request.start, BlockHashOrNumber::Hash(_)) {
                return Box::pin(response);
            }
            let served = self.requests.fetch_add(1, Ordering::SeqCst) as u32 + 1;
            let start = *self.start.lock().unwrap().get_or_insert_with(Instant::now);
            let due = start + (self.at)(served);
            Box::pin(async move {
                tokio::time::sleep_until(due).await;
                response.await
            })
        }
    }

    #[tokio::test]
    async fn a_walk_that_keeps_above_the_floor_is_not_cut_off_by_the_windows() {
        // 30,000 headers, a batch of 1,000 every 2.5 seconds (400 a second): the walk lasts 75
        // seconds, longer than a window, and every window holds more than the floor asks for.
        tokio::time::pause();
        let (canonical, stores) = eight_canonical_blocks();
        let extension = valid_chain(Some(&canonical[7]), 30_000, STEADY_BLOCK_TIME, 1);
        let client = PacedClient::new(|k| Duration::from_millis(2_500) * k);
        for header in canonical.iter().chain(&extension) {
            client.client.insert(header.clone(), BlockBody::default());
        }
        let tip = extension.last().unwrap();

        let started = Instant::now();
        let descent = work_of(&client, &stores, tip, FORK_VERIFY_DEPTH).await;

        assert_matches!(descent, Descent::Proven(_));
        assert!(started.elapsed() > WALK_RATE_WINDOW, "the walk ended inside the first window");
    }

    #[tokio::test]
    async fn a_walk_that_starts_fast_and_then_drips_is_cut_off_at_the_window_it_falls_under() {
        // The first window is served well above the floor (the grace), then a batch comes every 20
        // seconds. The second window is under the floor: the walk is refused at its end, not when
        // the span of the walk would run out.
        tokio::time::pause();
        let (canonical, stores) = eight_canonical_blocks();
        let extension = valid_chain(Some(&canonical[7]), 30_000, STEADY_BLOCK_TIME, 1);
        let client = PacedClient::new(|k| {
            if k <= 20 {
                Duration::from_millis(500) * k
            } else {
                Duration::from_secs(10 + 20 * u64::from(k - 20))
            }
        });
        for header in canonical.iter().chain(&extension) {
            client.client.insert(header.clone(), BlockBody::default());
        }
        let tip = extension.last().unwrap();

        let started = Instant::now();
        let descent = work_of(&client, &stores, tip, FORK_VERIFY_DEPTH).await;

        assert_eq!(descent, Descent::Refused("headers too slow"));
        let elapsed = started.elapsed();
        assert!(elapsed >= 2 * WALK_RATE_WINDOW, "the walk gave up early: {elapsed:?}");
        assert!(
            elapsed < 2 * WALK_RATE_WINDOW + Duration::from_secs(1),
            "the walk gave up late: {elapsed:?}"
        );
    }

    #[tokio::test]
    async fn a_fork_deeper_than_the_depth_cannot_be_linked_to_the_walks_base() {
        let underlying = TestFullBlockClient::default();
        let (canonical, fork) = heavier_fork(&underlying);
        let (factory, store) = test_store();
        insert_canonical(&factory, &canonical);
        store.index_canonical(u64::MAX).unwrap();
        let tip = fork.last().unwrap();

        // The fork builds on block 29 of 40: nine blocks of depth is one short.
        for (depth, attached) in [(10, Some(29)), (12, Some(29)), (9, None)] {
            let stores = (factory.clone(), store.clone());
            let descent = work_of(&underlying, &stores, tip, depth).await;
            match attached {
                Some(number) => {
                    let td = total_difficulty(&canonical[..=29]) + total_difficulty(&fork);
                    let proof = Proof { td, attached_at: number };
                    assert_eq!(descent, Descent::Proven(proof), "depth {depth}");
                }
                None => assert_eq!(
                    descent,
                    Descent::Refused("the fork attaches deeper than the verify depth"),
                    "depth {depth}"
                ),
            }
        }
    }

    #[tokio::test]
    async fn the_walk_reports_no_peer_for_responses_that_do_not_link() {
        // `the_unpenalised_client_drops_reports` shows what the wrapper does; this runs the walk
        // over a client that counts the reports it is given, so a downloader built with the raw
        // client instead of `Unpenalised(..)` fails here.
        tokio::time::pause();
        let (canonical, stores) = eight_canonical_blocks();
        let fork = valid_chain(Some(&canonical[2]), 6, FAST_BLOCK_TIME, 1);
        let tip = fork.last().unwrap();
        let served = DelayedClient::default();
        for header in canonical[..=2].iter().chain(&fork) {
            served.client.insert(header.clone(), BlockBody::default());
        }

        // A peer on another fork answers the first request by number with its own chain, which
        // does not link to the fork's tip; the retry is served the fork, and the walk is proven.
        let other = valid_chain(Some(&canonical[2]), 6, FAST_BLOCK_TIME, 2);
        let misled = Arc::new(AtomicBool::new(false));
        let client = Counted::new(MisledClient {
            client: served.clone(),
            wrong: other[..5].iter().rev().map(SealedHeader::clone_header).collect(),
            misled: misled.clone(),
        });
        let descent = work_of(&client, &stores, tip, FORK_VERIFY_DEPTH).await;
        assert!(misled.load(Ordering::SeqCst), "the response that does not link was never served");
        let work = total_difficulty(&canonical[..=2]) + total_difficulty(&fork);
        let proof = Proof { td: work, attached_at: 2 };
        assert_eq!(descent, Descent::Proven(proof));
        assert_eq!(client.reported(), 0, "a peer was penalised for a response that did not link");

        // A fork with a header in the middle that breaks a rule, the headers above it re-linked: it
        // claims twice the difficulty the rules give it, or carries extra data far over the limit
        // (the walk holds no such header, whatever the peer serves). The downloader rejects the
        // response over and over, so the walk stalls, and no peer is reported.
        let edits: [fn(&mut Header); 2] = [
            |header| header.difficulty *= U256::from(2),
            |header| header.extra_data = vec![0; 1 << 20].into(),
        ];
        for edit in edits {
            let mut forged = fork[..3].to_vec();
            for (i, original) in fork[3..].iter().enumerate() {
                let mut header = original.clone_header();
                header.parent_hash = forged.last().unwrap().hash();
                if i == 0 {
                    edit(&mut header);
                }
                forged.push(SealedHeader::seal_slow(header));
            }
            let forged_tip = forged.last().unwrap();
            let forged_client = DelayedClient::default();
            for header in canonical[..=2].iter().chain(&forged) {
                forged_client.client.insert(header.clone(), BlockBody::default());
            }
            let client = Counted::new(forged_client);
            let descent = work_of(&client, &stores, forged_tip, FORK_VERIFY_DEPTH).await;
            assert_eq!(descent, Descent::Refused("headers unavailable"));
            assert_eq!(client.reported(), 0, "a peer was penalised for a rule-breaking response");
        }
    }

    #[tokio::test]
    async fn the_unpenalised_client_drops_reports() {
        let inner = CountingClient::default();
        let wrapped = Unpenalised::new(inner.clone(), None, Arc::default());

        wrapped.report_bad_message(PeerId::random());
        wrapped.report_bad_message(PeerId::random());

        assert_eq!(inner.reported.load(Ordering::SeqCst), 0);
        // The rest of the client is the inner one's: peers are counted and headers are served.
        assert_eq!(wrapped.num_connected_peers(), 7);
        let header = valid_chain(None, 1, STEADY_BLOCK_TIME, 0).remove(0);
        inner.client.insert(header.clone(), BlockBody::default());
        let served = wrapped.get_headers(HeadersRequest::one(header.hash().into())).await;
        assert_eq!(served.unwrap().into_data(), [header.unseal()]);
        // A client used directly still reports.
        inner.report_bad_message(PeerId::random());
        assert_eq!(inner.reported.load(Ordering::SeqCst), 1);
    }

    /// A probe that aims only the walk's requests ([`ChainProbe::headers_of`]), answered from
    /// `claimant`, or at once with a dropped connection when the claimant is `gone`.
    #[derive(Debug, Default)]
    struct AimingProbe {
        claimant: TestFullBlockClient,
        gone: bool,
        aimed: AtomicUsize,
    }

    impl ChainProbe for AimingProbe {
        fn header_at(
            &self,
            _peer: PeerId,
            _head: &SealedHeader,
            _number: u64,
        ) -> BoxFuture<'static, Result<Header, ProbeFault>> {
            Box::pin(async { Err(ProbeFault::NoAnswer) })
        }

        fn header_numbered(
            &self,
            _peer: PeerId,
            _number: u64,
        ) -> BoxFuture<'static, Result<Header, ProbeFault>> {
            Box::pin(async { Err(ProbeFault::NoAnswer) })
        }

        fn headers_of(&self, _peer: PeerId, request: HeadersRequest) -> Option<AimedHeaders> {
            self.aimed.fetch_add(1, Ordering::SeqCst);
            if self.gone {
                return Some(Box::pin(async { Err(RequestError::ConnectionDropped) }));
            }
            Some(Box::pin(self.claimant.get_headers_with_priority(request, Priority::Normal)))
        }

        fn report_bad(&self, _peer: PeerId) {}

        fn disconnect(&self, _peer: PeerId) {}
    }

    /// The walk of a near fork off block 2 of eight canonical blocks, whose shared client serves
    /// `shared` after [`ANSWER_TIME`], with `probe` aiming at the claimant.
    async fn aimed_walk(
        shared: &[SealedHeader],
        fork: &[SealedHeader],
        probe: Arc<AimingProbe>,
    ) -> Far {
        let (canonical, (factory, store)) = eight_canonical_blocks();
        for header in canonical[..=2].iter().chain(fork) {
            probe.claimant.insert(header.clone(), BlockBody::default());
        }
        let client = DelayedClient::default();
        for header in shared {
            client.client.insert(header.clone(), BlockBody::default());
        }
        let resolver = Resolver {
            executor: TaskExecutor::test(),
            client,
            consensus: test_consensus(),
            provider: factory.clone(),
            store,
            seals: test_consensus(),
            link: pair(RequiredBlocks::none()).0,
            chunk: CHUNK,
            min_chunk: 1,
            trusted: RequiredBlocks::none(),
            max_fork_depth: MAX_FORK_DEPTH,
            probe,
            view: SyncViewTx::default(),
            deep_walk: true,
            claimant: Some(PeerId::random()),
        };
        let local = local_head_of(&factory).unwrap();
        chain::resolve_near(&resolver, &local, fork.last().unwrap(), None, 8).await
    }

    /// Five blocks off block 2 of [`eight_canonical_blocks`], heavier than its head.
    fn aimed_fork() -> Vec<SealedHeader> {
        let canonical = valid_chain(None, 8, STEADY_BLOCK_TIME, 0);
        let fork = valid_chain(Some(&canonical[2]), 5, FAST_BLOCK_TIME, 1);
        let fork_td = total_difficulty(&canonical[..=2]) + total_difficulty(&fork);
        assert!(fork_td > total_difficulty(&canonical), "the fork is not heavier");
        fork
    }

    #[tokio::test(start_paused = true)]
    async fn a_walk_another_chain_answers_asks_the_claimant_alone() {
        // The peers answer with the local chain at the fork's numbers, fast and never empty, as
        // the fetch client's favourite does: only the claimant has the fork.
        let canonical = valid_chain(None, 8, STEADY_BLOCK_TIME, 0);
        let fork = aimed_fork();
        let probe = Arc::new(AimingProbe::default());
        let far = aimed_walk(&canonical, &fork, probe.clone()).await;
        assert_matches!(far, Far::Proven { attached_at: 2, .. });
        assert!(probe.aimed.load(Ordering::SeqCst) > 0);

        // A walk the peers serve well never asks the claimant alone.
        let probe = Arc::new(AimingProbe::default());
        let shared: Vec<_> = canonical[..=2].iter().chain(&fork).cloned().collect();
        let far = aimed_walk(&shared, &fork, probe.clone()).await;
        assert_matches!(far, Far::Proven { attached_at: 2, .. });
        assert_eq!(probe.aimed.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn the_walk_asks_any_peer_again_once_the_claimant_is_gone() {
        let probe: Arc<AimingProbe> = Arc::new(AimingProbe { gone: true, ..Default::default() });
        let fork = aimed_fork();
        let inner = TestFullBlockClient::default();
        for header in &fork {
            inner.insert(header.clone(), BlockBody::default());
        }
        let claimant: Arc<dyn ChainProbe> = probe.clone();
        let client = Unpenalised::new(inner, Some((claimant, PeerId::random())), Arc::default());
        let request = || HeadersRequest::one(fork[4].hash().into());
        assert!(client.get_headers(request()).await.is_ok());
        assert_eq!(probe.aimed.load(Ordering::SeqCst), 0, "the claimant was asked first");
        // An empty answer is a peer behind, not another chain: its report aims nothing.
        let empty = client.get_headers(HeadersRequest { limit: 0, ..request() }).await.unwrap();
        client.report_bad_message(empty.peer_id());
        assert!(client.get_headers(request()).await.is_ok());
        assert_eq!(probe.aimed.load(Ordering::SeqCst), 0, "an empty answer aimed the walk");

        client.report_bad_message(PeerId::random());
        assert_matches!(client.get_headers(request()).await, Err(RequestError::ConnectionDropped));
        assert!(client.get_headers(request()).await.is_ok());
        assert_eq!(probe.aimed.load(Ordering::SeqCst), 1);
    }

    /// A header that claims `number` on a parent nobody has: enough for an announcement of a block
    /// too far from the head to be connected, which is only weighed by its claimed total
    /// difficulty and never validated.
    fn far_header(number: u64, nonce: u64) -> SealedHeader {
        SealedHeader::seal_slow(Header {
            number,
            parent_hash: B256::repeat_byte(0x77),
            difficulty: U256::from(1),
            nonce: nonce.into(),
            ..Default::default()
        })
    }

    /// The second block above the head of `canonical`: inside the window the driver connects, with
    /// a parent it does not have, so announcing it starts a fetch of ancestors. `nonce`
    /// distinguishes the blocks.
    fn orphan(canonical: &[SealedHeader], nonce: u64) -> SealedHeader {
        valid_chain(canonical.last(), 2, STEADY_BLOCK_TIME, nonce).remove(1)
    }

    #[tokio::test]
    async fn a_peer_claiming_a_head_nobody_serves_is_cooled_down_and_the_next_best_peer_is_tried() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let unserved = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 5).remove(0);
        let honest = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 6).remove(0);
        let underlying = TestFullBlockClient::default();
        underlying.insert(honest.clone(), BlockBody::default());
        let client =
            PartialClient { client: underlying, withheld: B256Set::from_iter([unserved.hash()]) };
        // The engine answers SYNCING for the honest head, so its sync target stays set.
        let (mut driver, recorded, _outcomes) = driver_over(
            &canonical,
            u64::MAX,
            client,
            B256Set::default(),
            B256Set::from_iter([honest.hash()]),
        );
        let (liar, other) = (PeerId::random(), PeerId::random());

        // The liar claims the most work, for a head nobody serves; the other peer is honest. The
        // liar's resolution is the one in flight when the honest peer connects.
        driver.on_peer_event(session(liar, &unserved, Some(head_td + U256::from(1_000)))).await;
        driver
            .on_peer_event(session(other, &honest, Some(head_td + honest.difficulty)))
            .await;
        assert_eq!(*driver.sync.resolving(), Some(unserved.hash()));
        driver.settle().await;

        // The liar is skipped, not dropped; the head cools down with it.
        assert!(driver.peer_state.is_peer_cooling(&liar));
        assert!(driver.sync.unavailable().contains_key(&unserved.hash()));
        assert!(driver.peer_state.peers().contains_key(&liar));
        assert!(!driver.peer_state.is_peer_cooling(&other));
        assert_eq!(*driver.sync.sync_target(), None);
        assert!(recorded.lock().unwrap().forkchoices.is_empty());
        assert_eq!(
            driver.catch_up_target().unwrap().map(|(peer, head)| (peer, head.hash)),
            Some((other, honest.hash()))
        );

        // The following tick tries the honest peer, whose head becomes the target.
        driver.on_tick().await;
        driver.settle().await;
        assert_eq!(driver.sync.sync_target().as_ref().map(|target| target.peer), Some(other));
        assert_eq!(recorded.lock().unwrap().forkchoices, [forkchoice_state(honest.hash())]);
    }

    #[tokio::test]
    async fn a_cooled_down_peer_cannot_re_enter_the_candidates_by_announcing_a_new_claim() {
        tokio::time::pause();
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let unserved = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 5).remove(0);
        // Blocks far above the head, whose parent nobody has: announcing one records its claimed
        // total difficulty as the peer's head (`on_too_deep`), and nobody serves them.
        let (far_a, far_b) = (far_header(5000, 1), far_header(5001, 2));
        let client = PartialClient {
            client: TestFullBlockClient::default(),
            withheld: B256Set::from_iter([unserved.hash(), far_a.hash(), far_b.hash()]),
        };
        let (mut driver, recorded, _outcomes) =
            driver_over(&canonical, u64::MAX, client, B256Set::default(), B256Set::default());
        let peer = PeerId::random();
        let claim = head_td + U256::from(100);

        driver.on_peer_event(session(peer, &unserved, Some(claim))).await;
        driver.settle().await;
        assert!(driver.peer_state.is_peer_cooling(&peer));

        // A new, higher claim for another head does not replace the old one meanwhile ...
        deliver(&mut driver, announce(peer, &far_a, claim + U256::from(10_000))).await;
        assert_eq!(
            driver.peer_state.peers().get(&peer).map(|head| (head.td, head.hash)),
            Some((claim, unserved.hash()))
        );
        assert!(driver.catch_up_target().unwrap().is_none());

        // ... but does once the cooldown has elapsed: the peer is a candidate again, and its head
        // is resolved.
        tokio::time::advance(PEER_COOLDOWN + Duration::from_secs(1)).await;
        let new_claim = claim + U256::from(10_001);
        driver.on_announcement(announce(peer, &far_b, new_claim)).await;
        assert_eq!(
            driver.peer_state.peers().get(&peer).map(|head| (head.td, head.hash)),
            Some((new_claim, far_b.hash()))
        );
        assert_eq!(*driver.sync.resolving(), Some(far_b.hash()));
        driver.settle().await;
        // Nobody serves that head either: the peer cools down again.
        assert!(driver.peer_state.is_peer_cooling(&peer));
        assert!(recorded.lock().unwrap().forkchoices.is_empty());
    }

    #[tokio::test]
    async fn a_peers_cooldown_ends_when_it_elapses_and_not_when_its_session_closes() {
        tokio::time::pause();
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (mut driver, _recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let (closing, elapsing) = (PeerId::random(), PeerId::random());

        driver.peer_state.cooldown_peer(closing);
        driver.peer_state.cooldown_peer(elapsing);
        assert!(
            driver.peer_state.is_peer_cooling(&closing)
                && driver.peer_state.is_peer_cooling(&elapsing)
        );

        // A closed session does not end the cooldown: it is the peer's, and a peer that
        // reconnects is the same peer.
        driver.on_peer_event(PeerEvent::SessionClosed { peer_id: closing, reason: None }).await;
        assert!(driver.peer_state.is_peer_cooling(&closing));
        assert!(driver.peer_state.is_peer_cooling(&elapsing));

        tokio::time::advance(PEER_COOLDOWN).await;
        assert!(
            !driver.peer_state.is_peer_cooling(&elapsing)
                && !driver.peer_state.is_peer_cooling(&closing)
        );
        driver.on_tick().await;
        assert!(driver.peer_state.peer_cooldown().is_empty());
    }

    #[test]
    fn the_cooldown_table_is_bounded_and_evicts_the_entry_that_expires_first() {
        let mut table = PeerCooldowns::default();
        let now = Instant::now();
        let first = PeerId::random();
        table.insert(first, now + Duration::from_secs(5), now);
        for second in 0..PEER_COOLDOWN_CAPACITY as u64 {
            table.insert(PeerId::random(), now + Duration::from_secs(100 + second), now);
        }
        assert_eq!(table.len(), PEER_COOLDOWN_CAPACITY);
        assert!(!table.contains_key(&first), "the oldest entry was kept");
        // A peer that is already there is updated, not a reason to evict.
        let kept = PeerId::random();
        table.insert(kept, now + Duration::from_secs(1_000), now);
        table.insert(kept, now + Duration::from_secs(2_000), now);
        assert_eq!(table.len(), PEER_COOLDOWN_CAPACITY);
        assert!(table.is_cooling(&kept, now + Duration::from_secs(1_500)));
        // A shorter cooldown does not cut the one that is running.
        table.insert(kept, now + Duration::from_secs(300), now);
        assert!(table.is_cooling(&kept, now + Duration::from_secs(1_500)));
        // What has expired is dropped when a new entry comes.
        let later = now + Duration::from_secs(150);
        table.insert(PeerId::random(), later + Duration::from_secs(10), later);
        assert!(table.len() < PEER_COOLDOWN_CAPACITY);
    }

    /// A driver whose engine answers SYNCING for the tip of a 40-block chain on top of three
    /// canonical blocks, with one peer claiming that tip, and another claiming a lighter head,
    /// the first block of the chain, which the sync target excludes.
    async fn syncing_to_a_far_tip() -> (
        TestDriver<TestFullBlockClient>,
        Vec<SealedHeader>,
        (PeerId, PeerId),
        SealedHeader,
    ) {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let far = valid_chain(Some(&canonical[2]), 40, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap().clone();
        let client = TestFullBlockClient::default();
        for header in canonical.iter().chain(&far) {
            client.insert(header.clone(), BlockBody::default());
        }
        let mut test_driver = driver_over(
            &canonical,
            u64::MAX,
            client,
            B256Set::default(),
            B256Set::from_iter([tip.hash()]),
        );
        let (source, other) = (PeerId::random(), PeerId::random());
        let driver = &mut test_driver.0;
        driver.on_peer_event(session(source, &tip, Some(head_td + total_difficulty(&far)))).await;
        driver.settle().await;
        assert!(driver.sync.sync_target().as_ref().is_some_and(|target| target.peer == source));
        // The other peer is honest but claims less than the target, which a sync target ignores.
        driver
            .on_peer_event(session(other, &far[0], Some(head_td + far[0].difficulty)))
            .await;
        driver.settle().await;
        assert!(!driver.peer_state.is_peer_cooling(&source));
        (test_driver, far, (source, other), tip)
    }

    #[tokio::test]
    async fn a_stalled_sync_target_expires_and_another_peer_is_tried() {
        tokio::time::pause();
        let ((mut driver, recorded, _outcomes), far, (source, other), tip) =
            syncing_to_a_far_tip().await;
        // The engine keeps answering SYNCING and the local head stays at block 2.
        assert!(!named(&recorded, &far[..1]));

        // Just short of the stall the target is kept and re-sent.
        tokio::time::advance(SYNC_TARGET_STALL - Duration::from_secs(1)).await;
        driver.on_tick().await;
        driver.settle().await;
        assert_eq!(driver.sync.sync_target().as_ref().map(|target| target.peer), Some(source));
        assert!(!driver.peer_state.is_peer_cooling(&source));
        assert!(!named(&recorded, &far[..1]));

        // At the stall it is given up: its peer and head cool down, and the honest peer, which
        // the target excluded, is tried on the same tick and reaches its head.
        tokio::time::advance(Duration::from_secs(1)).await;
        driver.on_tick().await;
        driver.settle().await;
        assert!(driver.peer_state.is_peer_cooling(&source));
        assert!(driver.sync.unavailable().contains_key(&tip.hash()));
        assert!(named(&recorded, &far[..1]));
        assert_eq!(*driver.sync.sync_target(), None);
        assert!(!driver.peer_state.is_peer_cooling(&other));
        assert!(driver.peer_state.peers().contains_key(&source));
    }

    #[tokio::test]
    async fn a_sync_target_whose_local_head_advances_is_kept() {
        tokio::time::pause();
        let ((mut driver, recorded, _outcomes), far, (source, _other), _tip) =
            syncing_to_a_far_tip().await;
        let target = driver.sync.sync_target().clone().unwrap();
        assert_eq!(target.progress.best, 2);

        // The local head moves after most of the stall time: the clock starts over.
        tokio::time::advance(SYNC_TARGET_STALL - Duration::from_secs(1)).await;
        insert_canonical(&driver.provider, &far[..1]);
        driver.on_tick().await;
        driver.settle().await;
        let target = driver.sync.sync_target().clone().unwrap();
        assert_eq!((target.peer, target.progress.best), (source, far[0].number));

        // Longer than the stall after the target was set, but not since the head moved.
        tokio::time::advance(SYNC_TARGET_STALL - Duration::from_secs(1)).await;
        driver.on_tick().await;
        driver.settle().await;
        assert_eq!(driver.sync.sync_target().as_ref().map(|target| target.peer), Some(source));
        assert!(!driver.peer_state.is_peer_cooling(&source));
        assert!(!named(&recorded, &far[..1]));

        // And it expires when the head stays put for the stall.
        tokio::time::advance(Duration::from_secs(1)).await;
        driver.on_tick().await;
        driver.settle().await;
        assert!(driver.peer_state.is_peer_cooling(&source));
    }

    #[tokio::test]
    async fn a_sync_target_whose_pipeline_stage_advances_is_kept() {
        tokio::time::pause();
        let ((mut driver, recorded, _outcomes), far, (source, _other), _tip) =
            syncing_to_a_far_tip().await;
        let target = driver.sync.sync_target().clone().unwrap();
        assert_eq!(target.progress.best, 2);
        // Only a stage checkpoint moves, as in the middle of a backfill chunk: the local head (the
        // `Finish` checkpoint) stays at block 2 for the whole test.
        assert_eq!(driver.sync_progress().unwrap().best, 2);

        // Most of the stall time passes, then the Execution stage commits a batch.
        tokio::time::advance(SYNC_TARGET_STALL - Duration::from_secs(1)).await;
        let checkpoint = target.progress.best + 1_000;
        let writer = driver.provider.database_provider_rw().unwrap();
        writer.save_stage_checkpoint(StageId::Execution, StageCheckpoint::new(checkpoint)).unwrap();
        writer.commit().unwrap();
        assert_eq!(driver.sync_progress().unwrap().stage(StageId::Execution), checkpoint);
        driver.on_tick().await;
        driver.settle().await;
        assert_eq!(
            driver
                .sync
                .sync_target()
                .as_ref()
                .map(|target| target.progress.stage(StageId::Execution)),
            Some(checkpoint)
        );

        // Past the original deadline, but not the stall since the stage advanced.
        tokio::time::advance(Duration::from_secs(2)).await;
        driver.on_tick().await;
        driver.settle().await;
        assert_eq!(driver.sync.sync_target().as_ref().map(|target| target.peer), Some(source));
        assert!(!driver.peer_state.is_peer_cooling(&source));
        assert!(!named(&recorded, &far[..1]));

        // And it still expires once no stage advances for the stall.
        tokio::time::advance(SYNC_TARGET_STALL).await;
        driver.on_tick().await;
        driver.settle().await;
        assert!(driver.peer_state.is_peer_cooling(&source));
        assert_eq!(*driver.sync.sync_target(), None);
    }

    #[tokio::test]
    async fn a_long_handler_delays_the_ticks_instead_of_bursting_them() {
        // The engine answers SYNCING for the target, so every `on_tick` sends the target's
        // forkchoice update again: the updates the mocked engine received count the ticks that
        // were handled.
        tokio::time::pause();
        let ((mut driver, recorded, _outcomes), ..) = syncing_to_a_far_tip().await;
        // The senders stay alive, or the streams would end and `step` would report it.
        let (_events, events) = mpsc::unbounded_channel::<PeerEvent>();
        let mut peer_events = PeerEventStream::new(UnboundedReceiverStream::new(events));
        let (_announced, mut announcements) = broadcast::channel::<EtcBlockAnnouncement>(8);
        let mut tick = tick_interval();
        let mut verdicts = driver.link.subscribe();
        let sent = || recorded.lock().unwrap().forkchoices.len();
        let before = sent();

        // The first tick of an interval is immediate.
        assert!(driver.step(&mut announcements, &mut peer_events, &mut verdicts, &mut tick).await);
        assert_eq!(sent(), before + 1);

        // A handler kept the loop for five tick periods: the clock is five periods on when the
        // loop selects again. Of the missed ticks one is handled, not five.
        tokio::time::advance(5 * TICK).await;
        let mut handled = 0;
        while let Ok(running) = timeout(
            Duration::from_millis(1),
            driver.step(&mut announcements, &mut peer_events, &mut verdicts, &mut tick),
        )
        .await
        {
            assert!(running);
            handled += 1;
        }
        assert_eq!(handled, 1, "the missed ticks fired in a burst");
        assert_eq!(sent(), before + 2);

        // The next one is a whole period after the late one, not on the old schedule.
        tokio::time::advance(TICK - Duration::from_secs(1)).await;
        let early = timeout(
            Duration::from_millis(1),
            driver.step(&mut announcements, &mut peer_events, &mut verdicts, &mut tick),
        )
        .await;
        assert!(early.is_err(), "a tick fired before a full period after the delayed one");
        tokio::time::advance(Duration::from_secs(1)).await;
        assert!(driver.step(&mut announcements, &mut peer_events, &mut verdicts, &mut tick).await);
        assert_eq!(sent(), before + 3);
    }

    #[tokio::test]
    async fn at_most_one_ancestor_fetch_per_peer_and_four_in_all_are_in_flight() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let td = total_difficulty(&canonical) + U256::from(1);
        let client = TestFullBlockClient::default();
        let (mut driver, _recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();

        // The first announcement from the peer starts a fetch of ancestors; the fetches are not
        // polled here, so they stay in flight.
        driver.on_announcement(announce(peer, &orphan(&canonical, 1), td)).await;
        assert_eq!(driver.fetch_state.fetches().len(), 1);
        assert!(driver.fetch_state.ancestor_fetches().contains(&peer));

        // A second one from the same peer is dropped.
        let second = orphan(&canonical, 2);
        driver.on_announcement(announce(peer, &second, td)).await;
        assert_eq!(driver.fetch_state.fetches().len(), 1);
        assert!(!driver.fetch_state.fetching().contains(&second.hash()));

        // Three more peers fill the four slots, a fifth is dropped.
        for nonce in 3..6 {
            driver
                .on_announcement(announce(PeerId::random(), &orphan(&canonical, nonce), td))
                .await;
        }
        assert_eq!(driver.fetch_state.fetches().len(), MAX_ANCESTOR_FETCHES);
        assert_eq!(driver.fetch_state.ancestor_fetches().len(), MAX_ANCESTOR_FETCHES);
        let (fifth, dropped) = (PeerId::random(), orphan(&canonical, 9));
        driver.on_announcement(announce(fifth, &dropped, td)).await;
        assert_eq!(driver.fetch_state.fetches().len(), MAX_ANCESTOR_FETCHES);
        assert!(!driver.fetch_state.ancestor_fetches().contains(&fifth));
        assert!(!driver.fetch_state.fetching().contains(&dropped.hash()));

        // Fetches of announced hashes have their own limits and still run.
        let announced = BlockHashNumber { hash: B256::repeat_byte(0x42), number: 3 };
        driver
            .on_announcement(EtcBlockAnnouncement::Hashes {
                peer: fifth,
                hashes: NewBlockHashes(vec![announced]),
            })
            .await;
        assert_eq!(driver.fetch_state.fetches().len(), MAX_ANCESTOR_FETCHES + 1);
        assert_eq!(driver.fetch_state.ancestor_fetches().len(), MAX_ANCESTOR_FETCHES);
    }

    #[tokio::test]
    async fn a_finished_ancestor_fetch_frees_the_peers_slot() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let next = valid_chain(Some(&canonical[2]), 2, STEADY_BLOCK_TIME, 1);
        let td = total_difficulty(&canonical) + total_difficulty(&next);
        let client = TestFullBlockClient::default();
        for header in &next {
            client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();

        driver.on_announcement(announce(peer, &next[1], td)).await;
        assert!(driver.fetch_state.ancestor_fetches().contains(&peer));
        driver.settle().await;
        assert!(driver.fetch_state.ancestor_fetches().is_empty());
        assert_eq!(recorded.lock().unwrap().payloads, [next[0].hash(), next[1].hash()]);

        // The peer may start another one.
        driver.on_announcement(announce(peer, &orphan(&canonical, 7), td)).await;
        assert_eq!(driver.fetch_state.fetches().len(), 1);
        assert!(driver.fetch_state.ancestor_fetches().contains(&peer));
    }

    #[tokio::test]
    async fn dropping_spawned_work_aborts_its_task() {
        let executor = TaskExecutor::test();
        // The future owns `guard`, so the receiver sees the channel close exactly when the future
        // is dropped.
        let (guard, dropped) = oneshot::channel::<()>();
        let (started, running) = oneshot::channel();
        let work = spawn_work(&executor, async move {
            let _guard = guard;
            let _ = started.send(());
            std::future::pending::<()>().await
        });
        // The task is running, and waits for ever.
        timeout(Duration::from_secs(5), running).await.expect("the task did not start").unwrap();

        drop(work);

        let closed = timeout(Duration::from_secs(5), dropped)
            .await
            .expect("the task was not aborted when its work was dropped");
        assert!(closed.is_err(), "nothing sends on the guard, it can only be dropped");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn spawned_work_makes_progress_while_the_loop_is_busy() {
        let executor = TaskExecutor::test();
        let (tx, rx) = oneshot::channel();
        let work = spawn_work(&executor, async move {
            let _ = tx.send(());
            7
        });

        // Nobody polls `work`, as when the loop is awaiting the engine: the task runs anyway.
        timeout(Duration::from_secs(5), rx)
            .await
            .expect("the spawned task did not run while its work was not polled")
            .unwrap();

        // Its output is still there when the work is finally awaited.
        assert_eq!(work.await, Some(7));
    }
    /// A transient consensus error the engine answers `INVALID` to (Reth skips its own invalid
    /// cache for it, but the payload status says invalid all the same) is not a verdict: the
    /// driver neither caches the hash nor drops the block for good.
    #[tokio::test]
    async fn a_transient_engine_invalid_remains_retryable() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let child = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let client = TestFullBlockClient::default();
        let (mut driver, _, _outcomes) = driver(&canonical, &client, B256Set::default());
        let (tx, mut rx) = mpsc::unbounded_channel::<BeaconEngineMessage<EtcPayloadTypes>>();
        let attempts = Arc::new(AtomicUsize::new(0));
        let observed = attempts.clone();
        tokio::spawn(async move {
            while let Some(message) = rx.recv().await {
                match message {
                    BeaconEngineMessage::NewPayload { payload, tx, .. } => {
                        let first = observed.fetch_add(1, Ordering::SeqCst) == 0;
                        let hash = payload.block.hash();
                        let status = if first {
                            PayloadStatus::from_status(PayloadStatusEnum::Invalid {
                                validation_error: format!(
                                    "ancestor {} needed for the uncles of block {hash} is \
                                     unavailable",
                                    payload.block.parent_hash,
                                ),
                            })
                        } else {
                            PayloadStatus::new(PayloadStatusEnum::Valid, Some(hash))
                        };
                        tx.send(Ok(status)).unwrap();
                    }
                    BeaconEngineMessage::ForkchoiceUpdated { tx, .. } => {
                        let status = PayloadStatus::from_status(PayloadStatusEnum::Valid);
                        tx.send(Ok(OnForkChoiceUpdated::valid(status))).unwrap();
                    }
                    _ => unreachable!(),
                }
            }
        });
        driver.engine = ConsensusEngineHandle::new(tx);
        let peer = PeerId::random();
        let td = total_difficulty(&canonical) + child.difficulty;
        deliver(&mut driver, announce(peer, &child, td)).await;
        deliver(&mut driver, announce(peer, &child, td)).await;
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            2,
            "driver permanently caches a transient INVALID"
        );
    }

    /// Records the numbers of the headers whose seal the downloader of ancestors would verify.
    #[derive(Debug)]
    struct RecordingHeaderChecks {
        inner: Arc<EtcConsensus<EtcChainSpec>>,
        seen: Arc<Mutex<Vec<u64>>>,
    }

    impl HeaderValidator<Header> for RecordingHeaderChecks {
        fn validate_header(&self, header: &SealedHeader) -> Result<(), ConsensusError> {
            self.seen.lock().unwrap().push(header.number);
            self.inner.validate_header(header)
        }

        fn validate_header_against_parent(
            &self,
            header: &SealedHeader,
            parent: &SealedHeader,
        ) -> Result<(), ConsensusError> {
            self.inner.validate_header_against_parent(header, parent)
        }
    }

    impl Consensus<Block> for RecordingHeaderChecks {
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

    #[tokio::test]
    async fn old_ancestors_are_gated_before_seal_validation() {
        let canonical = valid_chain(None, 2501, STEADY_BLOCK_TIME, 0);
        let fork = valid_chain(Some(&canonical[0]), 128, STEADY_BLOCK_TIME, 1);
        let client = TestFullBlockClient::default();
        client.insert(canonical[0].clone(), BlockBody::default());
        let (mut driver, _, _outcomes) = driver_over(
            &canonical,
            u64::MAX,
            client.clone(),
            B256Set::default(),
            B256Set::default(),
        );
        for header in &fork {
            client.insert(header.clone(), BlockBody::default());
        }
        let seen = Arc::new(Mutex::new(Vec::new()));
        let checks = RecordingHeaderChecks { inner: test_consensus(), seen: seen.clone() };
        driver.blocks = FullBlockClient::new(client, Arc::new(checks));
        let tip = fork.last().unwrap();
        // This old, unknown-parent announcement is forwarded by the network without a seal check.
        let td = canonical[0].difficulty + total_difficulty(&fork);
        deliver(&mut driver, announce(PeerId::random(), tip, td)).await;
        let observed = seen.lock().unwrap().clone();
        assert!(
            observed.is_empty(),
            "out-of-window ancestors reached the seal-checking validator before precheck: \
             {observed:?}"
        );
    }

    #[tokio::test]
    async fn a_deferred_fork_survives_a_syncing_reply() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let child = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let td = total_difficulty(&canonical) + child.difficulty;
        *driver.live.deferred_mut() = Some((child.hash(), td, child.number));
        recorded.lock().unwrap().syncing.insert(child.hash());
        driver.reconsider_deferred().await;
        assert!(
            driver.live.deferred().is_some(),
            "SYNCING discards the only scheduled reconsideration of the heavier block"
        );
    }

    #[tokio::test]
    async fn execution_progress_below_headers_keeps_the_target() {
        tokio::time::pause();
        let ((mut driver, _, _outcomes), _, (source, _), _) = syncing_to_a_far_tip().await;
        let writer = driver.provider.database_provider_rw().unwrap();
        writer.save_stage_checkpoint(StageId::Headers, StageCheckpoint::new(100_000)).unwrap();
        writer.commit().unwrap();
        driver.expire_stalled_target();
        assert_eq!(
            driver.sync.sync_target().as_ref().unwrap().progress.stage(StageId::Headers),
            100_000
        );
        tokio::time::advance(SYNC_TARGET_STALL - Duration::from_secs(1)).await;
        let writer = driver.provider.database_provider_rw().unwrap();
        writer.save_stage_checkpoint(StageId::Execution, StageCheckpoint::new(10_000)).unwrap();
        writer.commit().unwrap();
        driver.expire_stalled_target();
        tokio::time::advance(Duration::from_secs(2)).await;
        driver.expire_stalled_target();
        assert!(
            driver.sync.sync_target().is_some(),
            "active Execution progress was masked by Headers"
        );
        assert!(!driver.peer_state.is_peer_cooling(&source));
    }

    #[tokio::test]
    async fn a_heavier_fork_at_a_near_height_is_followed() {
        let canonical = valid_chain(None, 5001, STEADY_BLOCK_TIME, 0);
        let fork = valid_chain(Some(&canonical[0]), 5001, FAST_BLOCK_TIME, 1);
        let fork_td = canonical[0].difficulty + total_difficulty(&fork);
        let local_td = total_difficulty(&canonical);
        assert!(fork_td > local_td);
        let client = TestFullBlockClient::default();
        client.insert(canonical[0].clone(), BlockBody::default());
        let (mut driver, recorded, _outcomes) = driver_over(
            &canonical,
            u64::MAX,
            client.clone(),
            B256Set::default(),
            B256Set::default(),
        );
        for header in &fork {
            client.insert(header.clone(), BlockBody::default());
        }
        let tip = fork.last().unwrap();
        let peer = PeerId::random();
        driver.on_peer_event(session(peer, tip, Some(fork_td))).await;
        driver.on_tick().await;
        driver.settle().await;
        assert!(
            !recorded.lock().unwrap().forkchoices.is_empty(),
            "legitimate heavier fork was filtered: local TD={local_td}, fork TD={fork_td}, \
             local height=5000, fork height=5001"
        );
    }

    #[tokio::test]
    async fn a_heavier_far_fork_is_named_by_its_head_not_by_a_lighter_block_below_it() {
        let canonical = valid_chain(None, 1500, FAST_BLOCK_TIME, 0);
        let fork = valid_chain(Some(&canonical[0]), 3000, STEADY_BLOCK_TIME, 1);
        let local_td = total_difficulty(&canonical);
        let fork_td = canonical[0].difficulty + total_difficulty(&fork);
        let checkpoint_td = canonical[0].difficulty + total_difficulty(&fork[..1500]);
        assert!(fork_td > local_td);
        assert!(checkpoint_td < local_td);
        let client = TestFullBlockClient::default();
        client.insert(canonical[0].clone(), BlockBody::default());
        let (mut driver, recorded, _outcomes) = driver_over(
            &canonical,
            u64::MAX,
            client.clone(),
            B256Set::default(),
            B256Set::default(),
        );
        for header in &fork {
            client.insert(header.clone(), BlockBody::default());
        }
        // Block 1500 of the fork is lighter than the local chain and there is no checkpoint to name:
        // a far head is named once, and the backfill's first chunk is the one that must beat the old
        // head (see `backfill`'s `a_heavier_fork_unwinds_to_its_attachment_*`).
        let checkpoint = &fork[1499];
        let tip = fork.last().unwrap();
        let peer = PeerId::random();
        driver.on_peer_event(session(peer, tip, Some(fork_td))).await;
        driver.settle().await;
        let named: Vec<_> =
            recorded.lock().unwrap().forkchoices.iter().map(|state| state.head_block_hash).collect();
        assert!(
            !named.contains(&checkpoint.hash()),
            "driver canonicalizes a lighter checkpoint: checkpoint TD={checkpoint_td}, local \
             TD={local_td}, final TD={fork_td}"
        );
        assert_eq!(named, [tip.hash()]);
    }

    #[tokio::test]
    async fn a_fork_whose_first_chunk_is_lighter_than_the_local_head_is_refused_and_nothing_is_named()
    {
        // The same chains in chunks of 150 headers (threshold 100): the fork is heavier as a whole
        // but the first chunk's tip is not, and a chunk is handed over only when it beats the local
        // head, so the claim is refused with its cooldowns (the documented liveness limit of a fork
        // whose work passes the local head's only beyond one chunk).
        let canonical = valid_chain(None, 1500, FAST_BLOCK_TIME, 0);
        let fork = valid_chain(Some(&canonical[0]), 3000, STEADY_BLOCK_TIME, 1);
        let local_td = total_difficulty(&canonical);
        let fork_td = canonical[0].difficulty + total_difficulty(&fork);
        assert!(fork_td > local_td);
        let first_chunk = &fork[..1649];
        assert_eq!(first_chunk.last().unwrap().number, 1499 + 150);
        assert!(canonical[0].difficulty + total_difficulty(first_chunk) < local_td);
        let client = RecordingClient::default();
        for header in canonical[..1].iter().chain(&fork) {
            client.client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded, _outcomes) = driver_over(
            &canonical,
            u64::MAX,
            client.clone(),
            B256Set::default(),
            B256Set::default(),
        );
        driver.sync.set_backfill_threshold(100);
        driver.sync.set_chunk(150);
        let tip = fork.last().unwrap();
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(fork_td))).await;
        driver.settle().await;

        assert!(heads(&recorded).is_empty(), "named: {:?}", heads(&recorded));
        assert_eq!(slot(&driver), None);
        assert_eq!(*driver.sync.sync_target(), None);
        assert!(driver.sync.unavailable().contains_key(&tip.hash()));
        assert!(driver.peer_state.is_peer_cooling(&peer));
    }

    // ---------------------------------------------------------------------------------------
    // No forkchoice update names a block that does not beat the local head.
    // ---------------------------------------------------------------------------------------

    #[test]
    fn sync_progress_counts_any_component_that_increased() {
        let base = SyncProgress::default();
        assert!(!base.advanced_since(&base));
        // The best block, and each stage of the pipeline, alone.
        assert!(SyncProgress { best: 1, ..base }.advanced_since(&base));
        for index in 0..StageId::ALL.len() {
            let mut moved = base;
            moved.stages[index] = 1;
            assert!(moved.advanced_since(&base), "{}", StageId::ALL[index]);
        }
        // A component that went down is not progress, however much another stayed put ...
        let mut high = base;
        high.stages[StageId::ALL.len() - 1] = 100;
        assert!(!base.advanced_since(&high));
        // ... and what rises from the lower value is.
        let mut resumed = base;
        resumed.stages[StageId::ALL.len() - 1] = 10;
        assert!(resumed.advanced_since(&base));
        // A rise in one component does not hide a fall in another.
        let mut mixed = high;
        mixed.stages[0] = 5;
        mixed.stages[StageId::ALL.len() - 1] = 0;
        assert!(mixed.advanced_since(&high));
    }

    // ---------------------------------------------------------------------------------------
    // Progress of every pipeline stage, not the greatest of a few.
    // ---------------------------------------------------------------------------------------

    #[tokio::test]
    async fn a_stage_after_execution_advancing_keeps_the_target() {
        tokio::time::pause();
        let ((mut driver, _, _outcomes), _, (source, _), _) = syncing_to_a_far_tip().await;
        // Every stage up to Execution is at the chunk's tip already: only the hashing, merkle and
        // history stages that run after it can move.
        let writer = driver.provider.database_provider_rw().unwrap();
        for stage in
            [StageId::Headers, StageId::Bodies, StageId::SenderRecovery, StageId::Execution]
        {
            writer.save_stage_checkpoint(stage, StageCheckpoint::new(100_000)).unwrap();
        }
        writer.commit().unwrap();
        driver.expire_stalled_target();
        tokio::time::advance(SYNC_TARGET_STALL - Duration::from_secs(1)).await;
        let writer = driver.provider.database_provider_rw().unwrap();
        writer.save_stage_checkpoint(StageId::AccountHashing, StageCheckpoint::new(5_000)).unwrap();
        writer.commit().unwrap();
        driver.expire_stalled_target();
        tokio::time::advance(Duration::from_secs(2)).await;
        driver.expire_stalled_target();
        assert!(
            driver.sync.sync_target().is_some(),
            "a stage after Execution advanced and was ignored"
        );
        assert!(!driver.peer_state.is_peer_cooling(&source));

        // The same stage standing still for the stall ends the target.
        tokio::time::advance(SYNC_TARGET_STALL).await;
        driver.expire_stalled_target();
        assert_eq!(*driver.sync.sync_target(), None);
        assert!(driver.peer_state.is_peer_cooling(&source));
    }

    // ---------------------------------------------------------------------------------------
    // A result for a peer that has disconnected does not bring it back.
    // ---------------------------------------------------------------------------------------

    #[tokio::test]
    async fn a_result_for_a_disconnected_peer_does_not_recreate_its_head() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let client = TestFullBlockClient::default();
        let (mut driver, _, _outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();
        driver.on_peer_event(session(peer, &canonical[2], Some(head_td))).await;
        assert!(driver.peer_state.peers().contains_key(&peer));
        driver
            .on_peer_event(PeerEvent::SessionClosed { peer_id: peer, reason: None })
            .await;
        assert!(!driver.peer_state.peers().contains_key(&peer));

        // An announcement of the peer's that is handled after it left (the loop does that: the
        // broadcast queue outlives the session).
        let far = far_header(MAX_ANCESTORS * 3, 1);
        deliver(&mut driver, announce(peer, &far, head_td + U256::from(1_000))).await;
        assert!(
            !driver.peer_state.peers().contains_key(&peer),
            "an announcement recreated the peer"
        );

        // And the result of an ancestor fetch that finishes after the session closed.
        let fetched = Fetched {
            peer,
            hash: far.hash(),
            announced: match announce(peer, &far, head_td + U256::from(2_000)) {
                EtcBlockAnnouncement::Block { block, .. } => Some(block),
                EtcBlockAnnouncement::Hashes { .. } => unreachable!(),
            },
            kind: FetchKind::Ancestors,
            outcome: FetchOutcome::TooDeep,
        };
        driver.on_fetched(fetched).await;
        assert!(
            !driver.peer_state.peers().contains_key(&peer),
            "a fetch result recreated the peer"
        );
        assert!(driver.catch_up_target().unwrap().is_none());
    }

    // ---------------------------------------------------------------------------------------
    // The window is a property of the local head, not of the block.
    // ---------------------------------------------------------------------------------------

    #[tokio::test]
    async fn a_block_outside_the_window_is_accepted_once_the_head_has_moved() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();
        // A side parent the provider does not see but whose total difficulty is stored.
        let side_parent = B256::repeat_byte(0x55);
        driver.td.insert(side_parent, head_td).unwrap();
        driver.live.record_inserted(side_parent);
        let number = canonical[3].number + MAX_ANCESTORS + 2;
        let block = SealedHeader::seal_slow(Header {
            parent_hash: side_parent,
            number,
            difficulty: U256::from(1),
            ommers_hash: EMPTY_OMMER_ROOT_HASH,
            transactions_root: EMPTY_ROOT_HASH,
            ..Default::default()
        });

        // Above the window of the head at 3: not imported, but not condemned either.
        deliver(&mut driver, announce(peer, &block, head_td)).await;
        assert!(recorded.lock().unwrap().payloads.is_empty());
        assert!(
            !driver.live.invalid().contains(&block.hash()),
            "the window cached the hash as invalid"
        );
        assert!(outcomes.try_recv().is_err(), "the peer was reported for the window");
        assert!(driver.is_wanted(block.hash()).unwrap());

        // The head moves up: the same block is inside the window now, and it is imported.
        let above = valid_chain(canonical.last(), 2, STEADY_BLOCK_TIME, 0);
        insert_canonical(&driver.provider, &above);
        assert!(window_contains(driver.local_head().unwrap().number, number));
        deliver(&mut driver, announce(peer, &block, head_td)).await;
        assert_eq!(recorded.lock().unwrap().payloads, [block.hash()]);
        assert!(driver.td.header_td(block.hash()).unwrap().is_some());
    }

    // ---------------------------------------------------------------------------------------
    // The invalid-hash cache forgets the oldest entries, one at a time.
    // ---------------------------------------------------------------------------------------

    #[tokio::test]
    async fn the_invalid_cache_evicts_the_oldest_hash_and_keeps_the_rest() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (mut driver, _, _outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();
        let hashes: Vec<B256> =
            (1..=INVALID_CAPACITY as u64 + 2).map(|i| B256::from(U256::from(i))).collect();
        for hash in &hashes[..INVALID_CAPACITY] {
            driver.reject(Origin::Peer(peer), *hash, RejectReason::InvalidAncestor);
        }
        assert!(hashes[..INVALID_CAPACITY].iter().all(|hash| driver.live.invalid().contains(hash)));

        // One more hash forgets the oldest, and only it: the rest of the cache stays.
        driver.reject(Origin::Peer(peer), hashes[INVALID_CAPACITY], RejectReason::InvalidAncestor);
        assert!(!driver.live.invalid().contains(&hashes[0]), "the oldest hash was kept");
        assert!(
            hashes[1..=INVALID_CAPACITY].iter().all(|hash| driver.live.invalid().contains(hash))
        );

        // A hash that is there already neither grows the cache nor ages out another.
        driver.reject(Origin::Peer(peer), hashes[1], RejectReason::InvalidAncestor);
        assert!(
            hashes[1..=INVALID_CAPACITY].iter().all(|hash| driver.live.invalid().contains(hash))
        );

        // The next one evicts the second oldest.
        driver.reject(
            Origin::Peer(peer),
            hashes[INVALID_CAPACITY + 1],
            RejectReason::InvalidAncestor,
        );
        assert!(!driver.live.invalid().contains(&hashes[1]));
        assert!(hashes[2..].iter().all(|hash| driver.live.invalid().contains(hash)));
    }

    // ---------------------------------------------------------------------------------------
    // A body that does not match its header is a bad delivery, never a verdict on the hash.
    // ---------------------------------------------------------------------------------------

    /// The block on `parent` that includes `uncle`: the header commits to the uncle through its
    /// ommers hash, and the body carries it.
    fn block_with_uncle(parent: &SealedHeader, uncle: &SealedHeader, salt: u64) -> Block {
        let mut header = valid_chain(Some(parent), 1, STEADY_BLOCK_TIME, salt).remove(0).unseal();
        header.ommers_hash = calculate_ommers_root(slice::from_ref(uncle.header()));
        let body = BlockBody { ommers: vec![uncle.clone_header()], ..Default::default() };
        Block { header, body }
    }

    /// The same block with the uncles taken out of the body, the header untouched: the delivery a
    /// peer can make of a block whose header it did not have to forge.
    fn without_uncles(block: &Block) -> Block {
        Block { header: block.header.clone(), body: BlockBody::default() }
    }

    /// The `NewBlock` announcement of `block` by `peer`, claiming `td`.
    fn announce_block(peer: PeerId, block: &Block, td: U256) -> EtcBlockAnnouncement {
        EtcBlockAnnouncement::Block {
            peer,
            hash: block.header.hash_slow(),
            block: Arc::new(NewBlock { block: block.clone(), td: td.to::<U128>() }),
        }
    }

    /// `block` as a sealed block.
    fn sealed(block: &Block) -> SealedBlock<Block> {
        SealedBlock::seal_slow(block.clone())
    }

    /// A chain of ten canonical blocks with a block on the fifth that includes an uncle (the
    /// sixth's sibling), which is not on the canonical chain.
    fn side_block_with_uncle() -> (Vec<SealedHeader>, Block) {
        let canonical = valid_chain(None, 10, STEADY_BLOCK_TIME, 0);
        let uncle = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 5).remove(0);
        let block = block_with_uncle(&canonical[4], &uncle, 7);
        (canonical, block)
    }

    #[tokio::test]
    async fn an_announced_body_that_does_not_match_its_header_never_poisons_the_hash() {
        let (canonical, genuine) = side_block_with_uncle();
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let (peer, honest) = (PeerId::random(), PeerId::random());
        let td = total_difficulty(&canonical[..5]) + genuine.header.difficulty;
        let hash = genuine.header.hash_slow();
        assert_eq!(sealed(&without_uncles(&genuine)).hash(), hash, "same header, same hash");

        // The uncle removed from the body, on a side branch: not a block, a bad delivery.
        let adulterated = without_uncles(&genuine);
        deliver(&mut driver, announce_block(peer, &adulterated, td)).await;
        assert!(recorded.lock().unwrap().payloads.is_empty(), "the engine saw the block");
        assert!(!driver.live.invalid().contains(&hash), "the hash was recorded as invalid");
        let outcome = outcomes.try_recv().unwrap();
        assert_eq!(outcome.peer, peer, "the peer that delivered it is reported");
        let reason = reject_reason(outcome);
        assert!(reason.contains("the body does not match the header"), "{reason}");
        assert!(outcomes.try_recv().is_err());

        // The genuine block, from another peer, is imported and accepted.
        deliver(&mut driver, announce_block(honest, &genuine, td)).await;
        assert_eq!(recorded.lock().unwrap().payloads, [hash]);
        assert_eq!(driver.td.header_td(hash).unwrap(), Some(td));
        let outcome = outcomes.try_recv().unwrap();
        assert_eq!(outcome.peer, honest);
        assert_matches!(outcome.result, Ok(BlockValidation::ValidBlock { .. }));
    }

    #[tokio::test]
    async fn a_fetched_body_that_does_not_match_its_header_never_poisons_the_hash() {
        // `FullBlockClient` checks the bodies it fetches, and a fetch outcome is built by hand
        // here to show that the driver does not rely on it: the choke point before the engine is
        // the driver's own. A block fetched by hash and an ancestor of a connected block.
        let (canonical, genuine) = side_block_with_uncle();
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();
        let hash = genuine.header.hash_slow();
        let td = total_difficulty(&canonical[..5]) + genuine.header.difficulty;

        let fetched = |outcome| Fetched {
            peer,
            hash,
            announced: None,
            kind: FetchKind::Block,
            outcome,
        };
        let by_hash = fetched(FetchOutcome::Block(sealed(&without_uncles(&genuine))));
        driver.on_fetched(by_hash).await;
        assert!(recorded.lock().unwrap().payloads.is_empty(), "the engine saw the block");
        assert!(!driver.live.invalid().contains(&hash));
        assert_eq!(outcomes.try_recv().unwrap().peer, peer);

        // As an ancestor: the adulterated block is the oldest of the connected ones, and the tip
        // on top of it is genuine.
        let tip_header = valid_chain(Some(&sealed(&genuine).clone_sealed_header()), 1, 13, 8);
        let tip = Block { header: tip_header[0].clone_header(), body: BlockBody::default() };
        let parent_td = driver.td.header_td(canonical[4].hash()).unwrap().unwrap();
        let connected = fetched(FetchOutcome::Connected {
            block: sealed(&tip),
            ancestors: vec![sealed(&without_uncles(&genuine))],
            parent_td,
        });
        driver.on_fetched(connected).await;
        assert!(recorded.lock().unwrap().payloads.is_empty(), "the engine saw a block");
        assert!(!driver.live.invalid().contains(&hash));
        assert!(!driver.live.invalid().contains(&tip_header[0].hash()));
        assert_eq!(outcomes.try_recv().unwrap().peer, peer);
        assert!(outcomes.try_recv().is_err());

        // The genuine block is accepted afterwards.
        deliver(&mut driver, announce_block(peer, &genuine, td)).await;
        assert_eq!(recorded.lock().unwrap().payloads, [hash]);
    }

    #[tokio::test]
    async fn an_announced_tip_with_a_wrong_body_is_dropped_after_its_ancestors_connect() {
        // The announced tip has an unknown parent, so its ancestors are fetched and inserted, and
        // the tip then meets the choke point. The ancestor is above the head so that no header the
        // test client serves shares its number (the client would answer with either at random).
        let canonical = valid_chain(None, 10, STEADY_BLOCK_TIME, 0);
        let parent = valid_chain(canonical.last(), 1, STEADY_BLOCK_TIME, 7).remove(0);
        let uncle = valid_chain(canonical.last(), 1, STEADY_BLOCK_TIME, 9).remove(0);
        let genuine = block_with_uncle(&parent, &uncle, 11);
        let client = TestFullBlockClient::default();
        client.insert(parent.clone(), BlockBody::default());
        let (mut driver, recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();
        let hash = genuine.header.hash_slow();
        let td = total_difficulty(&canonical) + parent.difficulty + genuine.header.difficulty;

        deliver(&mut driver, announce_block(peer, &without_uncles(&genuine), td)).await;
        assert_eq!(recorded.lock().unwrap().payloads, [parent.hash()], "only the ancestor");
        assert!(!driver.live.invalid().contains(&hash));
        let outcome = outcomes.try_recv().unwrap();
        assert_eq!(outcome.peer, peer);
        assert!(reject_reason(outcome).contains("the body does not match the header"));
        assert!(outcomes.try_recv().is_err());

        deliver(&mut driver, announce_block(peer, &genuine, td)).await;
        assert_eq!(recorded.lock().unwrap().payloads, [parent.hash(), hash]);
    }

    // ---------------------------------------------------------------------------------------
    // A stored total difficulty is not a block the engine holds.
    // ---------------------------------------------------------------------------------------

    /// A side block above the canonical head of ten blocks that has a stored total difficulty and
    /// is neither in the provider nor recorded as inserted, as one the engine tree lost; `client`
    /// serves it.
    fn lost_side_blocks(
        canonical: &[SealedHeader],
        count: usize,
        client: &TestFullBlockClient,
        driver: &Driver<TestFactory, TestFullBlockClient>,
    ) -> Vec<SealedHeader> {
        let side = valid_chain(canonical.last(), count, STEADY_BLOCK_TIME, 7);
        let mut td = total_difficulty(canonical);
        for header in &side {
            td += header.difficulty;
            driver.td.insert(header.hash(), td).unwrap();
            client.insert(header.clone(), BlockBody::default());
        }
        side
    }

    #[tokio::test]
    async fn a_hash_announced_with_only_a_stored_total_difficulty_is_fetched_again() {
        let canonical = valid_chain(None, 10, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let side = lost_side_blocks(&canonical, 1, &client, &driver);
        let hashes = NewBlockHashes(vec![BlockHashNumber {
            hash: side[0].hash(),
            number: side[0].number,
        }]);

        deliver(&mut driver, EtcBlockAnnouncement::Hashes { peer: PeerId::random(), hashes }).await;
        assert_eq!(recorded.lock().unwrap().payloads, [side[0].hash()]);
    }

    #[tokio::test]
    async fn a_block_on_a_parent_with_only_a_stored_total_difficulty_fetches_the_parent_first() {
        let canonical = valid_chain(None, 10, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let side = lost_side_blocks(&canonical, 1, &client, &driver);
        let child = valid_chain(Some(&side[0]), 1, STEADY_BLOCK_TIME, 7).remove(0);
        let td = total_difficulty(&canonical) + side[0].difficulty + child.difficulty;

        deliver(&mut driver, announce(PeerId::random(), &child, td)).await;
        assert_eq!(recorded.lock().unwrap().payloads, [side[0].hash(), child.hash()]);
    }

    #[tokio::test]
    async fn two_lost_side_blocks_are_both_fetched_before_their_child() {
        let canonical = valid_chain(None, 10, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let side = lost_side_blocks(&canonical, 2, &client, &driver);
        let child = valid_chain(Some(&side[1]), 1, STEADY_BLOCK_TIME, 7).remove(0);
        let td = total_difficulty(&canonical)
            + side[0].difficulty
            + side[1].difficulty
            + child.difficulty;

        deliver(&mut driver, announce(PeerId::random(), &child, td)).await;
        assert_eq!(
            recorded.lock().unwrap().payloads,
            [side[0].hash(), side[1].hash(), child.hash()]
        );
    }

    #[tokio::test]
    async fn a_peer_head_with_only_a_stored_total_difficulty_is_a_catch_up_target() {
        let canonical = valid_chain(None, 10, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (mut driver, _, _outcomes) = driver(&canonical, &client, B256Set::default());
        let side = lost_side_blocks(&canonical, 1, &client, &driver);
        let peer = PeerId::random();
        let td = total_difficulty(&canonical) + side[0].difficulty;
        driver.peer_state.peers_mut().insert(peer, PeerHead { td, hash: side[0].hash() });

        assert_eq!(driver.catch_up_target().unwrap().map(|(peer, _)| peer), Some(peer));

        // Where the two answers agree, nothing changes: a block the engine holds is not a target.
        driver.live.record_inserted(side[0].hash());
        assert!(driver.catch_up_target().unwrap().is_none());
    }

    #[tokio::test]
    async fn a_block_the_engine_accepted_in_this_process_is_not_fetched_again() {
        let canonical = valid_chain(None, 10, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();
        let side = valid_chain(canonical.last(), 1, STEADY_BLOCK_TIME, 7).remove(0);
        client.insert(side.clone(), BlockBody::default());
        let td = total_difficulty(&canonical) + side.difficulty;

        deliver(&mut driver, announce(peer, &side, td)).await;
        let announced = BlockHashNumber { hash: side.hash(), number: side.number };
        let hashes = NewBlockHashes(vec![announced]);
        deliver(&mut driver, EtcBlockAnnouncement::Hashes { peer, hashes }).await;
        assert_eq!(recorded.lock().unwrap().payloads, [side.hash()]);
    }

    #[tokio::test]
    async fn a_backfill_verdict_forgets_the_blocks_the_engine_held() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (mut driver, _, _outcomes) = driver(&canonical, &client, B256Set::default());
        let hash = B256::repeat_byte(0x66);
        driver.live.record_inserted(hash);
        assert!(driver.has_block(hash).unwrap());

        let verdict = Verdict { target: B256::random(), kind: VerdictKind::Reached };
        driver.on_verdict(verdict).await;
        assert!(!driver.has_block(hash).unwrap());
    }

    #[tokio::test]
    async fn missed_verdicts_forget_the_blocks_the_engine_held() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (mut driver, _, _outcomes) = driver(&canonical, &client, B256Set::default());
        let hash = B256::repeat_byte(0x66);
        driver.live.record_inserted(hash);

        driver.on_verdicts_missed(1);
        assert!(!driver.has_block(hash).unwrap());
    }

    #[tokio::test]
    async fn a_tick_during_a_backfill_run_forgets_the_blocks_the_engine_held() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (mut driver, _, _outcomes) = driver(&canonical, &client, B256Set::default());
        let hash = B256::repeat_byte(0x66);
        driver.live.record_inserted(hash);
        driver.on_tick().await;
        assert!(driver.has_block(hash).unwrap(), "no run is active: the engine still holds it");

        let _run = driver.link.backfill_end().begin(PipelineTarget::Sync(B256::random()));
        driver.on_tick().await;
        assert!(!driver.has_block(hash).unwrap());
    }

    // ---------------------------------------------------------------------------------------
    // A transient condition is neither sent to the engine nor remembered as invalid.
    // ---------------------------------------------------------------------------------------

    /// An engine that answers its first payload with `first` and every other valid, and every
    /// forkchoice update valid; with how many payloads it received.
    fn scripted_engine(
        first: PayloadStatusEnum,
    ) -> (ConsensusEngineHandle<EtcPayloadTypes>, Arc<AtomicUsize>) {
        let (tx, mut rx) = mpsc::unbounded_channel::<BeaconEngineMessage<EtcPayloadTypes>>();
        let attempts = Arc::new(AtomicUsize::new(0));
        let observed = attempts.clone();
        tokio::spawn(async move {
            let mut first = Some(first);
            while let Some(message) = rx.recv().await {
                match message {
                    BeaconEngineMessage::NewPayload { payload, tx, .. } => {
                        observed.fetch_add(1, Ordering::SeqCst);
                        let hash = payload.block.hash();
                        let status = first.take().map_or_else(
                            || PayloadStatus::new(PayloadStatusEnum::Valid, Some(hash)),
                            PayloadStatus::from_status,
                        );
                        tx.send(Ok(status)).unwrap();
                    }
                    BeaconEngineMessage::ForkchoiceUpdated { tx, .. } => {
                        let status = PayloadStatus::from_status(PayloadStatusEnum::Valid);
                        tx.send(Ok(OnForkChoiceUpdated::valid(status))).unwrap();
                    }
                    _ => unreachable!(),
                }
            }
        });
        (ConsensusEngineHandle::new(tx), attempts)
    }

    #[tokio::test]
    async fn a_transient_engine_answer_is_retried_on_the_next_tick_and_penalises_nobody() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let child = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let client = TestFullBlockClient::default();
        let (mut driver, _, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let transient = EtcConsensusError::UncleAncestorsUnavailable {
            block: child.hash(),
            missing: child.parent_hash,
        };
        let validation_error = ConsensusError::from(transient).to_string();
        let (engine, attempts) = scripted_engine(PayloadStatusEnum::Invalid { validation_error });
        driver.engine = engine;
        let peer = PeerId::random();
        let td = total_difficulty(&canonical) + child.difficulty;

        deliver(&mut driver, announce(peer, &child, td)).await;
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        assert!(driver.live.invalid().is_empty(), "a transient answer was remembered as invalid");
        assert!(outcomes.try_recv().is_err(), "the peer was penalised for a transient answer");
        assert_eq!(driver.live.postponed().len(), 1);

        driver.on_tick().await;
        assert_eq!(attempts.load(Ordering::SeqCst), 2, "the block was not tried again");
        assert!(driver.live.postponed().is_empty());
        assert!(driver.live.invalid().is_empty());
        let outcome = outcomes.try_recv().unwrap();
        assert_matches!(outcome.result, Ok(BlockValidation::ValidBlock { .. }));
        assert_eq!(driver.td.header_td(child.hash()).unwrap(), Some(td));
    }

    #[tokio::test]
    async fn a_permanent_engine_answer_is_still_final() {
        // The message of a transient error is not enough to be one: a validation error that is
        // not, and a message that only looks like one, are verdicts.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let child = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let client = TestFullBlockClient::default();
        let (mut driver, _, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let validation_error = format!(
            "ancestor {} needed for the uncles of block {} is unavailable (said by nobody)",
            child.parent_hash,
            child.hash()
        );
        let (engine, attempts) = scripted_engine(PayloadStatusEnum::Invalid { validation_error });
        driver.engine = engine;
        let peer = PeerId::random();
        let td = total_difficulty(&canonical) + child.difficulty;

        deliver(&mut driver, announce(peer, &child, td)).await;
        assert!(driver.live.invalid().contains(&child.hash()));
        assert!(driver.live.postponed().is_empty());
        assert!(outcomes.try_recv().unwrap().result.is_err());
        deliver(&mut driver, announce(peer, &child, td)).await;
        assert_eq!(attempts.load(Ordering::SeqCst), 1, "a final verdict was sent again");
    }

    /// A driver whose consensus has an ancestor lookup over `chain` that finds nothing until the
    /// returned flag is set, as a database that has not got the ancestors yet.
    fn with_ancestor_lookup(driver: &TestDriver, chain: &[SealedHeader]) -> Arc<AtomicBool> {
        let available = Arc::new(AtomicBool::new(false));
        let (flag, known) = (available.clone(), chain.to_vec());
        driver.0.consensus.set_ancestor_lookup(AncestorLookup::new(move |hash| {
            let header = known.iter().find(|header| header.hash() == hash)?;
            flag.load(Ordering::SeqCst).then(|| (header.clone(), Vec::new()))
        }));
        available
    }

    #[tokio::test]
    async fn a_block_whose_uncle_ancestors_are_not_available_is_postponed_not_sent() {
        let (canonical, genuine) = side_block_with_uncle();
        let client = TestFullBlockClient::default();
        let test_driver = driver(&canonical, &client, B256Set::default());
        let available = with_ancestor_lookup(&test_driver, &canonical);
        let (mut driver, recorded, mut outcomes) = test_driver;
        let peer = PeerId::random();
        let hash = genuine.header.hash_slow();
        let td = total_difficulty(&canonical[..5]) + genuine.header.difficulty;

        deliver(&mut driver, announce_block(peer, &genuine, td)).await;
        assert!(recorded.lock().unwrap().payloads.is_empty(), "the engine saw the block");
        assert!(!driver.live.invalid().contains(&hash), "the hash was recorded as invalid");
        assert!(outcomes.try_recv().is_err(), "nobody is penalised or relayed");
        assert_eq!(driver.live.postponed().len(), 1);

        // Still not there on the next tick: held back again, still nothing sent.
        driver.on_tick().await;
        assert!(recorded.lock().unwrap().payloads.is_empty());
        assert_eq!(driver.live.postponed().len(), 1);

        // Once the ancestors are available the next tick inserts the block and it is accepted.
        available.store(true, Ordering::SeqCst);
        driver.on_tick().await;
        assert_eq!(recorded.lock().unwrap().payloads, [hash]);
        assert!(driver.live.postponed().is_empty());
        assert_eq!(driver.td.header_td(hash).unwrap(), Some(td));
        let outcome = outcomes.try_recv().unwrap();
        assert_eq!(outcome.peer, peer);
        assert_matches!(outcome.result, Ok(BlockValidation::ValidBlock { .. }));
        assert!(driver.live.invalid().is_empty());
    }

    #[tokio::test]
    async fn a_postponed_block_is_dropped_after_its_retries_and_never_cached_invalid() {
        let (canonical, genuine) = side_block_with_uncle();
        let client = TestFullBlockClient::default();
        let test_driver = driver(&canonical, &client, B256Set::default());
        let _available = with_ancestor_lookup(&test_driver, &canonical);
        let (mut driver, recorded, mut outcomes) = test_driver;
        let peer = PeerId::random();
        let hash = genuine.header.hash_slow();
        let td = total_difficulty(&canonical[..5]) + genuine.header.difficulty;

        deliver(&mut driver, announce_block(peer, &genuine, td)).await;
        for _ in 0..MAX_POSTPONE_RETRIES + 1 {
            assert_eq!(driver.live.postponed().len(), 1);
            driver.on_tick().await;
        }
        assert!(driver.live.postponed().is_empty(), "the block is held back for ever");
        assert!(driver.live.invalid().is_empty());
        assert!(recorded.lock().unwrap().payloads.is_empty());
        assert!(outcomes.try_recv().is_err());

        // A peer that still has it announces it again, and it is held back again, not refused.
        deliver(&mut driver, announce_block(peer, &genuine, td)).await;
        assert_eq!(driver.live.postponed().len(), 1);
        assert!(!driver.live.invalid().contains(&hash));
    }

    #[tokio::test]
    async fn at_most_four_blocks_of_a_peer_are_postponed() {
        let canonical = valid_chain(None, 10, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let test_driver = driver(&canonical, &client, B256Set::default());
        let _available = with_ancestor_lookup(&test_driver, &canonical);
        let (mut driver, _, _outcomes) = test_driver;
        let (peer, other) = (PeerId::random(), PeerId::random());
        for salt in 0..6 {
            let uncle = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 20 + salt).remove(0);
            let block = block_with_uncle(&canonical[4], &uncle, 30 + salt);
            let td = total_difficulty(&canonical[..5]) + block.header.difficulty;
            deliver(&mut driver, announce_block(peer, &block, td)).await;
        }
        assert_eq!(driver.live.postponed().len(), MAX_POSTPONED_PER_PEER);
        let uncle = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 50).remove(0);
        let block = block_with_uncle(&canonical[4], &uncle, 51);
        let td = total_difficulty(&canonical[..5]) + block.header.difficulty;
        deliver(&mut driver, announce_block(other, &block, td)).await;
        assert_eq!(driver.live.postponed().len(), MAX_POSTPONED_PER_PEER + 1);
    }

    // ---------------------------------------------------------------------------------------
    // No header is seal-checked, and nothing is fetched, outside the window.
    // ---------------------------------------------------------------------------------------

    /// A [`TestFullBlockClient`] that records every request for headers (start and limit) and
    /// answers after yielding to the runtime and a second of (paused) time, as a network does.
    #[derive(Clone, Debug, Default)]
    struct RequestLog {
        client: TestFullBlockClient,
        headers: Arc<Mutex<Vec<(BlockHashOrNumber, u64)>>>,
        bodies: Arc<AtomicUsize>,
    }

    impl DownloadClient for RequestLog {
        fn report_bad_message(&self, peer_id: PeerId) {
            self.client.report_bad_message(peer_id)
        }

        fn num_connected_peers(&self) -> usize {
            self.client.num_connected_peers()
        }
    }

    impl HeadersClient for RequestLog {
        type Header = Header;
        type Output = HeadersFut;

        fn get_headers_with_priority(
            &self,
            request: HeadersRequest,
            priority: Priority,
        ) -> Self::Output {
            self.headers.lock().unwrap().push((request.start, request.limit));
            let response = self.client.get_headers_with_priority(request, priority);
            Box::pin(async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                response.await
            })
        }
    }

    impl BodiesClient for RequestLog {
        type Body = BlockBody;
        type Output = <TestFullBlockClient as BodiesClient>::Output;

        fn get_block_bodies_with_priority_and_range_hint(
            &self,
            hashes: Vec<B256>,
            priority: Priority,
            range_hint: Option<RangeInclusive<u64>>,
        ) -> Self::Output {
            self.bodies.fetch_add(1, Ordering::SeqCst);
            self.client.get_block_bodies_with_priority_and_range_hint(hashes, priority, range_hint)
        }
    }

    impl BlockClient for RequestLog {
        type Block = Block;
    }

    /// The rules of the downloader of ancestors of `driver`, replaced by `rules`.
    fn set_ancestor_rules(
        driver: &mut Driver<TestFactory, RequestLog>,
        rules: RecordingHeaderChecks,
    ) {
        driver.download_consensus = Arc::new(rules);
    }

    #[tokio::test(start_paused = true)]
    async fn announced_blocks_outside_the_window_with_an_unknown_parent_start_no_fetch() {
        let canonical = valid_chain(None, MAX_ANCESTORS as usize + 80, STEADY_BLOCK_TIME, 0);
        let head = canonical.last().unwrap().number;
        // The client serves the branches only: a header it finds by number must be the one wanted.
        let log = RequestLog::default();
        let (mut driver, recorded, mut outcomes) = driver_over(
            &canonical,
            u64::MAX,
            log.clone(),
            B256Set::default(),
            B256Set::default(),
        );
        let seen = Arc::new(Mutex::new(Vec::new()));
        set_ancestor_rules(
            &mut driver,
            RecordingHeaderChecks { inner: test_consensus(), seen: seen.clone() },
        );
        let peer = PeerId::random();
        // A branch off a block the node has, far below the head, and one far above it; the
        // parents of both tips are unknown to the node and served by the peer.
        let below = valid_chain(Some(&canonical[0]), 60, STEADY_BLOCK_TIME, 1);
        let above = valid_chain(canonical.last(), MAX_ANCESTORS as usize + 3, STEADY_BLOCK_TIME, 2);
        for header in below.iter().chain(&above) {
            log.client.insert(header.clone(), BlockBody::default());
        }
        let (low_tip, high_tip) = (below.last().unwrap(), above.last().unwrap());
        assert!(low_tip.number + MAX_ANCESTORS < head);
        assert!(high_tip.number > head + MAX_ANCESTORS + 1);
        // Claims too light to be followed, so no resolution fetches the head either.
        for tip in [low_tip, high_tip] {
            deliver(&mut driver, announce(peer, tip, U256::from(1))).await;
        }

        assert!(log.headers.lock().unwrap().is_empty(), "{:?}", log.headers.lock().unwrap());
        assert_eq!(log.bodies.load(Ordering::SeqCst), 0);
        let seen = seen.lock().unwrap();
        assert!(seen.is_empty(), "a seal was checked at {seen:?}");
        assert!(recorded.lock().unwrap().payloads.is_empty());
        assert!(driver.live.invalid().is_empty());
        assert!(outcomes.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn the_headers_of_an_ancestor_fetch_never_reach_the_seal_check_outside_the_window() {
        // The announced block is inside the window and chooses its own parent: a forged header with
        // a number it picked. Reth's downloader verifies the seal of every header before it links
        // the numbers, so without the gate the forged numbers reach the seal check.
        let canonical = valid_chain(None, 40, STEADY_BLOCK_TIME, 0);
        let head = canonical.last().unwrap().number;
        let log = RequestLog::default();
        for header in &canonical {
            log.client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded, _outcomes) = driver_over(
            &canonical,
            u64::MAX,
            log.clone(),
            B256Set::default(),
            B256Set::default(),
        );
        let seen = Arc::new(Mutex::new(Vec::new()));
        set_ancestor_rules(
            &mut driver,
            RecordingHeaderChecks { inner: test_consensus(), seen: seen.clone() },
        );
        // Forged ancestors: a chain at numbers five million and up, ending at the announced
        // block's parent hash, as many as the fetch will ask for.
        let mut renumbered: Vec<SealedHeader> = Vec::new();
        for offset in 0..39 {
            let header = Header {
                number: 5_000_000 + offset,
                parent_hash: renumbered.last().map_or(B256::ZERO, SealedHeader::hash),
                ommers_hash: EMPTY_OMMER_ROOT_HASH,
                transactions_root: EMPTY_ROOT_HASH,
                difficulty: U256::from(1),
                ..Default::default()
            };
            renumbered.push(SealedHeader::seal_slow(header));
        }
        for header in &renumbered {
            log.client.insert(header.clone(), BlockBody::default());
        }
        let tip = Header {
            number: head + 1,
            parent_hash: renumbered.last().unwrap().hash(),
            ommers_hash: EMPTY_OMMER_ROOT_HASH,
            transactions_root: EMPTY_ROOT_HASH,
            difficulty: U256::from(1),
            ..Default::default()
        };
        let tip = SealedHeader::seal_slow(tip);
        deliver(&mut driver, announce(PeerId::random(), &tip, U256::from(1))).await;

        let seen = seen.lock().unwrap();
        assert!(
            seen.iter().all(|&number| window_contains(head, number)),
            "seals were checked outside the window: {:?}",
            &seen[..seen.len().min(5)]
        );
        assert!(recorded.lock().unwrap().payloads.is_empty());
    }

    #[tokio::test(start_paused = true)]
    async fn an_ancestor_fetch_stops_at_the_floor_of_the_window() {
        // The announced block is inside the window, its branch leaves the canonical chain far
        // below it: the ancestors under the window cannot be imported, so they are not fetched,
        // and the block is a catch-up candidate, not a rejection.
        let canonical = valid_chain(None, MAX_ANCESTORS as usize + 40, STEADY_BLOCK_TIME, 0);
        let head = canonical.last().unwrap().number;
        let floor = head - MAX_ANCESTORS;
        // The client serves the branches only: a header it finds by number must be the one wanted.
        let log = RequestLog::default();
        let (mut driver, recorded, mut outcomes) = driver_over(
            &canonical,
            u64::MAX,
            log.clone(),
            B256Set::default(),
            B256Set::default(),
        );
        let seen = Arc::new(Mutex::new(Vec::new()));
        set_ancestor_rules(
            &mut driver,
            RecordingHeaderChecks { inner: test_consensus(), seen: seen.clone() },
        );
        // A branch off block 5 whose tip is four blocks above the floor: its ancestors from the
        // floor up are within reach, the rest of the branch is not.
        let branch = valid_chain(Some(&canonical[5]), floor as usize - 1, STEADY_BLOCK_TIME, 1);
        for header in &branch {
            log.client.insert(header.clone(), BlockBody::default());
        }
        let tip = &branch[branch.len() - 1];
        assert_eq!(tip.number, floor + 4);
        deliver(&mut driver, announce(PeerId::random(), tip, U256::from(1))).await;

        let seen = seen.lock().unwrap();
        assert!(!seen.is_empty(), "the ancestors inside the window are fetched");
        let lowest = seen.iter().min();
        assert!(lowest.is_some_and(|&number| number >= floor), "below the window: {lowest:?}");
        assert!(recorded.lock().unwrap().payloads.is_empty());
        assert!(driver.live.invalid().is_empty());
        assert!(outcomes.try_recv().is_err());
    }

    // ---------------------------------------------------------------------------------------
    // A deferred heavier block is kept until the engine settles it.
    // ---------------------------------------------------------------------------------------

    #[tokio::test]
    async fn a_deferred_block_is_kept_until_the_engine_makes_it_the_head() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let child = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let td = total_difficulty(&canonical) + child.difficulty;
        *driver.live.deferred_mut() = Some((child.hash(), td, child.number));
        recorded.lock().unwrap().syncing.insert(child.hash());

        for attempt in 1..=3 {
            driver.reconsider_deferred().await;
            assert!(driver.live.deferred().is_some(), "attempt {attempt}");
        }
        assert_eq!(recorded.lock().unwrap().forkchoices.len(), 3, "sent again every time");

        // The engine is done syncing: the next tick makes it the head and it is no longer kept.
        recorded.lock().unwrap().syncing.clear();
        driver.reconsider_deferred().await;
        assert_eq!(*driver.live.deferred(), None);
        assert_eq!(recorded.lock().unwrap().forkchoices.len(), 4);
        assert_eq!(recorded.lock().unwrap().forkchoices[3].head_block_hash, child.hash());
    }

    #[tokio::test]
    async fn a_deferred_block_is_given_up_after_its_attempts() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let child = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let td = total_difficulty(&canonical) + child.difficulty;
        *driver.live.deferred_mut() = Some((child.hash(), td, child.number));
        recorded.lock().unwrap().syncing.insert(child.hash());
        for _ in 0..MAX_DEFERRED_ATTEMPTS - 1 {
            driver.reconsider_deferred().await;
            assert!(driver.live.deferred().is_some());
        }
        driver.reconsider_deferred().await;
        assert_eq!(*driver.live.deferred(), None);
    }

    #[tokio::test]
    async fn a_deferred_block_that_no_longer_beats_the_head_is_dropped() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let child = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let td = total_difficulty(&canonical) + child.difficulty;
        recorded.lock().unwrap().syncing.insert(child.hash());
        driver.live.defer(false, (child.hash(), td, child.number), (None, None));
        driver.reconsider_deferred().await;
        driver.reconsider_deferred().await;
        assert_eq!(*driver.live.deferred_attempts(), 2);
        // A better block replaces it and starts counting again.
        let better = (B256::repeat_byte(9), td + U256::from(1), child.number);
        driver.live.defer(false, better, (None, None));
        assert_eq!(*driver.live.deferred_attempts(), 0);
        // A lighter one does not.
        let worse = (B256::repeat_byte(8), td, child.number + 1);
        driver.live.defer(false, worse, (None, None));
        assert_eq!(driver.live.deferred().unwrap().0, B256::repeat_byte(9));

        // A block that no longer beats the head is dropped without asking the engine.
        let forkchoices = recorded.lock().unwrap().forkchoices.len();
        *driver.live.deferred_mut() = Some((child.hash(), U256::from(1), child.number));
        driver.reconsider_deferred().await;
        assert_eq!(*driver.live.deferred(), None);
        assert_eq!(recorded.lock().unwrap().forkchoices.len(), forkchoices);
    }

    // ---------------------------------------------------------------------------------------
    // A live import whose forkchoice update the engine does not answer `VALID` keeps the block
    // as the deferred candidate.
    // ---------------------------------------------------------------------------------------

    /// A driver whose engine answers the forkchoice update for the next block with `answer`
    /// (`None`: the call fails), after a peer at the head announced the block and the driver
    /// imported it. Returns the driver, what the engine recorded, the block and its total
    /// difficulty.
    async fn live_import_answered(
        answer: Option<PayloadStatusEnum>,
    ) -> (TestDriver, SealedHeader, U256) {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();
        let next = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let td = total_difficulty(&canonical) + next.difficulty;
        let head_td = total_difficulty(&canonical);
        driver.on_peer_event(session(peer, &canonical[3], Some(head_td))).await;
        recorded.lock().unwrap().answered.insert(next.hash(), answer);
        deliver(&mut driver, announce(peer, &next, td)).await;
        assert_eq!(recorded.lock().unwrap().payloads, [next.hash()]);
        assert_eq!(recorded.lock().unwrap().forkchoices, [forkchoice_state(next.hash())]);
        assert_eq!(driver.td.header_td(next.hash()).unwrap(), Some(td));
        ((driver, recorded, outcomes), next, td)
    }

    /// How many forkchoice updates the engine received for `head`.
    fn forkchoices_for(recorded: &Mutex<Recorded>, head: B256) -> usize {
        let recorded = recorded.lock().unwrap();
        recorded.forkchoices.iter().filter(|state| state.head_block_hash == head).count()
    }

    /// The engine does not make the imported block the head (`answer`); once it can, the next tick
    /// does, and the block is no longer kept.
    async fn live_import_is_retried_after(answer: Option<PayloadStatusEnum>) {
        let ((mut driver, recorded, _outcomes), next, td) = live_import_answered(answer).await;
        assert_eq!(*driver.live.deferred(), Some((next.hash(), td, next.number)));
        recorded.lock().unwrap().answered.clear();
        driver.on_tick().await;
        driver.settle().await;
        assert_eq!(forkchoices_for(&recorded, next.hash()), 2);
        assert_eq!(*driver.live.deferred(), None);
        // Nothing is sent for it again.
        driver.on_tick().await;
        assert_eq!(forkchoices_for(&recorded, next.hash()), 2);
    }

    #[tokio::test]
    async fn a_live_import_is_retried_when_the_engine_answers_syncing() {
        live_import_is_retried_after(Some(PayloadStatusEnum::Syncing)).await;
    }

    #[tokio::test]
    async fn a_live_import_is_retried_when_the_engine_answers_accepted() {
        live_import_is_retried_after(Some(PayloadStatusEnum::Accepted)).await;
    }

    #[tokio::test]
    async fn a_live_import_is_retried_when_the_forkchoice_call_fails() {
        live_import_is_retried_after(None).await;
    }

    #[tokio::test]
    async fn a_live_import_that_the_engine_made_the_head_is_not_kept() {
        let ((driver, _recorded, _outcomes), _next, _td) =
            live_import_answered(Some(PayloadStatusEnum::Valid)).await;
        assert_eq!(*driver.live.deferred(), None);
    }

    #[tokio::test]
    async fn a_live_import_the_engine_refuses_as_the_head_is_not_kept() {
        let invalid = PayloadStatusEnum::Invalid { validation_error: "bad head".to_string() };
        let ((driver, _recorded, _outcomes), _next, _td) =
            live_import_answered(Some(invalid)).await;
        assert_eq!(*driver.live.deferred(), None);
    }

    #[tokio::test]
    async fn a_live_import_is_given_up_after_the_deferred_attempts() {
        let ((mut driver, recorded, _outcomes), next, _td) =
            live_import_answered(Some(PayloadStatusEnum::Syncing)).await;
        for _ in 0..MAX_DEFERRED_ATTEMPTS - 1 {
            driver.reconsider_deferred().await;
            assert!(driver.live.deferred().is_some());
        }
        driver.reconsider_deferred().await;
        assert_eq!(*driver.live.deferred(), None);
        assert_eq!(
            forkchoices_for(&recorded, next.hash()),
            1 + usize::try_from(MAX_DEFERRED_ATTEMPTS).unwrap()
        );
    }

    #[tokio::test]
    async fn a_retried_live_import_that_no_longer_beats_the_head_is_dropped() {
        let ((mut driver, recorded, _outcomes), next, _td) =
            live_import_answered(Some(PayloadStatusEnum::Syncing)).await;
        // The head moved on to more work than the block has.
        *driver.live.deferred_mut() = Some((next.hash(), U256::from(1), next.number));
        driver.on_tick().await;
        assert_eq!(*driver.live.deferred(), None);
        assert_eq!(forkchoices_for(&recorded, next.hash()), 1);
    }

    #[tokio::test]
    async fn a_retried_live_import_the_engine_refuses_is_not_retried_again() {
        let ((mut driver, recorded, _outcomes), next, _td) =
            live_import_answered(Some(PayloadStatusEnum::Syncing)).await;
        let invalid = PayloadStatusEnum::Invalid { validation_error: "bad head".to_string() };
        recorded.lock().unwrap().answered.insert(next.hash(), Some(invalid));
        driver.on_tick().await;
        assert_eq!(*driver.live.deferred(), None);
        assert_eq!(forkchoices_for(&recorded, next.hash()), 2);
        driver.on_tick().await;
        driver.on_tick().await;
        assert_eq!(forkchoices_for(&recorded, next.hash()), 2);
    }

    #[tokio::test]
    async fn a_live_import_does_not_replace_a_better_deferred_candidate() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();
        let next = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let td = total_difficulty(&canonical) + next.difficulty;
        let head_td = total_difficulty(&canonical);
        driver.on_peer_event(session(peer, &canonical[3], Some(head_td))).await;
        recorded.lock().unwrap().syncing.insert(next.hash());
        let better = (B256::repeat_byte(9), td + U256::from(1), next.number);
        *driver.live.deferred_mut() = Some(better);
        deliver(&mut driver, announce(peer, &next, td)).await;
        assert_eq!(*driver.live.deferred(), Some(better));
    }

    #[tokio::test]
    async fn a_live_import_replaces_a_worse_deferred_candidate() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();
        let next = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let td = total_difficulty(&canonical) + next.difficulty;
        let head_td = total_difficulty(&canonical);
        driver.on_peer_event(session(peer, &canonical[3], Some(head_td))).await;
        recorded.lock().unwrap().syncing.insert(next.hash());
        // A worse candidate, already tried twice.
        *driver.live.deferred_mut() = Some((B256::repeat_byte(9), td - U256::from(1), next.number));
        *driver.live.deferred_attempts_mut() = 2;
        deliver(&mut driver, announce(peer, &next, td)).await;
        assert_eq!(*driver.live.deferred(), Some((next.hash(), td, next.number)));
        assert_eq!(*driver.live.deferred_attempts(), 0);
    }

    // The far path: a claim the engine would backfill to is synced a chunk at a time, anchored to
    // the local chain: each chunk walked in memory, sealed once linked, handed over in the link
    // and named with one update (`chain`).

    /// The heads of the forkchoice updates the mocked engine received, in order.
    fn heads(recorded: &Mutex<Recorded>) -> Vec<B256> {
        recorded.lock().unwrap().forkchoices.iter().map(|state| state.head_block_hash).collect()
    }

    /// The block numbers `client` was asked for by number, once for each time they were.
    fn requested_numbers(client: &RecordingClient) -> Vec<u64> {
        let requested = client.requested.lock().unwrap();
        requested.iter().flat_map(|&(start, limit)| (start + 1 - limit)..=start).collect()
    }

    /// Whether no block number was requested twice.
    fn each_once(numbers: &[u64]) -> bool {
        let mut sorted = numbers.to_vec();
        sorted.sort_unstable();
        sorted.array_windows().all(|[earlier, later]| earlier != later)
    }

    /// What the chunk in the link holds: its base (number, hash, total difficulty) and the hashes
    /// of its headers, `None` when the slot is empty.
    fn slot<C: BlockClient<Block = Block> + 'static>(
        driver: &Driver<TestFactory, C>,
    ) -> Option<((u64, B256, U256), Vec<B256>)> {
        let tip = driver.link.chunk_tip()?;
        driver.link.peek_chunk(tip, |chunk| {
            let base = chunk.base();
            (
                (base.number, base.hash, base.td),
                chunk.headers().iter().map(|header| header.hash()).collect(),
            )
        })
    }

    /// The hashes of `headers`.
    fn hashes(headers: &[SealedHeader]) -> Vec<B256> {
        headers.iter().map(SealedHeader::hash).collect()
    }

    /// A driver over `canonical` whose threshold for a far head is `threshold` blocks, with a
    /// recording client that serves `served`, the chains of the peers (the test client keeps one
    /// header for each number, so a fork must not be served with the blocks it replaces).
    fn far_driver(
        canonical: &[SealedHeader],
        served: &[&[SealedHeader]],
        threshold: u64,
    ) -> (Driver<TestFactory, RecordingClient>, Arc<Mutex<Recorded>>, RecordingClient) {
        let client = RecordingClient::default();
        for header in served.iter().copied().flatten() {
            client.client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded, _outcomes) = driver_over(
            canonical,
            u64::MAX,
            client.clone(),
            B256Set::default(),
            B256Set::default(),
        );
        driver.sync.set_backfill_threshold(threshold);
        (driver, recorded, client)
    }

    /// Like [`far_driver`], moving `chunk` headers at a time.
    fn chunked_driver(
        canonical: &[SealedHeader],
        served: &[&[SealedHeader]],
        threshold: u64,
        chunk: u64,
    ) -> (Driver<TestFactory, RecordingClient>, Arc<Mutex<Recorded>>, RecordingClient) {
        let (mut driver, recorded, client) = far_driver(canonical, served, threshold);
        driver.sync.set_chunk(chunk);
        (driver, recorded, client)
    }

    #[tokio::test]
    async fn a_far_extension_is_walked_once_weighed_sealed_handed_over_and_named_with_one_update() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let (mut driver, recorded, client) = far_driver(&canonical, &[&canonical, &far], 3);
        // The engine answers SYNCING while the backfill that takes the chunk runs, so the chunk is
        // not dropped with the target while the test looks at it.
        recorded.lock().unwrap().syncing.insert(tip.hash());
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(td))).await;
        driver.settle().await;

        // One update, naming the head: no checkpoints.
        assert_eq!(heads(&recorded), [tip.hash()]);
        // The chunk is in the link: the headers above the local head, built on the local head
        // with its total difficulty.
        let base = (2, canonical[2].hash(), total_difficulty(&canonical));
        assert_eq!(slot(&driver), Some((base, hashes(&far))));
        let target = driver.sync.sync_target().clone().unwrap();
        assert_eq!((target.head, target.claim, target.head_number), (tip.hash(), tip.hash(), 20));
        assert!(target.has_chunk);
        assert_eq!(target.work, td);
        // Every header crossed the network once, none at or below the local head but the one
        // request of the ancestor search, for the local head's number (2): the claimant's chain
        // extends the local one, which is all the search asks.
        let numbers = requested_numbers(&client);
        assert!(each_once(&numbers), "{numbers:?}");
        assert_eq!(numbers.iter().min(), Some(&2));
        assert_eq!(numbers.iter().max(), Some(&(tip.number - 1)));
        assert_eq!(numbers.len(), far.len());
        assert_eq!(numbers.iter().filter(|number| **number <= 2).count(), 1);
    }

    #[tokio::test]
    async fn a_far_fork_below_the_local_head_is_walked_once_too() {
        // The local chain is 10 blocks of increasing difficulty; a fork leaves it after block 5 and
        // outgrows it. The fork's headers above the local head are the first leg, those between
        // the local head and the fork point the second.
        let canonical = valid_chain(None, 10, FAST_BLOCK_TIME, 0);
        let fork = valid_chain(Some(&canonical[5]), 20, FAST_BLOCK_TIME, 1);
        let tip = fork.last().unwrap();
        let (mut driver, recorded, client) =
            far_driver(&canonical, &[&canonical[..=5], &fork], 3);
        recorded.lock().unwrap().syncing.insert(tip.hash());
        let fork_td = total_difficulty(&canonical[..=5]) + total_difficulty(&fork);
        assert!(fork_td > total_difficulty(&canonical));

        driver.on_peer_event(session(PeerId::random(), tip, Some(fork_td))).await;
        driver.settle().await;

        assert_eq!(heads(&recorded), [tip.hash()]);
        // The chunk runs from the common ancestor up: the fork, built on block 5.
        let base = (5, canonical[5].hash(), total_difficulty(&canonical[..=5]));
        assert_eq!(slot(&driver), Some((base, hashes(&fork))));
        assert_eq!(driver.sync.sync_target().as_ref().map(|target| target.work), Some(fork_td));
        // The ancestor search asked first, for the local head (9, not the local block) and for the
        // block at the verify depth below it. No header of the fork was requested twice after that:
        // leg two continues below the lowest header of leg one.
        let numbers = requested_numbers(&client);
        let (probes, walked) = numbers.split_at(2);
        assert_eq!(probes, [9, 0]);
        assert!(each_once(walked), "{numbers:?}");
        for number in 6..tip.number {
            assert!(numbers.contains(&number), "block {number} was never requested");
        }
    }

    #[tokio::test]
    async fn a_far_head_is_named_by_an_intermediate_tip_never_above_the_local_head_plus_a_chunk() {
        // The claimed head is 40 blocks above the local head, a chunk is ten: the driver never
        // syncs to the head a peer claims. It walks and names the header of the peer's chain ten
        // blocks above the local head, and the claim is a hint for choosing the peer.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 40, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let (mut driver, recorded, client) =
            chunked_driver(&canonical, &[&canonical, &far], 3, 10);
        recorded.lock().unwrap().syncing.insert(far[9].hash());
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(td))).await;
        driver.settle().await;

        // Block 12 is the chunk's tip: the local head is 2.
        assert_eq!(far[9].number, 12);
        assert_eq!(heads(&recorded), [far[9].hash()]);
        let base = (2, canonical[2].hash(), total_difficulty(&canonical));
        assert_eq!(slot(&driver), Some((base, hashes(&far[..10]))));
        let target = driver.sync.sync_target().clone().unwrap();
        assert_eq!((target.head, target.claim, target.claim_td), (far[9].hash(), tip.hash(), td));
        assert_eq!(target.work, total_difficulty(&canonical) + total_difficulty(&far[..10]));
        // Nothing above the target was requested but the target itself (the probe's request, the
        // documented exception), nothing was requested twice, and nothing at or below the local
        // head but the ancestor search's one request for its number (2).
        let numbers = requested_numbers(&client);
        assert!(each_once(&numbers), "{numbers:?}");
        assert_eq!((numbers.iter().min(), numbers.iter().max()), (Some(&2), Some(&12)));
    }

    #[tokio::test]
    async fn after_a_chunk_is_reached_the_claim_is_resolved_again_without_a_cooldown() {
        // The mock engine answers VALID at once, as it does when the backfill has written the
        // chunk: the target ends. The claim's head is still unknown and above the local head, so
        // the next tick resolves it for the next chunk: no cooldown stands in its way.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 40, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let (mut driver, recorded, client) =
            chunked_driver(&canonical, &[&canonical, &far], 3, 10);
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        let peer = PeerId::random();
        driver.on_peer_event(session(peer, tip, Some(td))).await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [far[9].hash()]);
        // VALID: the target is over, and so is its chunk.
        assert_eq!(*driver.sync.sync_target(), None);
        assert_eq!(slot(&driver), None);
        assert!(!driver.peer_state.is_peer_cooling(&peer));
        assert!(!driver.sync.unavailable().contains_key(&tip.hash()));

        // The backfill wrote the chunk: blocks 3 to 12 are the local chain now.
        insert_canonical(&driver.provider, &far[..10]);
        driver.td.index_canonical(u64::MAX).unwrap();
        client.forget_requests();
        driver.on_tick().await;
        driver.settle().await;

        // The second chunk: blocks 13 to 22, each requested once, none at or below the first
        // chunk's tip but the ancestor search's request for the local head's number (12) and the
        // probe's request for the new target.
        assert_eq!(heads(&recorded), [far[9].hash(), far[19].hash()]);
        let numbers = requested_numbers(&client);
        assert!(each_once(&numbers), "{numbers:?}");
        assert_eq!((numbers.iter().min(), numbers.iter().max()), (Some(&12), Some(&22)));
        assert!(!driver.peer_state.is_peer_cooling(&peer));
    }

    #[tokio::test]
    async fn a_chain_is_synced_in_chunks_to_its_head_with_each_header_requested_once() {
        // 40 blocks above the local head in chunks of ten, the backfill simulated by writing each
        // chunk: four updates, the last one naming the claimed head itself.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 40, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let (mut driver, recorded, client) =
            chunked_driver(&canonical, &[&canonical, &far], 3, 10);
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        driver.on_peer_event(session(PeerId::random(), tip, Some(td))).await;
        driver.settle().await;
        for chunk in 1..4 {
            let written = &far[..chunk * 10];
            let new = &far[(chunk - 1) * 10..chunk * 10];
            insert_canonical(&driver.provider, new);
            driver.td.index_canonical(u64::MAX).unwrap();
            assert_eq!(driver.local_head().unwrap().hash(), written.last().unwrap().hash());
            driver.on_tick().await;
            driver.settle().await;
        }

        assert_eq!(
            heads(&recorded),
            [far[9].hash(), far[19].hash(), far[29].hash(), tip.hash()]
        );
        // Every header below the head was requested exactly once across the four chunks. Besides,
        // each chunk's ancestor search asked once for the number of the local head, which is what
        // an extension costs: 2, 12, 22 and 32.
        let mut numbers = requested_numbers(&client);
        numbers.sort_unstable();
        let mut expected: Vec<u64> = (3..tip.number).collect();
        expected.extend([2, 12, 22, 32]);
        expected.sort_unstable();
        assert_eq!(numbers, expected);
    }

    #[tokio::test]
    async fn an_intermediate_chunk_ignores_a_lie_about_the_claimed_total_difficulty() {
        // The claim is a hint for an intermediate tip: an extension is heavier than the local head
        // by construction, and the peer that lies is cooled when the final chunk contradicts it.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 40, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let (mut driver, recorded, _client) =
            chunked_driver(&canonical, &[&canonical, &far], 3, 10);
        recorded.lock().unwrap().syncing.insert(far[9].hash());
        let real = total_difficulty(&canonical) + total_difficulty(&far);
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(real * U256::from(10)))).await;
        driver.settle().await;

        assert_eq!(heads(&recorded), [far[9].hash()], "the lie kept the first chunk from being named");
        assert!(!driver.peer_state.is_peer_cooling(&peer));

        // The final chunk, whose tip is the claimed head, holds the claim to the verified work.
        let short = &far[..14];
        let (mut driver, recorded, _client) =
            chunked_driver(&canonical, &[&canonical, short], 3, 100);
        let short_td = total_difficulty(&canonical) + total_difficulty(short);
        driver
            .on_peer_event(session(peer, short.last().unwrap(), Some(short_td + U256::from(1))))
            .await;
        driver.settle().await;
        assert!(heads(&recorded).is_empty());
        assert!(driver.peer_state.is_peer_cooling(&peer));
        assert_eq!(slot(&driver), None);
    }

    #[tokio::test]
    async fn a_far_claim_above_its_work_is_refused_and_nothing_is_kept() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let (mut driver, recorded, _client) = far_driver(&canonical, &[&canonical, &far], 3);
        let work = total_difficulty(&canonical) + total_difficulty(&far);
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(work + U256::from(1)))).await;
        driver.settle().await;

        assert!(heads(&recorded).iter().all(|head| *head != tip.hash()), "the head was named");
        assert_eq!(*driver.sync.sync_target(), None);
        assert_eq!(slot(&driver), None);
        // The peer and the hash cool down.
        assert!(driver.peer_state.is_peer_cooling(&peer));
        assert!(driver.sync.unavailable().contains_key(&tip.hash()));

        // Tip following goes on: a block on top of the local head is imported and made the head.
        let child = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 9).remove(0);
        let child_td = total_difficulty(&canonical) + child.difficulty;
        let other = PeerId::random();
        driver.on_peer_event(session(other, &canonical[2], Some(total_difficulty(&canonical)))).await;
        deliver(&mut driver, announce(other, &child, child_td)).await;
        assert!(recorded.lock().unwrap().payloads.contains(&child.hash()));
        assert_eq!(heads(&recorded).last(), Some(&child.hash()));
    }

    /// What a [`HookClient`] runs once.
    type Hook = Arc<Mutex<Option<Box<dyn FnOnce() + Send>>>>;

    /// A headers client that runs `hook` once, when the first request by number arrives, and
    /// serves `client` otherwise: something that happens to the node while a walk is running.
    #[derive(Clone)]
    struct HookClient {
        client: RecordingClient,
        hook: Hook,
    }

    impl fmt::Debug for HookClient {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("HookClient").finish_non_exhaustive()
        }
    }

    impl DownloadClient for HookClient {
        fn report_bad_message(&self, peer_id: PeerId) {
            self.client.report_bad_message(peer_id)
        }

        fn num_connected_peers(&self) -> usize {
            self.client.num_connected_peers()
        }
    }

    impl HeadersClient for HookClient {
        type Header = Header;
        type Output = <RecordingClient as HeadersClient>::Output;

        fn get_headers_with_priority(
            &self,
            request: HeadersRequest,
            priority: Priority,
        ) -> Self::Output {
            if matches!(request.start, BlockHashOrNumber::Number(_))
                && let Some(hook) = self.hook.lock().unwrap().take()
            {
                hook();
            }
            self.client.get_headers_with_priority(request, priority)
        }
    }

    impl BodiesClient for HookClient {
        type Body = BlockBody;
        type Output = <RecordingClient as BodiesClient>::Output;

        fn get_block_bodies_with_priority_and_range_hint(
            &self,
            hashes: Vec<B256>,
            priority: Priority,
            range_hint: Option<RangeInclusive<u64>>,
        ) -> Self::Output {
            self.client.get_block_bodies_with_priority_and_range_hint(hashes, priority, range_hint)
        }
    }

    impl BlockClient for HookClient {
        type Block = Block;
    }

    #[tokio::test]
    async fn a_far_chain_that_stops_beating_the_local_head_is_not_named() {
        // The walk finds the claim true, but a heavier block becomes the local head while the
        // headers are downloaded: the chunk is weighed against the head as it is then.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let recording = RecordingClient::default();
        for header in canonical.iter().chain(&far) {
            recording.client.insert(header.clone(), BlockBody::default());
        }
        let hook = Hook::default();
        let client = HookClient { client: recording, hook: hook.clone() };
        let (mut driver, recorded, _outcomes) =
            driver_over(&canonical, u64::MAX, client, B256Set::default(), B256Set::default());
        driver.sync.set_backfill_threshold(3);
        let factory = driver.provider.clone();
        let heavy = SealedHeader::seal_slow(Header {
            number: 3,
            parent_hash: canonical[2].hash(),
            difficulty: U256::from(u64::MAX),
            ..Default::default()
        });
        *hook.lock().unwrap() = Some(Box::new(move || {
            insert_canonical(&factory, slice::from_ref(&heavy));
        }));
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(td))).await;
        driver.settle().await;

        assert!(hook.lock().unwrap().is_none(), "the walk did not run the hook");
        assert!(heads(&recorded).iter().all(|head| *head != tip.hash()), "the head was named");
        assert_eq!(*driver.sync.sync_target(), None);
        assert_eq!(slot(&driver), None, "a chunk was handed over");
        assert!(driver.peer_state.is_peer_cooling(&peer));
        assert!(driver.sync.unavailable().contains_key(&tip.hash()));
    }

    /// A seal validator that accepts only the header with one hash, a forger who mined the
    /// head and nothing else.
    #[derive(Debug)]
    struct OnlyThisSeal {
        accepted: B256,
        calls: AtomicUsize,
    }

    impl HeaderValidator<Header> for OnlyThisSeal {
        fn validate_header(&self, header: &SealedHeader) -> Result<(), ConsensusError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if header.hash() == self.accepted {
                Ok(())
            } else {
                Err(ConsensusError::other(RejectReason::Engine("bad seal".to_string())))
            }
        }

        fn validate_header_against_parent(
            &self,
            _header: &SealedHeader,
            _parent: &SealedHeader,
        ) -> Result<(), ConsensusError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_forged_far_chain_with_one_valid_seal_is_refused_and_nothing_is_named() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let forged = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let tip = forged.last().unwrap();
        let (mut driver, recorded, _client) = far_driver(&canonical, &[&canonical, &forged], 3);
        let seals = Arc::new(OnlyThisSeal { accepted: tip.hash(), calls: AtomicUsize::new(0) });
        driver.seals = seals.clone();
        let td = total_difficulty(&canonical) + total_difficulty(&forged);
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(td))).await;
        driver.settle().await;

        assert!(heads(&recorded).is_empty(), "something was named: {:?}", heads(&recorded));
        assert_eq!(*driver.sync.sync_target(), None);
        assert_eq!(slot(&driver), None);
        // The lowest header of the chunk is the one that fails: its hash is rejected, the peer
        // penalised and dropped as a source, and the claim cooled. Seals are checked lowest
        // first, so the forgery costs one.
        assert!(driver.live.invalid().contains(&forged[0].hash()));
        assert!(driver.sync.unavailable().contains_key(&tip.hash()));
        assert!(driver.peer_state.is_peer_cooling(&peer));
        assert!(!driver.peer_state.peers().contains_key(&peer));
        assert_eq!(seals.calls.load(Ordering::SeqCst), 1);
    }

    /// A seal validator that accepts every header and records the numbers it was asked about.
    #[derive(Debug, Default)]
    struct RecordingSeals {
        numbers: Mutex<Vec<u64>>,
    }

    impl HeaderValidator<Header> for RecordingSeals {
        fn validate_header(&self, header: &SealedHeader) -> Result<(), ConsensusError> {
            self.numbers.lock().unwrap().push(header.number);
            Ok(())
        }

        fn validate_header_against_parent(
            &self,
            _header: &SealedHeader,
            _parent: &SealedHeader,
        ) -> Result<(), ConsensusError> {
            Ok(())
        }
    }

    impl RecordingSeals {
        /// The numbers checked so far, sorted, each once (a seal is checked once per header, after
        /// the chunk is linked, and a test can check the same number again by hand).
        fn checked(&self) -> Vec<u64> {
            let mut numbers = self.numbers.lock().unwrap().clone();
            numbers.sort_unstable();
            numbers.dedup();
            numbers
        }
    }

    #[tokio::test]
    async fn every_seal_is_checked_once_and_only_at_numbers_the_linkage_fixed() {
        // The chunk of 15 blocks above the local head (block 2): the seals are checked at 3 to
        // 17, each once, and nowhere else: not at the local head's number or below, not above the
        // tip, and the claim that is not walked (a head far above the chunk) is never checked.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 40, STEADY_BLOCK_TIME, 0);
        let (mut driver, recorded, _client) =
            chunked_driver(&canonical, &[&canonical, &far], 3, 15);
        let seals = Arc::new(RecordingSeals::default());
        driver.seals = seals.clone();
        recorded.lock().unwrap().syncing.insert(far[14].hash());
        let td = total_difficulty(&canonical) + total_difficulty(&far);

        driver.on_peer_event(session(PeerId::random(), far.last().unwrap(), Some(td))).await;
        driver.settle().await;

        assert_eq!(heads(&recorded), [far[14].hash()]);
        assert_eq!(seals.checked(), (3..=17).collect::<Vec<_>>());
        assert_eq!(seals.numbers.lock().unwrap().len(), 15, "a seal was checked twice");
    }

    #[tokio::test]
    async fn no_seal_is_checked_before_the_chunk_is_linked() {
        // The chain the peer serves never links to the local chain (its lowest header builds on a
        // block nobody has): the walk ends refused, and no seal was checked at any number.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let elsewhere = valid_chain(None, 3, STEADY_BLOCK_TIME, 9);
        let detached = valid_chain(Some(&elsewhere[2]), 18, STEADY_BLOCK_TIME, 0);
        let tip = detached.last().unwrap();
        // The peer serves its own chain, genesis block included: nothing it has is the local
        // chain's, so every leg detaches.
        let (mut driver, recorded, _client) =
            far_driver(&canonical, &[&elsewhere, &detached], 3);
        let seals = Arc::new(RecordingSeals::default());
        driver.seals = seals.clone();
        let td = total_difficulty(&elsewhere) + total_difficulty(&detached);
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(td))).await;
        driver.settle().await;

        assert!(seals.numbers.lock().unwrap().is_empty(), "a seal was checked before linkage");
        assert!(heads(&recorded).is_empty());
        assert_eq!(slot(&driver), None);
        assert!(driver.peer_state.is_peer_cooling(&peer));
    }

    /// A driver that starts over the database of `old`, as after a restart: the memory of the
    /// driver is gone, the database is not.
    fn restarted(
        old: &Driver<TestFactory, RecordingClient>,
        client: &RecordingClient,
    ) -> (Driver<TestFactory, RecordingClient>, Arc<Mutex<Recorded>>) {
        let (engine, recorded) = mock_engine(B256Set::default(), B256Set::default());
        let (outcomes, _pending) = mpsc::channel(64);
        let mut driver = Driver::new(
            engine,
            old.provider.clone(),
            test_consensus(),
            client.clone(),
            outcomes,
            TaskExecutor::test(),
            pair(RequiredBlocks::none()).0,
        );
        driver.sync.set_backfill_threshold(*old.sync.backfill_threshold());
        driver.sync.set_chunk(*old.sync.chunk());
        (driver, recorded)
    }

    #[tokio::test]
    async fn a_restart_loses_only_the_chunk_in_flight() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let (mut driver, recorded, client) = far_driver(&canonical, &[&canonical, &far], 3);
        // The engine is backfilling to the head: SYNCING, the chunk waits in the link.
        recorded.lock().unwrap().syncing.insert(tip.hash());
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        driver.on_peer_event(session(PeerId::random(), tip, Some(td))).await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [tip.hash()]);
        assert!(slot(&driver).is_some());
        let tables = rows_of_the_database(&driver);
        client.forget_requests();

        // The node restarts before the backfill took the chunk: the slot is empty, nothing of it
        // is in the database, and the claim is resolved again from the persisted head and named.
        let (mut driver, recorded) = restarted(&driver, &client);
        recorded.lock().unwrap().syncing.insert(tip.hash());
        assert_eq!(slot(&driver), None);
        assert_eq!(rows_of_the_database(&driver), tables);
        driver.on_peer_event(session(PeerId::random(), tip, Some(td))).await;
        driver.settle().await;

        assert_eq!(heads(&recorded), [tip.hash()]);
        assert_eq!(slot(&driver).map(|(_, headers)| headers), Some(hashes(&far)));
        // The cost of the restart is the chunk, downloaded again (and the search's one request).
        assert_eq!(requested_numbers(&client).len(), far.len());
        assert_eq!(rows_of_the_database(&driver), tables);
    }

    /// What of the database a far sync could write: the headers the static files and the hash
    /// index hold, the total difficulties and the metadata rows (the fork mark's home). A chunk
    /// lives in memory until the backfill writes it.
    type Rows = (Option<u64>, usize, usize, usize);

    fn rows_of_the_database(driver: &Driver<TestFactory, RecordingClient>) -> Rows {
        use reth_db_api::{tables, transaction::DbTx};
        use reth_provider::{StaticFileProviderFactory, StaticFileSegment};
        let provider = driver.provider.provider().unwrap();
        let tx = provider.tx_ref();
        (
            driver
                .provider
                .static_file_provider()
                .get_highest_static_file_block(StaticFileSegment::Headers),
            tx.entries::<tables::HeaderNumbers>().unwrap(),
            tx.entries::<etc_engine::td_table::EtcHeaderTotalDifficulties>().unwrap(),
            tx.entries::<tables::Metadata>().unwrap(),
        )
    }

    #[tokio::test]
    async fn nothing_a_peer_sends_reaches_the_database_before_link_and_seal() {
        // The far path writes nothing: after a whole resolution, accepted or refused, the
        // database holds what it held, and no table of Retc's own holds a row of it.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let forged = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 5);
        let tip = far.last().unwrap();
        let (mut driver, recorded, _client) = far_driver(&canonical, &[&canonical, &far], 3);
        let before = rows_of_the_database(&driver);
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        recorded.lock().unwrap().syncing.insert(tip.hash());

        driver.on_peer_event(session(PeerId::random(), tip, Some(td))).await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [tip.hash()]);
        assert_eq!(rows_of_the_database(&driver), before, "an accepted chunk was written");
        assert_eq!(before.3, 0, "a metadata row exists before any backfill");

        // A refused one (forged seals) is not written either.
        let (mut driver, _recorded, _client) = far_driver(&canonical, &[&canonical, &forged], 3);
        driver.seals = Arc::new(OnlyThisSeal { accepted: B256::ZERO, calls: AtomicUsize::new(0) });
        let before = rows_of_the_database(&driver);
        driver
            .on_peer_event(session(PeerId::random(), forged.last().unwrap(), Some(td)))
            .await;
        driver.settle().await;
        assert_eq!(rows_of_the_database(&driver), before, "a refused chunk was written");
    }

    #[tokio::test]
    async fn a_walk_never_holds_more_than_a_chunk_plus_the_verify_depth_of_headers() {
        // The cap of `collect`: a resolver whose chunk and depth are tiny refuses a walk that
        // would hold more, whatever the peer serves.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let (mut driver, _recorded, _client) = far_driver(&canonical, &[&canonical, &far], 3);
        *driver.sync.chunk_mut() = 5;
        let resolver = driver.resolver();
        let local = driver.local_head().unwrap();
        // The walk from block 20 has to hold 18 headers: more than chunk 5 + depth 2.
        let linked = chain::collect(&resolver, &local, far.last().unwrap(), 2, None).await;
        assert_matches!(linked, Err(Far::Refused("too many headers")));
        // Within the cap it links: a target 5 above the local head with the same limits.
        let linked = chain::collect(&resolver, &local, &far[4], 2, None).await.unwrap();
        assert_eq!(hashes(&linked.held), hashes(&far[..5]));
        assert_eq!(linked.attachment.hash(), canonical[2].hash());
    }

    // The engine's backfill talks to the driver through the link: a verdict before it finishes.

    /// A driver syncing to the far head `tip` (the engine answers SYNCING), with the chunk that
    /// was handed over for it in the link.
    async fn syncing_to_a_far_head() -> (
        Driver<TestFactory, RecordingClient>,
        Arc<Mutex<Recorded>>,
        Vec<SealedHeader>,
        PeerId,
    ) {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let (mut driver, recorded, _client) = far_driver(&canonical, &[&canonical, &far], 3);
        recorded.lock().unwrap().syncing.insert(tip.hash());
        let peer = PeerId::random();
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        driver.on_peer_event(session(peer, tip, Some(td))).await;
        driver.settle().await;
        assert!(driver.sync.sync_target().as_ref().is_some_and(|target| target.has_chunk));
        assert_eq!(heads(&recorded), [tip.hash()]);
        assert_eq!(driver.link.chunk_tip(), Some(tip.hash()));
        (driver, recorded, far, peer)
    }

    #[tokio::test]
    async fn a_verdict_gives_the_target_up_before_the_tick_sends_it_again() {
        // The backfill did nothing for the target and says so before it tells the engine it
        // finished. The loop handles the verdict before the tick that is ready at the same time, so
        // the update is not sent again (which would start another backfill every tick).
        tokio::time::pause();
        let (mut driver, recorded, far, _peer) = syncing_to_a_far_head().await;
        let tip = far.last().unwrap();
        let (_events, events) = mpsc::unbounded_channel::<PeerEvent>();
        let mut peer_events = PeerEventStream::new(UnboundedReceiverStream::new(events));
        let (_announced, mut announcements) = broadcast::channel::<EtcBlockAnnouncement>(8);
        let mut verdicts = driver.link.subscribe();
        let mut tick = tick_interval();
        let target = PipelineTarget::Sync(tip.hash());
        driver.link.backfill_end().begin(target).finish(Some(VerdictKind::NoChunk));

        // The first tick of an interval is ready at once, with the verdict.
        assert!(driver.step(&mut announcements, &mut peer_events, &mut verdicts, &mut tick).await);

        assert_eq!(*driver.sync.sync_target(), None);
        assert!(driver.sync.unavailable().contains_key(&tip.hash()), "the hash is not cooling");
        assert_eq!(heads(&recorded), [tip.hash()], "the target was sent again");
        // Nothing starts a resolution of the same head meanwhile (the cooldown), and the chunk
        // left in the link went with the target.
        driver.on_tick().await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [tip.hash()]);
        assert_eq!(driver.link.chunk_tip(), None);
    }

    #[tokio::test]
    async fn the_verdicts_the_driver_acts_on() {
        // Whatever the backfill found, the target is given up, the hash cools down, the chunk in
        // the link is dropped, and the peer is not to blame.
        for kind in [
            VerdictKind::NoChunk,
            VerdictKind::LocalUnknown,
            VerdictKind::Io("disk".into()),
            VerdictKind::Lighter,
            VerdictKind::Unattached,
            VerdictKind::Inconsistent,
            // `UnwindRefused` cools the peer too, for long
            // (`an_unwind_refused_verdict_cools_the_claim_the_head_and_the_peer_for_long`);
            // `RolledBack` cools nothing (`a_rolled_back_verdict_gives_the_target_up_...`).
        ] {
            let (mut driver, _recorded, far, peer) = syncing_to_a_far_head().await;
            let tip = far.last().unwrap();
            driver.on_verdict(Verdict { target: tip.hash(), kind: kind.clone() }).await;
            assert_eq!(*driver.sync.sync_target(), None, "{kind:?}");
            assert!(driver.sync.unavailable().contains_key(&tip.hash()), "{kind:?}");
            assert_eq!(driver.link.chunk_tip(), None, "{kind:?}: the chunk was kept");
            assert!(
                !driver.peer_state.is_peer_cooling(&peer),
                "{kind:?}: the peer is not to blame"
            );
        }
        // The pipeline met an invalid block: the head is condemned and its peer with it.
        let (mut driver, _recorded, far, peer) = syncing_to_a_far_head().await;
        let tip = far.last().unwrap();
        driver
            .on_verdict(Verdict {
                target: tip.hash(),
                kind: VerdictKind::Unwound { bad_block: B256::repeat_byte(5) },
            })
            .await;
        assert_eq!(*driver.sync.sync_target(), None);
        assert!(driver.live.invalid().contains(&tip.hash()));
        assert!(
            driver.peer_state.is_peer_cooling(&peer)
                && !driver.peer_state.peers().contains_key(&peer)
        );
        assert_eq!(driver.link.chunk_tip(), None);
        // The head was reached: the update goes out at once and the engine's answer ends the
        // sync.
        let (mut driver, recorded, far, _peer) = syncing_to_a_far_head().await;
        let tip = far.last().unwrap();
        recorded.lock().unwrap().syncing.remove(&tip.hash());
        driver.on_verdict(Verdict { target: tip.hash(), kind: VerdictKind::Reached }).await;
        assert_eq!(heads(&recorded), [tip.hash(); 2]);
        assert_eq!(*driver.sync.sync_target(), None);
        // A verdict about another head is not about the target: nothing changes, the chunk stays.
        let (mut driver, recorded, far, _peer) = syncing_to_a_far_head().await;
        driver
            .on_verdict(Verdict { target: B256::repeat_byte(9), kind: VerdictKind::Lighter })
            .await;
        assert!(driver.sync.sync_target().is_some());
        assert_eq!(heads(&recorded), [far.last().unwrap().hash()]);
        assert_eq!(driver.link.chunk_tip(), Some(far.last().unwrap().hash()));
    }

    #[tokio::test]
    async fn a_chunk_through_a_block_a_run_unwound_on_is_refused_before_it_is_offered() {
        // The run unwound on `far[5]`; the next claim is one block above the head given up, from a
        // peer of its own: its chunk is walked and sealed, then refused, so nothing is unwound.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let plus = valid_chain(far.last(), 1, STEADY_BLOCK_TIME, 0);
        let (mut driver, recorded, _client) =
            far_driver(&canonical, &[&canonical, &far, &plus], 3);
        let (tip, plus) = (far.last().unwrap(), &plus[0]);
        recorded.lock().unwrap().syncing.insert(tip.hash());
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        driver.on_peer_event(session(PeerId::random(), tip, Some(td))).await;
        driver.settle().await;
        let bad_block = far[5].hash();
        let unwound = Verdict { target: tip.hash(), kind: VerdictKind::Unwound { bad_block } };
        driver.on_verdict(unwound).await;
        assert!(driver.live.invalid().contains(&tip.hash()));

        let peer = PeerId::random();
        driver.on_peer_event(session(peer, plus, Some(td + plus.difficulty))).await;
        driver.settle().await;

        assert_eq!(heads(&recorded), [tip.hash()], "the chunk through the bad block was named");
        assert_eq!(driver.link.chunk_tip(), None);
        assert_eq!(*driver.sync.sync_target(), None);
        assert!(driver.sync.unavailable().contains_key(&plus.hash()));
        assert!(!driver.peer_state.peers().contains_key(&peer));
        assert!(driver.peer_state.is_peer_cooling(&peer));
        // Neither cached nor reported: the record may hold a block the pipeline wrongly unwound on.
        assert!(!driver.live.invalid().contains(&plus.hash()));
    }

    #[tokio::test]
    async fn an_unwound_verdict_for_a_target_given_up_still_condemns_the_head_and_the_block() {
        // The source left while its run went on: without this its next session claims the same
        // head and the run unwinds the local chain again.
        let (mut driver, _recorded, far, peer) = syncing_to_a_far_head().await;
        let tip = far.last().unwrap();
        driver.on_peer_event(PeerEvent::SessionClosed { peer_id: peer, reason: None }).await;
        assert_eq!(*driver.sync.sync_target(), None);

        let bad_block = far[5].hash();
        let unwound = Verdict { target: tip.hash(), kind: VerdictKind::Unwound { bad_block } };
        driver.on_verdict(unwound).await;

        assert!(driver.live.invalid().contains(&tip.hash()));
        assert!(driver.peer_state.is_peer_cooling(&peer));
        assert_eq!(driver.condemned.first_in(&far).map(SealedHeader::hash), Some(bad_block));
        // A verdict for a head nobody targeted records its block too, and blames nobody.
        let (mut driver, _recorded, far, peer) = syncing_to_a_far_head().await;
        let bad_block = far[5].hash();
        let kind = VerdictKind::Unwound { bad_block };
        driver.on_verdict(Verdict { target: B256::repeat_byte(9), kind }).await;
        assert!(driver.sync.sync_target().is_some());
        assert!(!driver.peer_state.is_peer_cooling(&peer));
        assert_eq!(driver.condemned.first_in(&far).map(SealedHeader::hash), Some(bad_block));
    }

    /// A driver syncing to `far[9]`, the tip of the first chunk of ten of a 40-block claim, whose
    /// backfill has written the chunk and is about to say `Reached`: the engine answers VALID for
    /// the tip now and SYNCING for the next chunk's tip, so its chunk stays in the slot.
    async fn a_first_chunk_written() -> (
        Driver<TestFactory, RecordingClient>,
        Arc<Mutex<Recorded>>,
        RecordingClient,
        Vec<SealedHeader>,
        Vec<SealedHeader>,
    ) {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 40, STEADY_BLOCK_TIME, 0);
        let (mut driver, recorded, client) =
            chunked_driver(&canonical, &[&canonical, &far], 3, 10);
        recorded.lock().unwrap().syncing.insert(far[9].hash());
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        driver.on_peer_event(session(PeerId::random(), far.last().unwrap(), Some(td))).await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [far[9].hash()]);
        // The backfill's run: it takes the chunk, writes and indexes it, lowers the flag.
        let run = driver.link.backfill_end().begin(PipelineTarget::Sync(far[9].hash()));
        assert!(driver.link.backfill_end().take_chunk(far[9].hash()).is_some());
        insert_canonical(&driver.provider, &far[..10]);
        driver.td.index_canonical(u64::MAX).unwrap();
        run.finish(None);
        let mut recorded_now = recorded.lock().unwrap();
        recorded_now.syncing.remove(&far[9].hash());
        recorded_now.syncing.insert(far[19].hash());
        drop(recorded_now);
        client.forget_requests();
        (driver, recorded, client, canonical, far)
    }

    #[tokio::test]
    async fn a_reached_chunk_starts_the_next_one_without_waiting_for_the_tick() {
        let (mut driver, recorded, client, canonical, far) = a_first_chunk_written().await;

        driver.on_verdict(Verdict { target: far[9].hash(), kind: VerdictKind::Reached }).await;
        // No tick: only what the verdict started is driven.
        driver.settle().await;

        assert_eq!(heads(&recorded), [far[9].hash(), far[9].hash(), far[19].hash()]);
        let base = (12, far[9].hash(), total_difficulty(&canonical) + total_difficulty(&far[..10]));
        assert_eq!(slot(&driver), Some((base, hashes(&far[10..20]))));
        assert_eq!(
            driver.sync.sync_target().as_ref().map(|target| target.head),
            Some(far[19].hash())
        );
        let numbers = requested_numbers(&client);
        assert!(each_once(&numbers), "{numbers:?}");
        assert_eq!((numbers.iter().min(), numbers.iter().max()), (Some(&12), Some(&22)));
    }

    #[tokio::test]
    async fn a_reached_chunk_the_engine_answers_syncing_for_waits_for_the_tick() {
        // The update went out before the engine heard the run finished: the target stays and
        // nothing is resolved; the tick sends it again.
        let (mut driver, recorded, _client, _canonical, far) = a_first_chunk_written().await;
        recorded.lock().unwrap().syncing.insert(far[9].hash());

        driver.on_verdict(Verdict { target: far[9].hash(), kind: VerdictKind::Reached }).await;
        driver.settle().await;

        assert_eq!(heads(&recorded), [far[9].hash(); 2]);
        assert_eq!(
            driver.sync.sync_target().as_ref().map(|target| target.head),
            Some(far[9].hash())
        );
        assert!(driver.sync.resolving().is_none());
        recorded.lock().unwrap().syncing.remove(&far[9].hash());
        driver.on_tick().await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [far[9].hash(), far[9].hash(), far[9].hash(), far[19].hash()]);
    }

    #[tokio::test]
    async fn a_rolled_back_verdict_gives_the_target_up_without_cooling_anything_and_resolves_again(
    ) {
        // The run rolled the node back under the chunk: nothing is wrong with the claim, the
        // head or the peer, so none of them cools down and the next tick resolves the claim again.
        let (mut driver, recorded, far, peer) = syncing_to_a_far_head().await;
        let tip = far.last().unwrap();

        driver.on_verdict(Verdict { target: tip.hash(), kind: VerdictKind::RolledBack }).await;

        assert_eq!(*driver.sync.sync_target(), None);
        assert!(!driver.sync.unavailable().contains_key(&tip.hash()), "the head is cooling");
        assert!(!driver.peer_state.is_peer_cooling(&peer), "the peer is cooling");
        assert_eq!(driver.link.chunk_tip(), None);
        driver.on_tick().await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [tip.hash(); 2]);
        assert_eq!(driver.link.chunk_tip(), Some(tip.hash()));
    }

    #[tokio::test]
    async fn a_backfill_that_always_declines_does_not_make_the_same_claim_resolve_again() {
        // The chunk's tip is not the claimed head: cooling the tip alone would stop nothing, the
        // claim is what is picked again. A verdict that declines the chunk cools both, so no second
        // resolution (a second download and seal pass) starts for the same claim.
        tokio::time::pause();
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 40, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let (mut driver, recorded, client) =
            chunked_driver(&canonical, &[&canonical, &far], 3, 10);
        recorded.lock().unwrap().syncing.insert(far[9].hash());
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        let peer = PeerId::random();
        driver.on_peer_event(session(peer, tip, Some(td))).await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [far[9].hash()]);
        client.forget_requests();

        driver.on_verdict(Verdict { target: far[9].hash(), kind: VerdictKind::Lighter }).await;

        assert_eq!(*driver.sync.sync_target(), None);
        assert!(driver.sync.unavailable().contains_key(&tip.hash()), "the claim is not cooling");
        assert!(driver.sync.unavailable().contains_key(&far[9].hash()), "the tip is not cooling");
        assert_eq!(driver.link.chunk_tip(), None);
        // Neither ticks nor the peer's announcements start another resolution within the cooldown.
        for _ in 0..3 {
            tokio::time::advance(TICK).await;
            driver.on_tick().await;
            driver.settle().await;
        }
        assert!(driver.sync.resolving().is_none());
        assert!(requested_numbers(&client).is_empty(), "the claim was walked again");
        assert_eq!(heads(&recorded), [far[9].hash()]);
    }

    #[tokio::test]
    async fn lost_verdicts_give_the_target_up() {
        let (mut driver, _recorded, far, _peer) = syncing_to_a_far_head().await;
        driver.on_verdicts_missed(3);
        assert_eq!(*driver.sync.sync_target(), None);
        assert!(driver.sync.unavailable().contains_key(&far.last().unwrap().hash()));
        assert_eq!(driver.link.chunk_tip(), None);
    }

    #[tokio::test]
    async fn a_sync_target_whose_backfill_counter_advances_is_kept() {
        // The unwind phase of a backfill and the writes between two pipeline runs move no stage
        // checkpoint, but the backfill counts them: a target is not given up while it does.
        tokio::time::pause();
        let (mut driver, _recorded, far, peer) = syncing_to_a_far_head().await;
        let tip = far.last().unwrap();

        tokio::time::advance(SYNC_TARGET_STALL - Duration::from_secs(1)).await;
        driver.link.backfill_end().record_progress();
        driver.on_tick().await;
        tokio::time::advance(Duration::from_secs(2)).await;
        driver.on_tick().await;
        assert_eq!(driver.sync.sync_target().as_ref().map(|target| target.head), Some(tip.hash()));
        assert!(!driver.peer_state.is_peer_cooling(&peer));

        // Without more progress it expires after the stall time, and the chunk goes with it.
        tokio::time::advance(SYNC_TARGET_STALL).await;
        driver.on_tick().await;
        assert_eq!(*driver.sync.sync_target(), None);
        assert!(driver.peer_state.is_peer_cooling(&peer));
        assert_eq!(driver.link.chunk_tip(), None);
    }

    #[tokio::test]
    async fn no_resolution_starts_while_a_backfill_is_running_or_a_chunk_waits() {
        // The backfill is active (it consumes the chunk): a head that would be walked waits, and
        // so does one while a chunk is in the slot.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let (mut driver, recorded, client) = far_driver(&canonical, &[&canonical, &far], 3);
        driver.link.backfill_end().force_active(true);
        let tip = far.last().unwrap();
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        driver.on_peer_event(session(PeerId::random(), tip, Some(td))).await;
        driver.settle().await;
        assert!(heads(&recorded).is_empty());
        assert!(requested_numbers(&client).is_empty());

        driver.link.backfill_end().force_active(false);
        driver.on_tick().await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [tip.hash()]);
    }

    #[tokio::test]
    async fn an_orphan_chunk_does_not_stop_the_next_resolution() {
        // Whatever left a chunk in the link with no target to own it, the next tick drops it and
        // the claim is resolved: far sync does not stop for good.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let other = valid_chain(Some(&canonical[2]), 6, STEADY_BLOCK_TIME, 4);
        let (mut driver, recorded, _client) = far_driver(&canonical, &[&canonical, &far], 3);
        let base = crate::link::ChunkBase {
            number: 2,
            hash: canonical[2].hash(),
            td: total_difficulty(&canonical),
        };
        driver.link.offer_chunk(Chunk::new(base, other.clone()).unwrap()).unwrap();
        assert_eq!(driver.link.chunk_tip(), Some(other.last().unwrap().hash()));
        let tip = far.last().unwrap();
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(td))).await;
        driver.settle().await;

        assert_eq!(heads(&recorded), [tip.hash()], "the orphan chunk kept the claim from being resolved");
        // VALID: the target ended and so did its chunk; the orphan is long gone.
        assert_eq!(driver.link.chunk_tip(), None);

        // While a backfill is active nothing is dropped: the chunk might be the one it takes.
        driver.link.offer_chunk(Chunk::new(base, other).unwrap()).unwrap();
        driver.link.backfill_end().force_active(true);
        driver.on_tick().await;
        assert!(driver.link.chunk_tip().is_some());
    }

    #[tokio::test]
    async fn a_far_tip_is_not_named_without_its_chunk_when_a_backfill_started_meanwhile() {
        // The resolution produced a chunk, but a backfill is running by the time it is handled:
        // the chunk cannot be handed over, and naming its far tip without it would make the
        // engine start a backfill that finds nothing. Nothing is named, nothing is cooled.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let (mut driver, recorded, _client) = far_driver(&canonical, &[&canonical, &far], 3);
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        let peer = PeerId::random();
        driver.peer_state.peers_mut().insert(peer, PeerHead { td, hash: tip.hash() });
        driver.start_resolution(SyncRequest { peer, hash: tip.hash(), td });
        let resolved = driver.sync.next_resolved().await.unwrap();
        assert!(resolved.chunk().is_some());

        driver.link.backfill_end().force_active(true);
        driver.on_resolved(resolved).await;

        assert!(heads(&recorded).is_empty());
        assert_eq!(*driver.sync.sync_target(), None);
        assert_eq!(driver.link.chunk_tip(), None);
        assert!(!driver.peer_state.is_peer_cooling(&peer));
        assert!(!driver.sync.unavailable().contains_key(&tip.hash()));
        // The claim is resolved again once the backfill is over.
        driver.link.backfill_end().force_active(false);
        driver.on_tick().await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [tip.hash()]);
    }

    // The far path against a peer that lies about the clock, the number or the work, and the
    // cooldowns of what could not be resolved.

    /// A header on `parent` dated `timestamp`, with the difficulty the rules give it.
    fn dated(parent: &SealedHeader, timestamp: u64, salt: u64) -> SealedHeader {
        let params = DifficultyParams::from_chain_spec(&**etc_chainspec::MORDOR);
        let mut header = valid_chain(Some(parent), 1, STEADY_BLOCK_TIME, salt).remove(0).unseal();
        header.timestamp = timestamp;
        header.difficulty = calculate_difficulty(&params, parent, timestamp);
        SealedHeader::seal_slow(header)
    }

    fn now() -> u64 {
        unix_now()
    }

    /// A driver with a liar claiming the most work for a head dated a year ahead, and an honest
    /// peer claiming a little more than the local head for a block that is valid. The test client
    /// resolves a hash to a number, so the liar's head has another number than the honest one.
    fn liar_and_honest_peer() -> (TestDriver, PeerId, SealedHeader, PeerId, SealedHeader) {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let parent = canonical[2].clone();
        let mut header = dated(&parent, now() + 365 * 86_400, 7).unseal();
        header.number = 5;
        header.parent_hash = B256::repeat_byte(0x55);
        let liar_head = SealedHeader::seal_slow(header);
        let honest = valid_chain(Some(&parent), 1, STEADY_BLOCK_TIME, 1).remove(0);
        let client = TestFullBlockClient::default();
        client.insert(liar_head.clone(), BlockBody::default());
        client.insert(honest.clone(), BlockBody::default());
        let driver = driver(&canonical, &client, B256Set::default());
        (driver, PeerId::random(), liar_head, PeerId::random(), honest)
    }

    #[tokio::test]
    async fn a_future_dated_claim_is_cooled_down_so_honest_catch_up_goes_on() {
        // The check of the clock comes before the seal check, so a header dated far ahead costs
        // its peer no proof of work. Claiming the most work with one, the peer was resolved again
        // on every tick, and an honest head was never resolved.
        let (mut driver, liar, liar_head, good, honest) = liar_and_honest_peer();
        let local_td = total_difficulty(&valid_chain(None, 3, STEADY_BLOCK_TIME, 0));
        let (driver, recorded) = (&mut driver.0, &driver.1);
        driver.on_peer_event(session(liar, &liar_head, Some(local_td * U256::from(1000)))).await;
        driver.on_peer_event(session(good, &honest, Some(local_td + honest.difficulty))).await;
        driver.settle().await;
        for _ in 0..5 {
            driver.on_tick().await;
            driver.settle().await;
        }
        assert!(
            recorded.lock().unwrap().forkchoices.iter().any(|f| f.head_block_hash == honest.hash()),
            "the honest head was never named"
        );
        // Not cached as invalid and not penalised, but cooling: the hash and the peer.
        assert!(!driver.live.invalid().contains(&liar_head.hash()));
        assert!(driver.peer_state.peers().contains_key(&liar));
        assert!(driver.peer_state.is_peer_cooling(&liar), "the liar is not cooling");
        assert!(
            driver.sync.unavailable().contains_key(&liar_head.hash()),
            "its head is not cooling"
        );
    }

    #[tokio::test]
    async fn without_the_future_dated_claim_the_honest_head_is_named() {
        // The control of the test above: the same node and the same honest peer, no liar.
        let (mut driver, _liar, _liar_head, good, honest) = liar_and_honest_peer();
        let local_td = total_difficulty(&valid_chain(None, 3, STEADY_BLOCK_TIME, 0));
        driver.0.on_peer_event(session(good, &honest, Some(local_td + honest.difficulty))).await;
        driver.0.settle().await;
        assert_eq!(heads(&driver.1), [honest.hash()]);
    }

    /// A probe that serves the claimed head by hash as what a test scripts for each claimant,
    /// which is how the network's probe serves it: aimed at that peer, so that no other peer's
    /// answer can come back as the claimant's.
    #[derive(Debug, Default)]
    struct HeadProbe {
        answers: Mutex<std::collections::HashMap<PeerId, Result<Header, chain::ProbeFault>>>,
        asked: Mutex<Vec<(PeerId, B256)>>,
    }

    impl chain::ChainProbe for HeadProbe {
        fn header_at(
            &self,
            _peer: PeerId,
            _head: &SealedHeader,
            _number: u64,
        ) -> futures::future::BoxFuture<'static, Result<Header, chain::ProbeFault>> {
            unreachable!("not scripted")
        }

        fn header_numbered(
            &self,
            _peer: PeerId,
            _number: u64,
        ) -> futures::future::BoxFuture<'static, Result<Header, chain::ProbeFault>> {
            unreachable!("not scripted")
        }

        fn header_by_hash(
            &self,
            peer: PeerId,
            hash: B256,
        ) -> Option<futures::future::BoxFuture<'static, Result<Header, chain::ProbeFault>>> {
            self.asked.lock().unwrap().push((peer, hash));
            let answer = self.answers.lock().unwrap().get(&peer).cloned();
            Some(Box::pin(async move { answer.unwrap_or(Err(chain::ProbeFault::NoAnswer)) }))
        }

        fn report_bad(&self, _peer: PeerId) {}

        fn disconnect(&self, _peer: PeerId) {}
    }

    /// A [`TestFullBlockClient`] whose peers answer every request for a header by hash with `other`
    /// instead, as a peer that is not the claimant does when the fetch is not aimed at one.
    #[derive(Clone, Debug, Default)]
    struct ImpostorClient {
        client: TestFullBlockClient,
        other: Header,
    }

    impl DownloadClient for ImpostorClient {
        fn report_bad_message(&self, peer_id: PeerId) {
            self.client.report_bad_message(peer_id)
        }

        fn num_connected_peers(&self) -> usize {
            self.client.num_connected_peers()
        }
    }

    impl HeadersClient for ImpostorClient {
        type Header = Header;
        type Output = <TestFullBlockClient as HeadersClient>::Output;

        fn get_headers_with_priority(
            &self,
            request: HeadersRequest,
            priority: Priority,
        ) -> Self::Output {
            if matches!(request.start, BlockHashOrNumber::Hash(_)) {
                return futures::future::ready(Ok(WithPeerId::new(
                    PeerId::random(),
                    vec![self.other.clone()],
                )));
            }
            self.client.get_headers_with_priority(request, priority)
        }
    }

    impl BodiesClient for ImpostorClient {
        type Body = BlockBody;
        type Output = <TestFullBlockClient as BodiesClient>::Output;

        fn get_block_bodies_with_priority_and_range_hint(
            &self,
            hashes: Vec<B256>,
            priority: Priority,
            range_hint: Option<RangeInclusive<u64>>,
        ) -> Self::Output {
            self.client.get_block_bodies_with_priority_and_range_hint(hashes, priority, range_hint)
        }
    }

    impl BlockClient for ImpostorClient {
        type Block = Block;
    }

    /// What [`head_fetch_rig`] returns.
    type HeadFetchRig = (
        Driver<TestFactory, ImpostorClient>,
        Arc<Mutex<Recorded>>,
        Arc<HeadProbe>,
        SealedHeader,
        SealedHeader,
        U256,
    );

    /// A node over three canonical blocks, an honest head one block above them, another valid head
    /// at the same height, and a shared header client whose peers answer every request with that
    /// other head: the third peer that would answer an undirected fetch of the claimed head.
    /// Returns the driver, its engine's record, the probe, both heads and the claimed work.
    fn head_fetch_rig() -> HeadFetchRig {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let honest = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 1).remove(0);
        let other = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 7).remove(0);
        assert_ne!(honest.hash(), other.hash());
        let client = ImpostorClient { other: other.clone_header(), ..Default::default() };
        for header in &canonical {
            client.client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded, _outcomes) =
            driver_over(&canonical, u64::MAX, client, B256Set::default(), B256Set::default());
        let probe = Arc::new(HeadProbe::default());
        driver.probe = probe.clone();
        let td = total_difficulty(&canonical) + honest.difficulty;
        (driver, recorded, probe, honest, other, td)
    }

    #[tokio::test]
    async fn another_peers_answer_to_the_head_fetch_does_not_cost_the_claimant() {
        // The fetch of the claimed head is aimed at the claimant. The shared client, which any
        // peer answers, would have served the other head, and the claimant would have been
        // removed as a source for a header it did not serve.
        let (mut driver, recorded, probe, honest, _other, td) = head_fetch_rig();
        let peer = PeerId::random();
        probe.answers.lock().unwrap().insert(peer, Ok(honest.clone_header()));

        driver.on_peer_event(session(peer, &honest, Some(td))).await;
        driver.settle().await;

        assert_eq!(*probe.asked.lock().unwrap(), [(peer, honest.hash())]);
        assert_eq!(heads(&recorded), [honest.hash()]);
        assert!(driver.peer_state.peers().contains_key(&peer));
        assert!(!driver.peer_state.is_peer_cooling(&peer));
        assert!(!driver.sync.unavailable().contains_key(&honest.hash()));
    }

    #[tokio::test]
    async fn the_claimants_own_wrong_answer_to_the_head_fetch_removes_it() {
        // The answer that came from the claimant is its own: another header than the one it
        // claimed removes it as a source and cools it down, as before.
        let (mut driver, recorded, probe, honest, other, td) = head_fetch_rig();
        let peer = PeerId::random();
        probe.answers.lock().unwrap().insert(peer, Ok(other.clone_header()));

        driver.on_peer_event(session(peer, &honest, Some(td))).await;
        driver.settle().await;

        assert_eq!(*probe.asked.lock().unwrap(), [(peer, honest.hash())]);
        assert!(heads(&recorded).is_empty());
        assert!(!driver.peer_state.peers().contains_key(&peer));
        assert!(driver.peer_state.is_peer_cooling(&peer));
        assert!(!driver.live.invalid().contains(&honest.hash()));
    }

    #[tokio::test]
    async fn an_empty_or_unanswered_head_fetch_cools_the_claim_and_the_claimant() {
        for fault in [chain::ProbeFault::Unavailable, chain::ProbeFault::NoAnswer] {
            let (mut driver, recorded, probe, honest, _other, td) = head_fetch_rig();
            let peer = PeerId::random();
            probe.answers.lock().unwrap().insert(peer, Err(fault.clone()));

            driver.on_peer_event(session(peer, &honest, Some(td))).await;
            driver.settle().await;

            assert!(heads(&recorded).is_empty(), "{fault:?}");
            assert!(driver.peer_state.peers().contains_key(&peer), "{fault:?}");
            assert!(driver.peer_state.is_peer_cooling(&peer), "{fault:?}");
            assert!(driver.sync.unavailable().contains_key(&honest.hash()), "{fault:?}");
            assert!(!driver.live.invalid().contains(&honest.hash()), "{fault:?}");
        }
    }

    #[tokio::test]
    async fn a_head_fetch_answered_with_more_headers_than_asked_misleads() {
        let (mut driver, recorded, probe, honest, _other, td) = head_fetch_rig();
        let peer = PeerId::random();
        let fault = chain::ProbeFault::Malformed("more headers than asked for");
        probe.answers.lock().unwrap().insert(peer, Err(fault));

        driver.on_peer_event(session(peer, &honest, Some(td))).await;
        driver.settle().await;

        assert!(heads(&recorded).is_empty());
        assert!(!driver.peer_state.peers().contains_key(&peer));
        assert!(driver.peer_state.is_peer_cooling(&peer));
        assert!(driver.sync.unavailable().contains_key(&honest.hash()));
    }

    #[test]
    fn the_answer_to_a_head_fetch_is_one_header() {
        let chain = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let headers: Vec<Header> = chain.iter().map(SealedHeader::clone_header).collect();
        assert_eq!(chain::validate_head_answer(&[]), Err(chain::ProbeFault::Unavailable));
        assert_eq!(chain::validate_head_answer(&headers[..1]), Ok(headers[0].clone()));
        assert_matches!(chain::validate_head_answer(&headers[..2]), Err(chain::ProbeFault::Malformed(_)));
    }

    #[tokio::test]
    async fn a_far_head_dated_far_ahead_is_refused_before_a_header_is_downloaded() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let mut chain = valid_chain(Some(&canonical[2]), 17, STEADY_BLOCK_TIME, 0);
        let future = dated(chain.last().unwrap(), now() + 365 * 86_400, 0);
        chain.push(future.clone());
        let (mut driver, recorded, client) = far_driver(&canonical, &[&canonical, &chain], 3);
        let peer = PeerId::random();
        let td = total_difficulty(&canonical) + total_difficulty(&chain);

        driver.on_peer_event(session(peer, &future, Some(td))).await;
        driver.settle().await;

        // No header was asked for, nothing was handed over, nothing was named.
        assert!(requested_numbers(&client).is_empty());
        assert_eq!(slot(&driver), None);
        assert!(heads(&recorded).is_empty());
        // The claim is cooled, not condemned.
        assert!(driver.peer_state.is_peer_cooling(&peer));
        assert!(driver.sync.unavailable().contains_key(&future.hash()));
        assert!(!driver.live.invalid().contains(&future.hash()));
        assert!(driver.peer_state.peers().contains_key(&peer));
    }

    #[tokio::test]
    async fn a_far_chain_dated_ahead_below_its_head_is_synced_up_to_the_clock() {
        // Two headers dated ahead, the head within the margin and the one below it past the
        // allowed drift: the chain is synced up to the newest header the clock allows.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let mut chain = valid_chain(Some(&canonical[2]), 16, STEADY_BLOCK_TIME, 0);
        let valid = chain.last().unwrap().clone();
        let early = dated(&valid, now() + 30, 0);
        let head = dated(&early, now() + 60, 0);
        chain.extend([early.clone(), head.clone()]);
        let (mut driver, recorded, _client) = far_driver(&canonical, &[&canonical, &chain], 3);
        let peer = PeerId::random();
        let td = total_difficulty(&canonical) + total_difficulty(&chain);

        driver.on_peer_event(session(peer, &head, Some(td))).await;
        driver.settle().await;

        assert_eq!(heads(&recorded).first(), Some(&valid.hash()));
        assert!(!driver.peer_state.is_peer_cooling(&peer));
        for hash in [early.hash(), head.hash()] {
            assert!(!driver.live.invalid().contains(&hash));
        }
    }

    #[tokio::test]
    async fn a_near_head_dated_ahead_is_synced_up_to_its_parent() {
        // A valid block and a child dated past the drift: the valid one is named at once.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let valid = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let future = dated(&valid, now() + 24, 0);
        let client = TestFullBlockClient::default();
        for header in [&valid, &future] {
            client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();
        let td = total_difficulty(&canonical) + valid.difficulty + future.difficulty;

        driver.on_peer_event(session(peer, &future, Some(td))).await;
        driver.settle().await;

        assert_eq!(heads(&recorded).first(), Some(&valid.hash()));
        assert!(!heads(&recorded).contains(&future.hash()));
        assert!(!driver.peer_state.is_peer_cooling(&peer));
        assert!(!driver.live.invalid().contains(&future.hash()));
    }

    #[tokio::test]
    async fn a_head_dated_ahead_of_the_local_head_rests_until_the_clock_allows_it() {
        // Nothing below the clock is new: the claim and its peer rest until the head can pass,
        // not for the usual five minutes, and nothing is cached as invalid.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let future = dated(&canonical[2], now() + 30, 0);
        let client = TestFullBlockClient::default();
        client.insert(future.clone(), BlockBody::default());
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let peer = PeerId::random();
        let td = total_difficulty(&canonical) + future.difficulty;

        driver.on_peer_event(session(peer, &future, Some(td))).await;
        driver.settle().await;

        assert!(heads(&recorded).is_empty());
        assert!(!driver.live.invalid().contains(&future.hash()));
        assert!(driver.peer_state.is_peer_cooling(&peer));
        let until = driver.sync.unavailable()[&future.hash()];
        assert!(until <= Instant::now() + Duration::from_secs(16), "the claim rests too long");
    }

    #[tokio::test(start_paused = true)]
    async fn the_walk_below_a_head_dated_ahead_gets_one_fetch_timeout_in_all() {
        // Each ancestor comes just inside a fetch timeout: two of them outlast the walk's budget.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let early = dated(&canonical[2], now() + 20, 0);
        let late = dated(&early, now() + 21, 0);
        let head = dated(&late, now() + 22, 0);
        let probe: Arc<dyn chain::ChainProbe> = Arc::new(SlowProbe {
            delay: FETCH_TIMEOUT - Duration::from_secs(1),
            chain: vec![canonical[2].clone(), early, late],
        });
        let client = TestFullBlockClient::default();

        let walked = catch_up::valid_prefix(&probe, &client, PeerId::random(), head).await;

        assert!(matches!(walked, Err(ResolveOutcome::HeadUnavailable)));
    }

    /// A probe that answers with what a test scripts, and records what it was asked and told.
    #[derive(Debug, Default)]
    struct ScriptedProbe {
        answer: Mutex<Option<Result<Header, chain::ProbeFault>>>,
        asked: Mutex<Vec<u64>>,
        reported: Mutex<Vec<PeerId>>,
        disconnected: Mutex<Vec<PeerId>>,
    }

    impl chain::ChainProbe for ScriptedProbe {
        fn header_at(
            &self,
            _peer: PeerId,
            _head: &SealedHeader,
            number: u64,
        ) -> futures::future::BoxFuture<'static, Result<Header, chain::ProbeFault>> {
            self.asked.lock().unwrap().push(number);
            let answer = self.answer.lock().unwrap().clone().expect("a scripted answer");
            Box::pin(async move { answer })
        }

        fn header_numbered(
            &self,
            _peer: PeerId,
            _number: u64,
        ) -> futures::future::BoxFuture<'static, Result<Header, chain::ProbeFault>> {
            unreachable!("not scripted")
        }

        fn report_bad(&self, peer: PeerId) {
            self.reported.lock().unwrap().push(peer);
        }

        fn disconnect(&self, peer: PeerId) {
            self.disconnected.lock().unwrap().push(peer);
        }
    }

    #[tokio::test]
    async fn a_head_claiming_far_more_than_a_chunk_is_never_walked_from_its_own_number() {
        // The I2 gate: the head claims block 5,000, a chunk is ten. The driver asks the claimant
        // for its header at local + 10 and walks from that, never from the number the peer chose;
        // an answer with another number is refused before any walk or seal, whatever it is.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let head = SealedHeader::seal_slow(Header {
            number: 5_000,
            parent_hash: B256::repeat_byte(3),
            timestamp: canonical[0].timestamp + 100,
            difficulty: U256::from(1_000_000u64),
            gas_limit: canonical[0].gas_limit,
            ommers_hash: EMPTY_OMMER_ROOT_HASH,
            transactions_root: EMPTY_ROOT_HASH,
            ..Default::default()
        });
        let claimed = total_difficulty(&canonical) * U256::from(1000);
        let faults = [
            (
                Ok(valid_chain(None, 40, STEADY_BLOCK_TIME, 0)[20].clone_header()),
                "a header with another number",
            ),
            (Err(chain::ProbeFault::Malformed("scripted")), "a malformed answer"),
        ];
        for (answer, what) in faults {
            let (mut driver, recorded, client) =
                chunked_driver(&canonical, &[&canonical, slice::from_ref(&head)], 3, 10);
            let seals = Arc::new(RecordingSeals::default());
            driver.seals = seals.clone();
            let probe = Arc::new(ScriptedProbe::default());
            *probe.answer.lock().unwrap() = Some(answer);
            driver.probe = probe.clone();
            let peer = PeerId::random();

            driver.on_peer_event(session(peer, &head, Some(claimed))).await;
            driver.settle().await;

            // Only the target (local + chunk = 12) was asked for, and nothing was downloaded,
            // sealed or named.
            assert_eq!(*probe.asked.lock().unwrap(), [12], "{what}");
            assert!(requested_numbers(&client).is_empty(), "{what}");
            assert!(seals.numbers.lock().unwrap().is_empty(), "{what}: a seal was checked");
            assert!(heads(&recorded).is_empty(), "{what}");
            assert_eq!(slot(&driver), None, "{what}");
            // The claimant that answered with what no honest peer sends is reported, dropped and
            // cooled, and its claim with it.
            assert_eq!(*probe.reported.lock().unwrap(), [peer], "{what}");
            assert!(!driver.peer_state.peers().contains_key(&peer), "{what}");
            assert!(driver.peer_state.is_peer_cooling(&peer), "{what}");
            assert!(driver.sync.unavailable().contains_key(&head.hash()), "{what}");
        }

        // A peer that cannot serve its chain at the target, or does not answer, is refused
        // without a report: that is no proof it lies.
        for fault in [chain::ProbeFault::Unavailable, chain::ProbeFault::NoAnswer, chain::ProbeFault::OutOfRange] {
            let (mut driver, recorded, _client) =
                chunked_driver(&canonical, &[&canonical, slice::from_ref(&head)], 3, 10);
            let probe = Arc::new(ScriptedProbe::default());
            *probe.answer.lock().unwrap() = Some(Err(fault.clone()));
            driver.probe = probe.clone();
            let peer = PeerId::random();
            driver.on_peer_event(session(peer, &head, Some(claimed))).await;
            driver.settle().await;
            assert!(heads(&recorded).is_empty(), "{fault:?}");
            assert!(probe.reported.lock().unwrap().is_empty(), "{fault:?}");
            assert!(driver.peer_state.peers().contains_key(&peer), "{fault:?}");
            assert!(driver.peer_state.is_peer_cooling(&peer), "{fault:?}");
            assert!(driver.sync.unavailable().contains_key(&head.hash()), "{fault:?}");
        }
    }

    #[tokio::test]
    async fn the_client_probe_asks_by_number_and_checks_the_number() {
        let canonical = valid_chain(None, 8, STEADY_BLOCK_TIME, 0);
        let client = RecordingClient::default();
        for header in &canonical {
            client.client.insert(header.clone(), BlockBody::default());
        }
        let probe = chain::ClientProbe(client.clone());
        let head = &canonical[7];
        let found = chain::ChainProbe::header_at(&probe, PeerId::random(), head, 4).await;
        assert_eq!(found.map(|header| header.number), Ok(4));
        assert_eq!(client.requested.lock().unwrap().as_slice(), [(4, 1)]);
    }

    #[tokio::test]
    async fn a_walk_stops_when_a_backfill_becomes_active_and_hands_nothing_over() {
        // The engine starts a backfill for a head the driver gave up at any time, also while a
        // resolution is running: the walk stops at its next batch, decides nothing about the claim
        // and nobody is blamed.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let recording = RecordingClient::default();
        for header in canonical.iter().chain(&far) {
            recording.client.insert(header.clone(), BlockBody::default());
        }
        let hook = Hook::default();
        let client = HookClient { client: recording, hook: hook.clone() };
        let (mut driver, recorded, _outcomes) =
            driver_over(&canonical, u64::MAX, client, B256Set::default(), B256Set::default());
        driver.sync.set_backfill_threshold(3);
        let backfill = driver.link.backfill_end();
        *hook.lock().unwrap() = Some(Box::new(move || backfill.force_active(true)));
        let peer = PeerId::random();
        let td = total_difficulty(&canonical) + total_difficulty(&far);

        driver.on_peer_event(session(peer, tip, Some(td))).await;
        driver.settle().await;

        assert!(hook.lock().unwrap().is_none(), "the walk did not run the hook");
        assert!(heads(&recorded).is_empty());
        assert_eq!(*driver.sync.sync_target(), None);
        assert_eq!(driver.link.chunk_tip(), None);
        assert!(!driver.peer_state.is_peer_cooling(&peer));
        assert!(!driver.sync.unavailable().contains_key(&tip.hash()));

        // Once the backfill is over the same claim is resolved.
        driver.link.backfill_end().force_active(false);
        driver.on_tick().await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [tip.hash()]);
    }

    #[tokio::test]
    async fn a_resolution_that_is_aborted_cools_its_hash_down_instead_of_retrying_every_tick() {
        // A resolution that decided nothing because a task failed: the claim is not the peer's
        // fault, but it is not tried again on every tick either. The hash cools down and the next
        // best claim is tried meanwhile.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let (mut driver, recorded, client) = far_driver(&canonical, &[&canonical, &far], 3);
        let peer = PeerId::random();
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        driver.peer_state.peers_mut().insert(peer, PeerHead { td, hash: tip.hash() });
        *driver.sync.resolving_mut() = Some(tip.hash());
        let aborted = Resolved {
            request: SyncRequest { peer, hash: tip.hash(), td },
            outcome: ResolveOutcome::Aborted,
            outweighed: None,
            dissent_failed: None,
        };

        driver.on_resolved(aborted).await;

        assert!(heads(&recorded).is_empty());
        assert!(driver.sync.unavailable().contains_key(&tip.hash()), "the hash is not cooling");
        assert!(!driver.peer_state.is_peer_cooling(&peer));
        // The next tick does not start another resolution of it.
        driver.on_tick().await;
        assert!(driver.sync.resolving().is_none());
        assert!(requested_numbers(&client).is_empty());
    }

    #[tokio::test]
    async fn a_forged_head_costs_one_seal_check_and_writes_nothing() {
        // A forger who mined nothing: the seal of the lowest header, checked alone first, fails,
        // and no other header of the chunk is checked. On a node with no history this is all it
        // costs (see the costs table of the documentation).
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let forged = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let tip = forged.last().unwrap();
        let (mut driver, recorded, _client) = far_driver(&canonical, &[&canonical, &forged], 3);
        let seals = Arc::new(OnlyThisSeal { accepted: B256::ZERO, calls: AtomicUsize::new(0) });
        driver.seals = seals.clone();
        let before = rows_of_the_database(&driver);
        let td = total_difficulty(&canonical) + total_difficulty(&forged);

        driver.on_peer_event(session(PeerId::random(), tip, Some(td))).await;
        driver.settle().await;

        assert_eq!(seals.calls.load(Ordering::SeqCst), 1, "more than one seal was checked");
        assert!(heads(&recorded).is_empty());
        assert_eq!(slot(&driver), None);
        assert_eq!(rows_of_the_database(&driver), before);
    }

    // ---- many identities cannot keep the honest peers from being resolved ----------------------

    /// A driver whose peers are `liars` identities that each claim far more work than anybody
    /// for a head of their own dated a year ahead (the head of a liar costs it no proof of
    /// work, and resolving it fails), and one honest peer with a valid head and a modest claim.
    fn liars_and_an_honest_peer(
        liars: usize,
    ) -> (TestDriver, Vec<(PeerId, SealedHeader)>, PeerId, SealedHeader) {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let parent = canonical[2].clone();
        let client = TestFullBlockClient::default();
        let mut identities = Vec::new();
        for liar in 0..liars {
            let mut header = dated(&parent, now() + 365 * 86_400, 100 + liar as u64).unseal();
            header.number = 5;
            header.parent_hash = B256::repeat_byte(0x55);
            let head = SealedHeader::seal_slow(header);
            client.insert(head.clone(), BlockBody::default());
            identities.push((PeerId::random(), head));
        }
        let hashes: B256Set = identities.iter().map(|(_, head)| head.hash()).collect();
        assert_eq!(hashes.len(), liars, "the liars' heads are not all different");
        let honest = valid_chain(Some(&parent), 1, STEADY_BLOCK_TIME, 1).remove(0);
        client.insert(honest.clone(), BlockBody::default());
        let driver = driver(&canonical, &client, B256Set::default());
        (driver, identities, PeerId::random(), honest)
    }

    /// Connects the identities and the honest peer and ticks until the honest head is named or
    /// `limit` ticks passed. Returns how many ticks it took.
    async fn ticks_until_the_honest_head_is_named(
        driver: &mut TestDriver,
        liars: &[(PeerId, SealedHeader)],
        honest_peer: PeerId,
        honest: &SealedHeader,
        limit: usize,
    ) -> Option<usize> {
        let local_td = total_difficulty(&valid_chain(None, 3, STEADY_BLOCK_TIME, 0));
        let (driver, recorded) = (&mut driver.0, &driver.1);
        for (index, (peer, head)) in liars.iter().enumerate() {
            let claim = local_td * U256::from(1000) + U256::from(index);
            driver.on_peer_event(session(*peer, head, Some(claim))).await;
        }
        driver
            .on_peer_event(session(honest_peer, honest, Some(local_td + honest.difficulty)))
            .await;
        driver.settle().await;
        for tick in 1..=limit {
            if recorded.lock().unwrap().forkchoices.iter().any(|f| f.head_block_hash == honest.hash())
            {
                return Some(tick - 1);
            }
            driver.on_tick().await;
            driver.settle().await;
        }
        recorded
            .lock()
            .unwrap()
            .forkchoices
            .iter()
            .any(|f| f.head_block_hash == honest.hash())
            .then_some(limit)
    }

    #[tokio::test]
    async fn the_honest_head_is_named_within_a_bounded_number_of_ticks_whatever_the_liars_claim() {
        const LIARS: usize = 60;
        let (mut driver, liars, honest_peer, honest) = liars_and_an_honest_peer(LIARS);
        // A deterministic stand-in for the unpredictable pick: a linear congruential generator.
        let state = Arc::new(AtomicUsize::new(12_345));
        *driver.0.sync.pick_mut() = Box::new(move |len| {
            let next = state.load(Ordering::SeqCst).wrapping_mul(1_103_515_245).wrapping_add(12_345);
            state.store(next, Ordering::SeqCst);
            (next >> 16) % len
        });

        let ticks =
            ticks_until_the_honest_head_is_named(&mut driver, &liars, honest_peer, &honest, 2 * LIARS)
                .await;

        let ticks = ticks.expect("the honest head was never named");
        // Best claim first, every tick resolves one liar and the honest peer comes last, after
        // LIARS ticks; the random picks are what can reach it sooner, and nothing makes it later.
        assert!(ticks <= LIARS, "it took {ticks} ticks");
    }

    #[tokio::test]
    async fn after_a_resolution_that_failed_the_next_candidate_is_the_one_the_pick_chooses() {
        // The first resolution takes the best claim (a liar's) and fails; the next one is chosen
        // by the pick, here the last of the eligible, which is the honest peer's (the lowest
        // claim): it is named on the second tick, however many liars outbid it.
        const LIARS: usize = 60;
        let (mut driver, liars, honest_peer, honest) = liars_and_an_honest_peer(LIARS);
        *driver.0.sync.pick_mut() = Box::new(|len| len - 1);

        let ticks =
            ticks_until_the_honest_head_is_named(&mut driver, &liars, honest_peer, &honest, 10)
                .await;

        assert!(ticks.is_some_and(|ticks| ticks <= 2), "{ticks:?}");
    }

    #[tokio::test]
    async fn even_a_pick_that_always_chooses_the_best_claim_names_the_honest_head_in_time() {
        // The worst case of the choice, a "random" pick that is the best claim again: the
        // cooldowns, which outlive the sessions, still take one liar out of the way for each
        // resolution, so the honest head comes after all of them at the latest.
        const LIARS: usize = 20;
        let (mut driver, liars, honest_peer, honest) = liars_and_an_honest_peer(LIARS);
        *driver.0.sync.pick_mut() = Box::new(|_| 0);

        let ticks =
            ticks_until_the_honest_head_is_named(&mut driver, &liars, honest_peer, &honest, 2 * LIARS)
                .await;

        let ticks = ticks.expect("the honest head was never named");
        assert!(ticks <= LIARS + 1, "it took {ticks} ticks");
    }

    #[tokio::test]
    async fn liars_that_reconnect_with_new_claims_stay_on_cooldown() {
        let (mut driver, liars, honest_peer, honest) = liars_and_an_honest_peer(2);
        let local_td = total_difficulty(&valid_chain(None, 3, STEADY_BLOCK_TIME, 0));
        let (driver, recorded) = (&mut driver.0, &driver.1);
        let (liar, head) = &liars[0];
        driver.on_peer_event(session(*liar, head, Some(local_td * U256::from(1000)))).await;
        driver.settle().await;
        assert!(driver.peer_state.is_peer_cooling(liar));

        // It disconnects and comes back with a fresh claim for another head: it is the same
        // peer, and still cooling, so nobody resolves it.
        driver.on_peer_event(PeerEvent::SessionClosed { peer_id: *liar, reason: None }).await;
        let (_, fresh) = &liars[1];
        driver.on_peer_event(session(*liar, fresh, Some(local_td * U256::from(2000)))).await;
        assert!(driver.sync.resolving().is_none(), "the reconnected liar was resolved again");
        assert!(driver.peer_state.is_peer_cooling(liar));
        driver.on_tick().await;
        assert!(driver.sync.resolving().is_none());

        // The honest peer is the one that is.
        driver
            .on_peer_event(session(honest_peer, &honest, Some(local_td + honest.difficulty)))
            .await;
        driver.settle().await;
        assert_eq!(heads(recorded), [honest.hash()]);
    }


    // ---- the walk, the seals and the weighing of one chunk ---------------------------------------

    #[tokio::test]
    async fn a_walk_attaches_where_its_lowest_header_builds_on_the_local_head() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let (driver, _recorded, client) = far_driver(&canonical, &[&canonical, &far], 3);
        let resolver = driver.resolver();
        let local = driver.local_head().unwrap();

        let linked =
            chain::collect(&resolver, &local, far.last().unwrap(), FORK_VERIFY_DEPTH, None)
                .await
                .unwrap();

        assert_eq!(linked.attachment.hash(), canonical[2].hash());
        assert_eq!(hashes(&linked.held), hashes(&far));
        let numbers = requested_numbers(&client);
        assert!(each_once(&numbers), "{numbers:?}");
        assert_eq!(numbers.len(), far.len() - 1);
    }

    /// A chain above `parent` whose first header is dated `before_parent` seconds before it, so it
    /// breaks the parent rules against it while it is internally valid.
    fn chain_breaking_the_rules_on(parent: &SealedHeader, count: usize) -> Vec<SealedHeader> {
        let mut header = valid_chain(Some(parent), 1, STEADY_BLOCK_TIME, 5).remove(0).unseal();
        header.timestamp = parent.timestamp - 1;
        let first = SealedHeader::seal_slow(header);
        let mut chain = vec![first];
        chain.extend(valid_chain(chain.first(), count - 1, STEADY_BLOCK_TIME, 5));
        chain
    }

    #[tokio::test]
    async fn the_lowest_header_is_held_to_the_parent_rules_against_the_floor() {
        // The downloader is lenient at its floor (it would drop what it fetched otherwise), so
        // the walk checks the last pair itself: a header that names the local head as its parent
        // and breaks the rules against it is refused.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let bad = chain_breaking_the_rules_on(&canonical[2], 8);
        let (driver, ..) = far_driver(&canonical, &[&canonical, &bad], 3);
        let local = driver.local_head().unwrap();

        let linked = chain::collect(
            &driver.resolver(),
            &local,
            bad.last().unwrap(),
            FORK_VERIFY_DEPTH,
            None,
        )
        .await;

        assert_matches!(linked, Err(Far::Refused("the lowest header breaks the parent rules")));
    }

    #[tokio::test]
    async fn the_first_header_of_each_leg_is_held_to_the_parent_rules() {
        // A fork leaves the local chain at block 5 of 10. Leg one takes the fork's headers above the
        // local head and leg two continues below them with a downloader of its own, so the pair
        // across the two legs is the walk's to check: the header at 9 is dated before the fork's
        // header at 10 built on it.
        let canonical = valid_chain(None, 10, FAST_BLOCK_TIME, 0);
        let fork_low = valid_chain(Some(&canonical[5]), 4, FAST_BLOCK_TIME, 1); // 6..=9
        let nine = fork_low.last().unwrap();
        let ten = chain_breaking_the_rules_on(nine, 6);
        let fork: Vec<SealedHeader> = fork_low.iter().chain(&ten).cloned().collect();
        let (driver, ..) = far_driver(&canonical, &[&canonical[..=5], &fork], 3);
        let local = driver.local_head().unwrap();
        // Control: the same fork with a header at 10 that obeys the rules is linked.
        let honest_ten = valid_chain(Some(nine), 6, FAST_BLOCK_TIME, 1);
        let honest: Vec<SealedHeader> = fork_low.iter().chain(&honest_ten).cloned().collect();
        let (control, ..) = far_driver(&canonical, &[&canonical[..=5], &honest], 3);
        let linked = chain::collect(
            &control.resolver(),
            &local,
            honest.last().unwrap(),
            FORK_VERIFY_DEPTH,
            None,
        )
        .await
        .unwrap();
        assert_eq!(linked.attachment.hash(), canonical[5].hash());
        assert_eq!(hashes(&linked.held), hashes(&honest));

        let linked = chain::collect(
            &driver.resolver(),
            &local,
            fork.last().unwrap(),
            FORK_VERIFY_DEPTH,
            None,
        )
        .await;

        assert_matches!(linked, Err(Far::Refused("a header breaks the parent rules")));
    }

    #[tokio::test]
    async fn a_fork_deeper_than_the_verify_depth_is_refused_by_the_walk() {
        // A fork that leaves at block 2 of 10 with a verify depth of 3: the base is block 7, and
        // the walk, which holds the fork from the top down to it, refuses the claim.
        let canonical = valid_chain(None, 10, FAST_BLOCK_TIME, 0);
        let fork = valid_chain(Some(&canonical[2]), 20, FAST_BLOCK_TIME, 1);
        let (driver, ..) = far_driver(&canonical, &[&canonical[..=2], &fork], 3);
        let local = driver.local_head().unwrap();

        let linked =
            chain::collect(&driver.resolver(), &local, fork.last().unwrap(), 3, None).await;

        assert_matches!(
            linked,
            Err(Far::Refused("the fork attaches deeper than the verify depth"))
        );
    }

    #[tokio::test]
    async fn seals_are_checked_lowest_first_and_in_ascending_slices() {
        // 9,000 headers are two slices and a part: the lowest alone first, then the slices from
        // the bottom up, so the Etchash caches are built one epoch at a time.
        let chain = valid_chain(None, 9_000, STEADY_BLOCK_TIME, 0);
        let (mut driver, ..) = far_driver(&chain[..1], &[&chain[..1]], 3);
        let seals = Arc::new(RecordingSeals::default());
        driver.seals = seals.clone();

        chain::seal_chunk(&driver.resolver(), &chain).await.unwrap();

        let order = seals.numbers.lock().unwrap().clone();
        assert_eq!(order.len(), chain.len());
        assert_eq!(order[0], chain[0].number);
        // Every slice is finished before the next starts.
        let slice = chain::SEAL_SLICE as usize;
        let (first, rest) = order[1..].split_at(slice);
        let (second, third) = rest.split_at(slice);
        let max = |part: &[u64]| part.iter().copied().max().unwrap();
        let min = |part: &[u64]| part.iter().copied().min().unwrap();
        assert!(max(first) < min(second) && max(second) < min(third));
        assert_eq!(first.iter().copied().min(), Some(1));
    }

    /// A seal validator that fails every header numbered `from` or above.
    #[derive(Debug)]
    struct FailingFrom {
        from: u64,
        calls: AtomicUsize,
    }

    impl HeaderValidator<Header> for FailingFrom {
        fn validate_header(&self, header: &SealedHeader) -> Result<(), ConsensusError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if header.number >= self.from {
                Err(ConsensusError::other(RejectReason::Engine("bad seal".to_string())))
            } else {
                Ok(())
            }
        }

        fn validate_header_against_parent(
            &self,
            _: &SealedHeader,
            _: &SealedHeader,
        ) -> Result<(), ConsensusError> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn the_lowest_header_that_fails_its_seal_decides_and_a_forgery_costs_one_seal() {
        let chain = valid_chain(None, 9_000, STEADY_BLOCK_TIME, 0);
        let (mut driver, ..) = far_driver(&chain[..1], &[&chain[..1]], 3);

        // Every seal fails from 5,000 up, and the slices are verified in parallel: the lowest
        // failing number is what is reported.
        let seals = Arc::new(FailingFrom { from: 5_000, calls: AtomicUsize::new(0) });
        driver.seals = seals.clone();
        let result = chain::seal_chunk(&driver.resolver(), &chain).await;
        let Err(chain::Sealing::Invalid { number, hash, .. }) = result else {
            panic!("{result:?}");
        };
        assert_eq!((number, hash), (5_000, chain[5_000].hash()));
        // The slice after the failing one was never started.
        assert!(seals.calls.load(Ordering::SeqCst) <= 2 * chain::SEAL_SLICE as usize + 1);

        // A chain whose first seal fails costs that one.
        let seals = Arc::new(FailingFrom { from: 0, calls: AtomicUsize::new(0) });
        driver.seals = seals.clone();
        let result = chain::seal_chunk(&driver.resolver(), &chain).await;
        assert_matches!(result, Err(chain::Sealing::Invalid { number: 0, .. }));
        assert_eq!(seals.calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn a_seal_that_fails_only_by_the_clock_is_transient_and_the_rest_are_invalid() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let mut chain = valid_chain(Some(&canonical[2]), 6, STEADY_BLOCK_TIME, 0);
        chain.push(dated(chain.last().unwrap(), now() + 365 * 86_400, 0));
        let (driver, ..) = far_driver(&canonical, &[&canonical], 3);

        let result = chain::seal_chunk(&driver.resolver(), &chain).await;
        let Err(chain::Sealing::Transient { number, .. }) = result else { panic!("{result:?}") };
        assert_eq!(number, chain.last().unwrap().number);

        // A header that fails on its own (extra data over the limit) is not transient.
        let mut header = chain[2].clone_header();
        header.extra_data = vec![0u8; 33].into();
        let mut bad = chain[..2].to_vec();
        bad.push(SealedHeader::seal_slow(header));
        let result = chain::seal_chunk(&driver.resolver(), &bad).await;
        assert_matches!(result, Err(chain::Sealing::Invalid { number: 5, .. }));
    }

    /// A seal validator that fails the headers numbered `bad` and records the numbers it checks.
    #[derive(Debug, Default)]
    struct SealsFailing {
        bad: Vec<u64>,
        seen: Mutex<Vec<u64>>,
    }

    impl HeaderValidator<Header> for SealsFailing {
        fn validate_header(&self, header: &SealedHeader) -> Result<(), ConsensusError> {
            self.seen.lock().unwrap().push(header.number);
            if self.bad.contains(&header.number) {
                Err(ConsensusError::other(RejectReason::Engine("bad seal".to_string())))
            } else {
                Ok(())
            }
        }

        fn validate_header_against_parent(
            &self,
            _: &SealedHeader,
            _: &SealedHeader,
        ) -> Result<(), ConsensusError> {
            Ok(())
        }
    }

    /// Seals `chain[1..]` of 21 blocks with the block 10 required by the link; `trusted`: it is
    /// also in the trusted set (the checkpoint's), not only an operator's. The seals numbered
    /// `bad` fail. The result and the numbers checked.
    async fn seals_over_a_required_block(
        trusted: bool,
        bad: &[u64],
    ) -> (Result<(), chain::Sealing>, Vec<u64>) {
        let chain = valid_chain(None, 21, STEADY_BLOCK_TIME, 0);
        let (mut driver, ..) = far_driver(&chain[..1], &[&chain[..1]], 3);
        let block = num_hash_of(&chain[10]);
        driver.link = pair(RequiredBlocks::new([block]).unwrap()).0;
        if trusted {
            driver.sync.set_trusted(RequiredBlocks::new([block]).unwrap());
        }
        let seals = Arc::new(SealsFailing { bad: bad.to_vec(), ..Default::default() });
        driver.seals = seals.clone();
        let result = chain::seal_chunk(&driver.resolver(), &chain[1..]).await;
        let seen = seals.seen.lock().unwrap().clone();
        (result, seen)
    }

    fn num_hash_of(header: &SealedHeader) -> alloy_eips::BlockNumHash {
        alloy_eips::BlockNumHash::new(header.number, header.hash())
    }

    #[tokio::test]
    async fn a_bad_seal_at_or_below_a_required_block_of_the_chunk_is_not_verified() {
        let (result, mut seen) = seals_over_a_required_block(true, &[3, 10]).await;
        assert_matches!(result, Ok(()));
        seen.sort_unstable();
        assert_eq!(seen, (11..=20).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn a_bad_seal_above_the_highest_required_block_still_ends_the_sync() {
        let (result, _) = seals_over_a_required_block(true, &[3, 15]).await;
        assert_matches!(result, Err(chain::Sealing::Invalid { number: 15, .. }));
    }

    #[tokio::test]
    async fn an_operators_required_block_does_not_skip_a_seal() {
        // The block is required (by the operator, say) but not in the trusted set.
        let (result, seen) = seals_over_a_required_block(false, &[3]).await;
        assert_matches!(result, Err(chain::Sealing::Invalid { number: 3, .. }));
        assert!(!seen.is_empty());
        let (result, mut seen) = seals_over_a_required_block(false, &[]).await;
        assert_matches!(result, Ok(()));
        seen.sort_unstable();
        assert_eq!(seen, (1..=20).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn a_chain_that_leaves_the_required_chain_above_a_rung_costs_one_seal() {
        // Every header above the required block 10 is forged: the lowest of them is sealed alone
        // first, and it fails.
        let bad: Vec<u64> = (11..=20).collect();
        let (result, seen) = seals_over_a_required_block(true, &bad).await;
        assert_matches!(result, Err(chain::Sealing::Invalid { number: 11, .. }));
        assert_eq!(seen, [11]);
    }

    /// The far chunk resolved from block 2 of a 3-block local chain, over a far chain of 30
    /// blocks, `chunk` headers at a time, with the block `required` (`None`: nothing) required by
    /// the link; `trusted`: it is also in the trusted set. The chunk's target number and the seals
    /// checked.
    async fn far_target_with(trusted: bool, required: Option<u64>, chunk: u64) -> (u64, Vec<u64>) {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 30, STEADY_BLOCK_TIME, 1);
        let (mut driver, ..) = chunked_driver(&canonical, &[&canonical, &far], 3, chunk);
        let blocks: Vec<_> = required
            .map(|number| {
                let found = canonical.iter().chain(&far).find(|header| header.number == number);
                num_hash_of(found.unwrap())
            })
            .into_iter()
            .collect();
        driver.link = pair(RequiredBlocks::new(blocks.clone()).unwrap()).0;
        if trusted {
            driver.sync.set_trusted(RequiredBlocks::new(blocks).unwrap());
        }
        let seals = Arc::new(SealsFailing::default());
        driver.seals = seals.clone();
        let local = driver.local_head().unwrap();
        let head = far.last().unwrap();
        let verify_depth = *driver.sync.verify_depth();
        let far = chain::resolve_far(
            &driver.resolver(),
            PeerId::random(),
            &local,
            head,
            None,
            verify_depth,
        )
        .await;
        let Far::Ready { target, .. } = far else { panic!("{far:?}") };
        let seen = seals.seen.lock().unwrap().clone();
        (target.number, seen)
    }

    #[tokio::test]
    async fn below_the_checkpoint_a_far_chunk_ends_at_a_trusted_block_and_checks_no_seal() {
        // From block 2, a chunk of 10 reaches 12; the trusted block 9 is more than a minimum
        // chunk (5) from the local head, so the chunk ends there and linkage fixes all of it.
        assert_eq!(far_target_with(true, Some(9), 10).await, (9, vec![]));
    }

    #[tokio::test]
    async fn an_operators_required_block_neither_shortens_a_chunk_nor_skips_its_seals() {
        let (target, mut seen) = far_target_with(false, Some(9), 10).await;
        assert_eq!(target, 12);
        seen.sort_unstable();
        assert_eq!(seen, (3..=12).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn a_trusted_block_nearer_than_a_minimum_chunk_does_not_shorten_a_far_chunk() {
        // The minimum chunk is 5: block 6 is 4 from the local head and keeps the chunk its size,
        // block 7 (exactly `local + min_chunk`) ends it, and so does nothing at or below the local
        // head (blocks 1 and 2).
        assert_eq!(far_target_with(true, Some(6), 10).await.0, 12);
        assert_eq!(far_target_with(true, Some(7), 10).await.0, 7);
        assert_eq!(far_target_with(true, Some(2), 10).await.0, 12);
        assert_eq!(far_target_with(true, Some(1), 10).await.0, 12);
        assert_eq!(far_target_with(true, None, 10).await.0, 12);
    }

    #[tokio::test]
    async fn the_near_walk_skips_the_seals_a_required_block_fixes() {
        // A fork off block 2 of 8, its block 5 required: the walk holds blocks 3 to 7, and the
        // seals of 3 to 5 are not checked when the block is trusted.
        for (trust, expected) in [(true, vec![6, 7]), (false, vec![3, 4, 5, 6, 7])] {
            let canonical = valid_chain(None, 8, STEADY_BLOCK_TIME, 0);
            let fork = valid_chain(Some(&canonical[2]), 5, FAST_BLOCK_TIME, 1);
            let (mut driver, ..) = far_driver(&canonical, &[&canonical[..=2], &fork], 10);
            let block = num_hash_of(&fork[2]);
            driver.link = pair(RequiredBlocks::new([block]).unwrap()).0;
            if trust {
                driver.sync.set_trusted(RequiredBlocks::new([block]).unwrap());
            }
            let seals = Arc::new(SealsFailing::default());
            driver.seals = seals.clone();
            let local = driver.local_head().unwrap();

            let far = chain::resolve_near(
                &driver.resolver(),
                &local,
                fork.last().unwrap(),
                None,
                FORK_VERIFY_DEPTH,
            )
            .await;

            assert_matches!(far, Far::Proven { .. }, "{far:?}");
            let mut seen = seals.seen.lock().unwrap().clone();
            seen.sort_unstable();
            assert_eq!(seen, expected, "trust {trust}");
        }
    }

    #[tokio::test]
    async fn seal_checking_stops_when_a_backfill_becomes_active() {
        let chain = valid_chain(None, 9_000, STEADY_BLOCK_TIME, 0);
        let (mut driver, ..) = far_driver(&chain[..1], &[&chain[..1]], 3);
        driver.seals = Arc::new(RecordingSeals::default());
        driver.link.backfill_end().force_active(true);
        let result = chain::seal_chunk(&driver.resolver(), &chain).await;
        assert_matches!(result, Err(chain::Sealing::Busy));
    }

    #[tokio::test]
    async fn a_chain_attached_where_the_total_difficulty_is_not_indexed_waits_and_then_attaches() {
        // The attachment block's total difficulty (and its parent's) is not stored yet, as after a
        // backfill the indexer has not caught up with: nothing can be added up. The hash cools
        // down, the peer does not, nothing is kept, and a retry works once the indexer is there.
        let canonical = valid_chain(None, 8, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[7]), 12, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let client = RecordingClient::default();
        for header in canonical.iter().chain(&far) {
            client.client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded, _outcomes) =
            driver_over(&canonical, 3, client, B256Set::default(), B256Set::default());
        driver.sync.set_backfill_threshold(3);
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        let peer = PeerId::random();
        driver.peer_state.peers_mut().insert(peer, PeerHead { td, hash: tip.hash() });

        // The resolution is started by hand: with the local head not indexed no peer is a
        // candidate for the loop either.
        driver.start_resolution(SyncRequest { peer, hash: tip.hash(), td });
        let resolved = driver.sync.next_resolved().await.unwrap();
        assert!(resolved.chunk().is_none());
        driver.on_resolved(resolved).await;
        assert!(heads(&recorded).is_empty());
        assert_eq!(slot(&driver), None);
        assert!(!driver.peer_state.is_peer_cooling(&peer), "the peer is not to blame");
        assert!(driver.sync.unavailable().contains_key(&tip.hash()));

        driver.td.index_canonical(u64::MAX).unwrap();
        driver.sync.unavailable_mut().clear();
        driver.on_tick().await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [tip.hash()]);
    }

    #[tokio::test]
    async fn a_near_fork_whose_claim_exceeds_its_work_is_refused_before_any_seal() {
        // A real heavier fork inside the near range whose peer claims more than the fork's
        // verified work: the claim is held to the work as the walk ends, as on the far path, so
        // the lie costs the headers and none of the seals.
        let client = TestFullBlockClient::default();
        let (canonical, fork) = heavier_fork(&client);
        let (mut driver, recorded, _outcomes) =
            driver_over(&canonical, u64::MAX, client, B256Set::default(), B256Set::default());
        let seals = Arc::new(RecordingSeals::default());
        driver.seals = seals.clone();
        let tip = fork.last().unwrap();
        let real = total_difficulty(&canonical[..=29]) + total_difficulty(&fork);
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(real + U256::from(1)))).await;
        driver.settle().await;

        assert!(heads(&recorded).is_empty());
        assert!(driver.peer_state.is_peer_cooling(&peer));
        // The headers are hash-linked to the head it named: its lie, and it is no source any more.
        assert!(!driver.peer_state.peers().contains_key(&peer));
        assert!(driver.sync.unavailable().contains_key(&tip.hash()));
        assert_eq!(seals.numbers.lock().unwrap().len(), 0, "seals were paid for a refused claim");

        // The same fork with the claim it can pay for is followed, and every seal is checked.
        let client = TestFullBlockClient::default();
        let (canonical, fork) = heavier_fork(&client);
        let (mut driver, recorded, _outcomes) =
            driver_over(&canonical, u64::MAX, client, B256Set::default(), B256Set::default());
        let seals = Arc::new(RecordingSeals::default());
        driver.seals = seals.clone();
        driver.on_peer_event(session(PeerId::random(), fork.last().unwrap(), Some(real))).await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [fork.last().unwrap().hash()]);
        assert_eq!(seals.numbers.lock().unwrap().len(), fork.len());
    }

    #[tokio::test]
    async fn a_final_chunk_with_less_work_than_claimed_reports_and_drops_its_claimant() {
        // The headers of the chunk hash-link to the claimed head and carry less work than the
        // claimant said: nobody else's doing. It is reported to the network, dropped as a source
        // and rests, and no seal is paid for.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let real = total_difficulty(&canonical) + total_difficulty(&far);
        let (mut driver, recorded, client) = far_driver(&canonical, &[&canonical, &far], 3);
        let probe = Arc::new(SearchProbe::over(&client));
        driver.probe = probe.clone();
        let seals = Arc::new(RecordingSeals::default());
        driver.seals = seals.clone();
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(real + U256::from(1)))).await;
        driver.settle().await;

        assert!(heads(&recorded).is_empty());
        assert_eq!(slot(&driver), None);
        assert_eq!(*probe.reported.lock().unwrap(), [peer]);
        assert!(!driver.peer_state.peers().contains_key(&peer), "the peer is still a source");
        assert!(driver.peer_state.is_peer_cooling(&peer));
        assert!(driver.sync.unavailable().contains_key(&tip.hash()));
        assert!(seals.numbers.lock().unwrap().is_empty(), "a seal was paid for the lie");

        // The same claim at the true work is followed, and nobody is reported.
        let (mut driver, recorded, client) = far_driver(&canonical, &[&canonical, &far], 3);
        let probe = Arc::new(SearchProbe::over(&client));
        driver.probe = probe.clone();
        recorded.lock().unwrap().syncing.insert(tip.hash());
        driver.on_peer_event(session(PeerId::random(), tip, Some(real))).await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [tip.hash()]);
        assert!(probe.reported.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn an_intermediate_chunk_of_an_inflated_claim_is_neither_penalised_nor_refused() {
        // Only the final chunk, whose tip is the claimed head, is held to the claim: the work above
        // an intermediate tip says nothing about the total the claimant gave for its head.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let real = total_difficulty(&canonical) + total_difficulty(&far);
        let (mut driver, recorded, client) =
            chunked_driver(&canonical, &[&canonical, &far], 3, 10);
        let probe = Arc::new(SearchProbe::over(&client));
        driver.probe = probe.clone();
        recorded.lock().unwrap().syncing.insert(far[9].hash());
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(real * U256::from(2)))).await;
        driver.settle().await;

        assert_eq!(heads(&recorded), [far[9].hash()]);
        assert!(probe.reported.lock().unwrap().is_empty());
        assert!(driver.peer_state.peers().contains_key(&peer));
    }

    /// A driver over `local` whose header client serves the head asked for by hash and never a
    /// range by number, and whose probe answers from `claimant`'s chain except where it "shares"
    /// the local chain (`shares`). Verify depth 5, maximum fork depth 40, chunks of 10.
    fn silent_walk_driver(
        local: &[SealedHeader],
        claimant: &[SealedHeader],
        shares: impl Fn(u64) -> bool + Send + Sync + 'static,
    ) -> (Driver<TestFactory, SilentRangesClient>, Arc<Mutex<Recorded>>, Arc<SearchProbe>) {
        let silent = SilentRangesClient::default();
        let served = silent.client.clone();
        walk_driver(silent, &served, local, claimant, shares)
    }

    /// [`silent_walk_driver`] with the walk's header client `client`, whose headers are those of
    /// `served` (filled here with `claimant`'s chain).
    fn walk_driver<C: BlockClient<Block = Block> + 'static>(
        client: C,
        served: &TestFullBlockClient,
        local: &[SealedHeader],
        claimant: &[SealedHeader],
        shares: impl Fn(u64) -> bool + Send + Sync + 'static,
    ) -> (Driver<TestFactory, C>, Arc<Mutex<Recorded>>, Arc<SearchProbe>) {
        let probe_client = RecordingClient::default();
        for header in claimant {
            served.insert(header.clone(), BlockBody::default());
            probe_client.client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded, _outcomes) =
            driver_over(local, u64::MAX, client, B256Set::default(), B256Set::default());
        driver.sync.set_backfill_threshold(3);
        driver.sync.set_chunk(10);
        *driver.sync.verify_depth_mut() = 5;
        driver.sync.set_max_fork_depth(40);
        let probe = Arc::new(SearchProbe::over(&probe_client).sharing(local.to_vec(), shares));
        driver.probe = probe.clone();
        (driver, recorded, probe)
    }

    /// The claimant's chain of the deep-walk tests: the local chain (0 to 32) up to block 2, then
    /// a fork of its own up to 42, heavier.
    fn deep_fork(canonical: &[SealedHeader]) -> Vec<SealedHeader> {
        let fork = valid_chain(Some(&canonical[2]), 40, FAST_BLOCK_TIME, 1);
        assert_eq!(fork.last().unwrap().number, 42);
        let claimant: Vec<_> = canonical[..=2].iter().chain(&fork).cloned().collect();
        let heavier = total_difficulty(&claimant) > total_difficulty(canonical);
        assert!(heavier, "the fork is not heavier");
        claimant
    }

    /// An honest claimant shows a common ancestor 30 blocks below the local head (verify depth 5),
    /// and the walk's header client, `client` over `served`, starves or slows the walk down to it:
    /// what other peers can do, since the walk asks any peer. Only the usual cooldowns follow and
    /// the claimant keeps the deep walk.
    async fn an_honest_deep_claimant_keeps_the_deep_walk<C: BlockClient<Block = Block> + 'static>(
        client: C,
        served: &TestFullBlockClient,
    ) {
        let canonical = valid_chain(None, 33, STEADY_BLOCK_TIME, 0);
        let claimant = deep_fork(&canonical);
        let tip = claimant.last().unwrap();
        let td = total_difficulty(&claimant);
        let (mut driver, recorded, probe) =
            walk_driver(client, served, &canonical, &claimant, |n| n <= 2);
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(td))).await;
        driver.settle().await;

        assert!(heads(&recorded).is_empty());
        assert_eq!(*driver.sync.sync_target(), None);
        assert_eq!(probe.asked.lock().unwrap().last(), Some(&2), "the ancestor was not shown");
        assert!(probe.reported.lock().unwrap().is_empty(), "a starved walk was reported");
        assert!(driver.peer_state.peers().contains_key(&peer), "the peer lost its claim");
        assert!(driver.peer_state.is_peer_cooling(&peer));
        assert!(!driver.peer_state.deep_walk_denied(&peer), "the peer lost the deep walk");
        assert!(driver.sync.unavailable().contains_key(&tip.hash()));

        // The usual rest, not an hour; then the same deep walk is made again.
        tokio::time::advance(PEER_COOLDOWN.max(UNAVAILABLE_COOLDOWN) + Duration::from_secs(1))
            .await;
        assert!(!driver.peer_state.is_peer_cooling(&peer), "the peer rests longer than usual");
        let before = Instant::now();
        driver.catch_up().await;
        driver.settle().await;
        assert!(before.elapsed() >= WALK_STALL, "the deep walk was not made again");
        assert!(!driver.peer_state.deep_walk_denied(&peer));
    }

    #[tokio::test]
    async fn an_honest_claimant_whose_deep_walk_other_peers_starve_keeps_the_deep_walk() {
        // Nobody serves the headers down to the ancestor: the walk ends "headers unavailable".
        tokio::time::pause();
        let silent = SilentRangesClient::default();
        let served = silent.client.clone();
        an_honest_deep_claimant_keeps_the_deep_walk(silent, &served).await;
    }

    #[tokio::test]
    async fn an_honest_claimant_whose_deep_walk_other_peers_slow_keeps_the_deep_walk() {
        // The headers come one request per `DRIP`: the walk ends "headers too slow".
        tokio::time::pause();
        let dripping = DrippingClient::default();
        let served = dripping.client.clone();
        an_honest_deep_claimant_keeps_the_deep_walk(dripping, &served).await;
    }

    #[tokio::test]
    async fn a_deep_walk_failing_on_the_claimants_chain_costs_an_hour_and_the_deep_walk() {
        // The claimant shows a common ancestor 30 blocks below the local head (verify depth 5), and
        // the lowest header of its chain, hash-linked to the head it claimed, breaks the parent
        // rules against it: its chain is at fault and it chose how deep the walk goes, so it rests
        // for an hour and is not walked below the verify depth again this session. Its claim rests
        // the usual time, other peers may claim the same head.
        tokio::time::pause();
        let canonical = valid_chain(None, 33, STEADY_BLOCK_TIME, 0);
        let fork = chain_breaking_the_rules_on(&canonical[2], 40);
        let tip = fork.last().unwrap();
        assert_eq!(tip.number, 42);
        let claimant: Vec<_> = canonical[..=2].iter().chain(&fork).cloned().collect();
        let fork_td = total_difficulty(&canonical) * U256::from(2);
        let client = RecordingClient::default();
        let served = client.client.clone();
        let (mut driver, recorded, probe) =
            walk_driver(client.clone(), &served, &canonical, &claimant, |n| n <= 2);
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(fork_td))).await;
        driver.settle().await;

        assert!(heads(&recorded).is_empty());
        assert_eq!(*driver.sync.sync_target(), None);
        assert_eq!(probe.asked.lock().unwrap().last(), Some(&2), "the ancestor was not shown");
        assert_eq!(client.lowest_requested(), Some(3), "the walk did not reach the ancestor");
        assert!(probe.reported.lock().unwrap().is_empty(), "a broken rule was reported");
        assert!(driver.peer_state.peers().contains_key(&peer), "the peer lost its claim");
        assert!(driver.peer_state.is_peer_cooling(&peer));
        assert!(driver.peer_state.deep_walk_denied(&peer));
        assert!(driver.sync.unavailable().contains_key(&tip.hash()));
        client.forget_requests();

        // The peer rests an hour, the claim only five minutes.
        tokio::time::advance(UNAVAILABLE_COOLDOWN + Duration::from_secs(1)).await;
        assert!(driver.peer_state.is_peer_cooling(&peer));
        let claim_until = driver.sync.unavailable().get(&tip.hash()).copied();
        assert!(claim_until.is_some_and(|until| until <= Instant::now()), "the claim rests longer");
        tokio::time::advance(DEEP_WALK_COOLDOWN - UNAVAILABLE_COOLDOWN).await;
        assert!(!driver.peer_state.is_peer_cooling(&peer));

        // Back from its rest it is resolved again, but not walked below the verify depth: no
        // header is asked for, and it rests the usual time.
        driver.catch_up().await;
        driver.settle().await;
        assert_eq!(client.lowest_requested(), None, "the deep walk was made again");
        assert!(heads(&recorded).is_empty());
        assert!(driver.peer_state.is_peer_cooling(&peer));
        tokio::time::advance(PEER_COOLDOWN + Duration::from_secs(1)).await;
        assert!(!driver.peer_state.is_peer_cooling(&peer));
        assert!(driver.peer_state.deep_walk_denied(&peer));

        // A new session of the peer has the privilege back.
        driver.on_peer_event(PeerEvent::SessionClosed { peer_id: peer, reason: None }).await;
        assert!(!driver.peer_state.deep_walk_denied(&peer));
    }

    #[tokio::test]
    async fn a_walk_that_produces_nothing_without_a_deep_ancestor_only_cools_the_peer_down() {
        // The claimant's chain extends the local one: the ancestor search finds nothing deep, and
        // a walk nobody serves is what it always was, an unavailable head: the usual cooldowns,
        // and no loss of the deep walk.
        tokio::time::pause();
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let claimant: Vec<_> = canonical.iter().chain(&far).cloned().collect();
        let td = total_difficulty(&claimant);
        let (mut driver, recorded, probe) = silent_walk_driver(&canonical, &claimant, |n| n <= 2);
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(td))).await;
        driver.settle().await;

        assert!(heads(&recorded).is_empty());
        assert!(probe.reported.lock().unwrap().is_empty());
        assert!(driver.peer_state.peers().contains_key(&peer));
        assert!(driver.peer_state.is_peer_cooling(&peer));
        assert!(!driver.peer_state.deep_walk_denied(&peer));
        tokio::time::advance(PEER_COOLDOWN + Duration::from_secs(1)).await;
        assert!(!driver.peer_state.is_peer_cooling(&peer), "the peer rests longer than usual");
    }

    #[tokio::test]
    async fn a_valid_update_for_another_block_does_not_make_the_engine_forget_the_chunks_tip() {
        // The engine forgets the head it is syncing to when it answers VALID, and would then
        // download the chunk's blocks live instead of backfilling to them: the tip is named again
        // right after, while the chunk waits in the link.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let (mut driver, recorded, _client) = far_driver(&canonical, &[&canonical, &far], 3);
        recorded.lock().unwrap().syncing.insert(tip.hash());
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        driver.on_peer_event(session(PeerId::random(), tip, Some(td))).await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [tip.hash()]);
        assert!(driver.sync.sync_target().as_ref().is_some_and(|target| target.has_chunk));

        // An update for the local head (VALID) is followed by the tip again.
        let status = driver.send_forkchoice(canonical[2].hash()).await;
        assert_eq!(status, Some(PayloadStatusEnum::Valid));
        assert_eq!(heads(&recorded), [tip.hash(), canonical[2].hash(), tip.hash()]);
        assert!(slot(&driver).is_some(), "the chunk is still there");

        // Not while the backfill runs (it has its target), not for the tip itself, and not when
        // the target has no chunk.
        driver.link.backfill_end().force_active(true);
        driver.send_forkchoice(canonical[2].hash()).await;
        assert_eq!(heads(&recorded).len(), 4);
        driver.link.backfill_end().force_active(false);
        driver.send_forkchoice(tip.hash()).await;
        assert_eq!(heads(&recorded).len(), 5);
        driver.link.drop_chunk();
        driver.send_forkchoice(canonical[2].hash()).await;
        assert_eq!(heads(&recorded).len(), 6);
    }

    // ---- a cheap chain under a lying claim ---------------------------------------------------
    //
    // A peer that claims enormous work can feed a node far behind a valid chain of minimum
    // difficulty, one chunk at a time. The honest chain is kept from being lost by the
    // common-ancestor search (forks up to the maximum fork depth) and the claimant rotation.

    /// The (number, hash) of the block `number` of `chain`, whose first block is `first`.
    fn block_of(chain: &[SealedHeader], number: u64) -> (u64, B256) {
        let header = chain.iter().find(|header| header.number == number).expect("a block");
        (number, header.hash())
    }

    /// The node of the cheap-chain scenario: a canonical chain of three blocks, the liar's cheap
    /// extension of 80 blocks (minimum difficulty) and the honest chain, forking at block 2 with
    /// the real, growing difficulty. The first chunk (ten blocks) of the cheap chain was named and
    /// the backfill wrote it (simulated). The verify depth stands for 90,000 blocks.
    struct CheapChain {
        canonical: Vec<SealedHeader>,
        cheap: Vec<SealedHeader>,
        honest: Vec<SealedHeader>,
        honest_td: U256,
    }

    fn cheap_chain() -> CheapChain {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let cheap = valid_chain(Some(&canonical[2]), 80, 120, 7);
        let honest = valid_chain(Some(&canonical[2]), 80, FAST_BLOCK_TIME, 1);
        let honest_td = total_difficulty(&canonical) + total_difficulty(&honest);
        assert!(honest_td > total_difficulty(&canonical) + total_difficulty(&cheap));
        CheapChain { canonical, cheap, honest, honest_td }
    }

    /// The node after the liar's first chunk was written, restarted over a client that serves the
    /// honest chain too.
    async fn after_the_cheap_chunk(
        chain: &CheapChain,
    ) -> (Driver<TestFactory, RecordingClient>, Arc<Mutex<Recorded>>, RecordingClient) {
        let CheapChain { canonical, cheap, honest, .. } = chain;
        let (mut driver, recorded, _client) = chunked_driver(canonical, &[canonical, cheap], 3, 10);
        let liar = PeerId::random();
        driver
            .on_peer_event(session(liar, cheap.last().unwrap(), Some(U256::MAX >> 8)))
            .await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [cheap[9].hash()], "the cheap chunk was not named");
        insert_canonical(&driver.provider, &cheap[..10]);
        driver.td.index_canonical(u64::MAX).unwrap();

        let client = RecordingClient::default();
        for header in canonical.iter().chain(honest) {
            client.client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded) = restarted(&driver, &client);
        *driver.sync.verify_depth_mut() = 5;
        (driver, recorded, client)
    }

    #[tokio::test]
    async fn an_honest_heavier_chain_is_adopted_over_the_cheap_chunk_of_a_lying_claim() {
        let chain = cheap_chain();
        let (mut driver, recorded, _client) = after_the_cheap_chunk(&chain).await;
        // The engine backfills to the chunk's tip (SYNCING), so the chunk waits in the link.
        recorded.lock().unwrap().syncing.insert(chain.honest[19].hash());
        let honest_peer = PeerId::random();

        driver
            .on_peer_event(session(
                honest_peer,
                chain.honest.last().unwrap(),
                Some(chain.honest_td),
            ))
            .await;
        driver.settle().await;

        // The honest chain forks at block 2, 10 blocks below the local head, deeper than the verify
        // depth: the search finds the fork point and its first chunk is named, holding the honest
        // chain from the fork point on.
        assert_eq!(heads(&recorded), [chain.honest[19].hash()]);
        assert!(!driver.peer_state.is_peer_cooling(&honest_peer));
        let (_, headers) = slot(&driver).expect("the chunk was handed over");
        let tail: Vec<_> = headers[headers.len() - 20..].to_vec();
        assert_eq!(tail, hashes(&chain.honest[..20]));
        assert_eq!(driver.sync.sync_target().as_ref().map(|target| target.has_chunk), Some(true));
    }

    #[tokio::test]
    async fn a_fork_deeper_than_the_maximum_fork_depth_is_refused_and_nothing_is_sealed_or_written()
    {
        // Three cheap chunks: the local head is 32 and the honest chain forks at 2, 30 below it.
        // Allowed down to 30, refused at 29 (its first block, 3, is the cheap chain's).
        let chain = cheap_chain();
        for (maximum, refused) in [(30u64, false), (29, true)] {
            let (mut driver, recorded, _client) = after_the_cheap_chunk(&chain).await;
            insert_canonical(&driver.provider, &chain.cheap[10..30]);
            driver.td.index_canonical(u64::MAX).unwrap();
            driver.sync.set_max_fork_depth(maximum);
            let seals = Arc::new(RecordingSeals::default());
            driver.seals = seals.clone();
            let peer = PeerId::random();
            let local = driver.local_head().unwrap();
            assert_eq!(local.number, 32);
            let head = chain.honest.last().unwrap();
            let before = rows_of_the_database(&driver);

            let far = chain::resolve_far(
                &driver.resolver(),
                peer,
                &local,
                head,
                Some(chain.honest_td),
                *driver.sync.verify_depth(),
            )
            .await;

            assert_eq!(rows_of_the_database(&driver), before, "something was written");
            assert_eq!(slot(&driver), None);
            if refused {
                assert_matches!(far, Far::ForkTooDeep);
                assert!(seals.checked().is_empty(), "a seal was checked");
            } else {
                assert_matches!(far, Far::Ready { .. });
            }

            // The same through the driver: refused claims cool the claim and the peer down, and
            // nothing is named. This refusal is the operator's to act on and the same claim comes
            // back at every cooldown, so it rests for an hour (and warns once for it).
            let start = Instant::now();
            recorded.lock().unwrap().syncing.insert(chain.honest[39].hash());
            driver.on_peer_event(session(peer, head, Some(chain.honest_td))).await;
            driver.settle().await;
            assert_eq!(heads(&recorded).is_empty(), refused);
            assert_eq!(driver.peer_state.is_peer_cooling(&peer), refused);
            assert_eq!(driver.sync.unavailable().contains_key(&head.hash()), refused);
            if refused {
                let until = driver.sync.unavailable()[&head.hash()];
                assert!(until >= start + UNWIND_REFUSED_COOLDOWN, "the claim rests too little");
            }
        }
    }

    #[tokio::test]
    async fn the_ancestor_search_does_not_widen_what_the_engine_downloads_live() {
        // A near head (the engine downloads its blocks itself) whose fork leaves below the verify
        // depth is refused however deep the search would allow: no probe is made, the walk is the
        // verify depth's.
        let canonical = valid_chain(None, 10, FAST_BLOCK_TIME, 0);
        let fork = valid_chain(Some(&canonical[2]), 8, FAST_BLOCK_TIME, 1);
        let (mut driver, ..) = far_driver(&canonical, &[&canonical[..=2], &fork], 10);
        let probe = Arc::new(SearchProbe::over(&driver.client));
        driver.probe = probe.clone();
        let local = driver.local_head().unwrap();

        let tip = fork.last().unwrap();
        let near = chain::resolve_near(&driver.resolver(), &local, tip, None, 3).await;

        assert_matches!(near, Far::Refused("the fork attaches deeper than the verify depth"));
        assert!(probe.asked.lock().unwrap().is_empty(), "the near path asked the claimant");
    }

    #[tokio::test]
    async fn a_chain_taller_than_the_honest_one_keeps_it_out_when_the_honest_head_is_near() {
        // Pins the current behaviour (a known limit, not a design): the cheap chain is TALLER than
        // the honest one but the honest chain has far more work, and the honest head is below the
        // engine's backfill threshold. It is a near head, so the far path and its ancestor search
        // are not used, and a fork deeper than the verify depth is refused by the near walk.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let cheap = valid_chain(Some(&canonical[2]), 305, 120, 7);
        let honest = valid_chain(Some(&canonical[2]), 300, FAST_BLOCK_TIME, 1);
        let cheap_td = total_difficulty(&canonical) + total_difficulty(&cheap);
        let honest_td = total_difficulty(&canonical) + total_difficulty(&honest);
        assert!(honest_td > cheap_td, "the honest chain has more work");
        let state: Vec<_> = canonical.iter().chain(&cheap).cloned().collect();
        for head in [&honest[299], &honest[150], &honest[10]] {
            let (mut driver, recorded, client) = far_driver(&state, &[&canonical, &honest], 3);
            *driver.sync.verify_depth_mut() = 8;
            let probe = Arc::new(SearchProbe::over(&client));
            driver.probe = probe.clone();
            let seals = Arc::new(RecordingSeals::default());
            driver.seals = seals.clone();
            let peer = PeerId::random();
            let local = driver.local_head().unwrap();
            assert!(head.number < local.number && !is_far(local.number, head.number, 3));
            // What the near walk says, in the words of its refusal: the head just above the
            // verify depth's floor attaches too deep; one at or below the floor is not even
            // above it.
            let near =
                chain::resolve_near(&driver.resolver(), &local, head, Some(honest_td), 8).await;
            let reason = if head.number > local.number - 8 {
                "the fork attaches deeper than the verify depth"
            } else {
                "the target is not above the verify depth"
            };
            assert_matches!(near, Far::Refused(found) if found == reason);

            driver.on_peer_event(session(peer, head, Some(honest_td))).await;
            driver.settle().await;

            assert!(heads(&recorded).is_empty(), "head {}", head.number);
            assert_eq!(slot(&driver), None);
            assert!(driver.peer_state.is_peer_cooling(&peer));
            assert!(seals.checked().is_empty(), "a seal was checked");
            assert!(probe.asked.lock().unwrap().is_empty(), "the far path's search ran");
        }
    }

    // ---- known limits of the recovery ---------------------------------------------------------
    //
    // The next two tests pin a known limit, not desired behaviour (`docs/architecture/
    // cheap-chain.md`, "Deep forks and shorter, heavier chains"): where the honest chain stays out
    // of reach. If one starts to fail because the node got better, update the test and the docs.

    #[tokio::test]
    async fn one_deep_chunk_of_the_attacker_puts_the_honest_chain_past_the_maximum_fork_depth() {
        // The node is on the honest chain (head 42). An attacker whose chain forks at 2 (the maximum
        // fork depth below the head) and out-works the 40 honest blocks uses the search for ITS
        // chunk; one chunk later the honest chain forks past the maximum and is refused for good
        // although it is far heavier. The attacker needs real work for this.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let honest = valid_chain(Some(&canonical[2]), 200, STEADY_BLOCK_TIME, 0);
        let attacker = valid_chain(Some(&canonical[2]), 60, FAST_BLOCK_TIME, 1);
        let local: Vec<_> = canonical.iter().chain(&honest[..40]).cloned().collect();
        assert_eq!(local.last().unwrap().number, 42);
        let local_td = total_difficulty(&local);
        let attacker_at_52 = total_difficulty(&canonical) + total_difficulty(&attacker[..50]);
        let honest_td = total_difficulty(&canonical) + total_difficulty(&honest);
        assert!(attacker_at_52 > local_td && honest_td > attacker_at_52);

        let (mut driver, recorded, _client) =
            chunked_driver(&local, &[&canonical, &attacker], 3, 10);
        *driver.sync.verify_depth_mut() = 5;
        driver.sync.set_max_fork_depth(40);
        recorded.lock().unwrap().syncing.insert(attacker[49].hash());
        let claim = session(PeerId::random(), attacker.last().unwrap(), Some(U256::MAX >> 8));
        driver.on_peer_event(claim).await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [attacker[49].hash()], "the attacker's deep chunk was named");
        assert_eq!(slot(&driver).map(|(base, _)| base.0), Some(2));

        // The node after that chunk was written: head 52 on the attacker's chain.
        let state: Vec<_> = canonical.iter().chain(&attacker[..50]).cloned().collect();
        let (mut driver, recorded, client) = chunked_driver(&state, &[&canonical, &honest], 3, 10);
        *driver.sync.verify_depth_mut() = 5;
        driver.sync.set_max_fork_depth(40);
        let probe = Arc::new(SearchProbe::over(&client));
        driver.probe = probe.clone();
        let peer = PeerId::random();
        recorded.lock().unwrap().syncing.insert(honest[59].hash());
        driver.on_peer_event(session(peer, honest.last().unwrap(), Some(honest_td))).await;
        driver.settle().await;
        assert!(heads(&recorded).is_empty(), "the honest chain was adopted");
        assert!(driver.peer_state.is_peer_cooling(&peer));
    }

    #[tokio::test]
    async fn an_honest_head_just_above_the_local_head_is_near_and_refused_below_the_verify_depth()
    {
        // Complements the test above: the honest chain is a few blocks TALLER than the local (cheap)
        // head but within the backfill threshold (3): still near, so no search, and refused by the
        // verify depth. One block past the threshold it is far and adopted through the search.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let cheap = valid_chain(Some(&canonical[2]), 305, 120, 7);
        let honest = valid_chain(Some(&canonical[2]), 320, FAST_BLOCK_TIME, 1);
        let state: Vec<_> = canonical.iter().chain(&cheap).cloned().collect();
        let mut outcomes = Vec::new();
        for number in [308u64, 311, 312] {
            let head = honest.iter().find(|h| h.number == number).unwrap();
            let honest_td =
                total_difficulty(&canonical) + total_difficulty(&honest[..=(number - 3) as usize]);
            let (mut driver, recorded, client) =
                chunked_driver(&state, &[&canonical, &honest], 3, 10);
            *driver.sync.verify_depth_mut() = 8;
            driver.sync.set_max_fork_depth(400);
            let probe = Arc::new(SearchProbe::over(&client));
            driver.probe = probe.clone();
            recorded.lock().unwrap().syncing.insert(head.hash());
            let peer = PeerId::random();
            let local = driver.local_head().unwrap();
            assert_eq!(local.number, 307);
            driver.on_peer_event(session(peer, head, Some(honest_td))).await;
            driver.settle().await;
            let far = is_far(local.number, head.number, 3);
            assert_eq!(far, number == 312, "head {number}");
            outcomes.push(!heads(&recorded).is_empty());
            // The near heads never reach the search.
            assert_eq!(probe.asked.lock().unwrap().is_empty(), !far, "head {number}");
        }
        assert_eq!(outcomes, [false, false, true]);
    }

    #[test]
    fn a_sealed_header_takes_808_bytes() {
        // The memory figures in the docs and in `link::MAX_FORK_DEPTH` (600,000 headers, about
        // 485 MB) rest on this. If it changes, change them.
        assert_eq!(std::mem::size_of::<SealedHeader>(), 808);
    }

    #[tokio::test]
    async fn the_next_chunk_comes_from_another_peer_while_one_is_eligible() {
        // Two peers claim the same far chain. One gives chunk one; once it is written the claim
        // is resolved again, but by the other peer: a claimant that outbids the honest peers must
        // not be the only one a node far behind ever hears from (`SyncState::avoid`).
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 40, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let (mut driver, recorded, _client) =
            chunked_driver(&canonical, &[&canonical, &far], 3, 10);
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        let (first, second) = (PeerId::random(), PeerId::random());
        driver.on_peer_event(session(first, tip, Some(td + U256::from(1)))).await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [far[9].hash()]);
        assert_eq!(*driver.sync.avoid(), Some(first), "the peer of the chunk is remembered");
        // The chunk is written; a second peer, which claims less, is there for the next one.
        insert_canonical(&driver.provider, &far[..10]);
        driver.td.index_canonical(u64::MAX).unwrap();
        driver.peer_state.peers_mut().insert(second, PeerHead { td, hash: tip.hash() });
        recorded.lock().unwrap().syncing.insert(far[19].hash());

        driver.on_tick().await;
        driver.settle().await;

        assert_eq!(heads(&recorded).last(), Some(&far[19].hash()));
        let target = driver.sync.sync_target().clone().expect("the second chunk was named");
        assert_eq!(target.peer, second, "the same peer gave two chunks in a row");
        assert_eq!(
            *driver.sync.avoid(),
            None,
            "the rotation was spent on the resolution it served"
        );
    }

    #[tokio::test]
    async fn a_lone_claimant_keeps_giving_the_chunks_there_is_nobody_to_rotate_to() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 40, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let (mut driver, recorded, _client) =
            chunked_driver(&canonical, &[&canonical, &far], 3, 10);
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        let peer = PeerId::random();
        driver.on_peer_event(session(peer, tip, Some(td))).await;
        driver.settle().await;
        assert_eq!(*driver.sync.avoid(), Some(peer));
        insert_canonical(&driver.provider, &far[..10]);
        driver.td.index_canonical(u64::MAX).unwrap();

        driver.on_tick().await;
        driver.settle().await;

        assert_eq!(heads(&recorded), [far[9].hash(), far[19].hash()]);
        assert!(!driver.peer_state.is_peer_cooling(&peer));
    }

    // ---- a long sync, then a cheap chunk ------------------------------------------------------

    /// A node that has synced honest chunks of ten blocks attached at 2, 12 and 22 of a canonical
    /// chain of 33 blocks, and then took the first chunk of a liar's cheap chain, attached at 32,
    /// which forks the honest chain there. Returns whether the honest chain was named and whether
    /// its peer is cooling.
    async fn after_a_long_sync_and_a_cheap_chunk() -> (bool, bool) {
        let canonical = valid_chain(None, 33, STEADY_BLOCK_TIME, 0);
        let cheap = valid_chain(Some(&canonical[32]), 40, 120, 7);
        let honest = valid_chain(Some(&canonical[32]), 40, FAST_BLOCK_TIME, 1);
        let honest_td = total_difficulty(&canonical) + total_difficulty(&honest);
        assert!(honest_td > total_difficulty(&canonical) + total_difficulty(&cheap));
        let (mut driver, recorded, _client) =
            chunked_driver(&canonical, &[&canonical, &cheap], 3, 10);
        let liar = PeerId::random();
        driver.on_peer_event(session(liar, cheap.last().unwrap(), Some(U256::MAX >> 8))).await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [cheap[9].hash()], "the cheap chunk was not named");
        insert_canonical(&driver.provider, &cheap[..10]);
        driver.td.index_canonical(u64::MAX).unwrap();
        let client = RecordingClient::default();
        for header in canonical.iter().chain(&honest) {
            client.client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded) = restarted(&driver, &client);
        *driver.sync.verify_depth_mut() = 5;
        recorded.lock().unwrap().syncing.insert(honest[19].hash());
        let honest_peer = PeerId::random();
        driver.on_peer_event(session(honest_peer, honest.last().unwrap(), Some(honest_td))).await;
        driver.settle().await;
        let named = heads(&recorded).first().copied();
        (named == Some(honest[19].hash()), driver.peer_state.is_peer_cooling(&honest_peer))
    }

    #[tokio::test]
    async fn the_honest_chain_is_adopted_after_any_number_of_honest_chunks_and_one_cheap_one() {
        // A node deep into an initial sync has runs behind it that attached far below, and
        // remembers none of them: the claimant says where its chain leaves the local one, and the
        // cheap chunk's fork point (deeper than the verify depth of five) is found.
        let (adopted, cooling) = after_a_long_sync_and_a_cheap_chunk().await;
        assert!(adopted && !cooling, "adopted {adopted}, cooling {cooling}");
    }

    #[tokio::test]
    async fn a_cheap_chunk_whose_claim_was_true_does_not_put_the_honest_chain_out_of_reach() {
        // No lie about the total difficulty at all: the cheap chain's head is claimed with its exact
        // work, so its only chunk ends at the claimed head and the claim holds. It is picked once at
        // random while the honest peer is connected. A claim that held says the peer told the truth
        // about the work, not that its chain is the heaviest: the honest chain must still be
        // reachable.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let cheap = valid_chain(Some(&canonical[2]), 10, 120, 7);
        let honest = valid_chain(Some(&canonical[2]), 40, FAST_BLOCK_TIME, 1);
        let cheap_td = total_difficulty(&canonical) + total_difficulty(&cheap);
        let honest_td = total_difficulty(&canonical) + total_difficulty(&honest);
        let honest10 = total_difficulty(&canonical) + total_difficulty(&honest[..10]);
        assert!(honest10 > cheap_td, "the honest chain is heavier at the same height");
        let (mut driver, recorded, _client) =
            chunked_driver(&canonical, &[&canonical, &cheap], 3, 10);
        let (liar, honest_peer) = (PeerId::random(), PeerId::random());
        driver
            .peer_state.peers_mut()
            .insert(honest_peer, PeerHead { td: honest_td, hash: honest.last().unwrap().hash() });
        *driver.sync.random_next_mut() = true;
        *driver.sync.pick_mut() = Box::new(|len| len - 1);
        driver.on_peer_event(session(liar, cheap.last().unwrap(), Some(cheap_td))).await;
        driver.settle().await;
        let named = heads(&recorded);
        assert_eq!(named.first(), Some(&cheap[9].hash()), "the cheap chunk was not named");
        insert_canonical(&driver.provider, &cheap);
        driver.td.index_canonical(u64::MAX).unwrap();
        let client = RecordingClient::default();
        for header in canonical.iter().chain(&honest) {
            client.client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded) = restarted(&driver, &client);
        *driver.sync.verify_depth_mut() = 5;
        recorded.lock().unwrap().syncing.insert(honest[19].hash());
        driver.on_peer_event(session(honest_peer, honest.last().unwrap(), Some(honest_td))).await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [honest[19].hash()], "the honest chain is out of reach");
        assert!(!driver.peer_state.is_peer_cooling(&honest_peer));
    }

    #[tokio::test]
    async fn cheap_chunks_in_a_row_are_recoverable_down_to_the_maximum_fork_depth() {
        // The honest chain forks at block 2. After n cheap chunks of ten the fork is 10 n blocks
        // below the local head: followed down to the maximum fork depth however many chunks there
        // are (the node remembers nothing about them), refused below it. The verify depth is five.
        let chain = cheap_chain();
        // (cheap chunks, maximum fork depth, whether the honest chain is followed)
        let cases = [
            (1usize, 45u64, true),
            (2, 45, true),
            (3, 45, true),
            (4, 45, true),
            (5, 45, false),
            (6, 45, false),
            (4, 40, true),
            (4, 39, false),
        ];
        for (cheap_chunks, maximum, recoverable) in cases {
            let (mut driver, recorded, _client) = after_the_cheap_chunk(&chain).await;
            if cheap_chunks > 1 {
                insert_canonical(&driver.provider, &chain.cheap[10..10 * cheap_chunks]);
                driver.td.index_canonical(u64::MAX).unwrap();
            }
            driver.sync.set_max_fork_depth(maximum);
            let local = driver.local_head().unwrap().number;
            assert_eq!(local, 2 + 10 * cheap_chunks as u64);
            let target = &chain.honest[(local + 10 - 3) as usize];
            assert_eq!(target.number, local + 10);
            recorded.lock().unwrap().syncing.insert(target.hash());
            let honest_peer = PeerId::random();
            let claim = session(honest_peer, chain.honest.last().unwrap(), Some(chain.honest_td));

            driver.on_peer_event(claim).await;
            driver.settle().await;

            let what = format!("{cheap_chunks} cheap chunks, maximum {maximum}");
            if recoverable {
                assert_eq!(heads(&recorded), [target.hash()], "{what}");
                let (base, headers) = slot(&driver).expect("the chunk was handed over");
                assert_eq!(base.0, 2, "{what}");
                let from_the_fork = (target.number - 2) as usize;
                assert_eq!(
                    headers[headers.len() - from_the_fork..],
                    hashes(&chain.honest[..from_the_fork]),
                    "{what}"
                );
            } else {
                assert!(heads(&recorded).is_empty(), "{what}: {:?}", heads(&recorded));
                assert_eq!(slot(&driver), None, "{what}");
            }
            assert_eq!(driver.peer_state.is_peer_cooling(&honest_peer), !recoverable, "{what}");
        }
    }

    #[tokio::test]
    async fn two_cheap_chunks_forking_one_block_below_the_head_are_recoverable() {
        // Two cheap chunks, the first of which forks ONE block below the local head (inside the
        // verify depth): the liar's chunk replaces the honest block 4 and forks at 3. The honest
        // chain's fork point is then 11, and after the second chunk 21, blocks below the head,
        // deeper than the verify depth (5): found by the search.
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let honest = valid_chain(Some(&canonical[3]), 60, FAST_BLOCK_TIME, 1);
        let cheap = valid_chain(Some(&canonical[3]), 60, 120, 7);
        let local: Vec<SealedHeader> = canonical.iter().chain(&honest[..1]).cloned().collect();

        // Run 1 is accepted: the cheap chunk forks at 3 (one below the head 4), its target is
        // 4 + 10 = 14, and it outweighs the one honest block it replaces.
        let (mut driver, recorded, _client) = chunked_driver(&local, &[&canonical, &cheap], 3, 10);
        *driver.sync.verify_depth_mut() = 5;
        recorded.lock().unwrap().syncing.insert(cheap[10].hash());
        driver
            .on_peer_event(session(PeerId::random(), cheap.last().unwrap(), Some(U256::MAX >> 8)))
            .await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [cheap[10].hash()], "run 1 (fork 1 below the head)");
        let (base, _) = slot(&driver).expect("chunk 1");
        assert_eq!(base.0, 3, "run 1 attaches at 3");

        for (cheap_chunks, top) in [(1usize, 14u64), (2, 24)] {
            // The node after `cheap_chunks` cheap runs: canonical 0 to 3, then cheap 4 to `top`.
            let state: Vec<SealedHeader> = canonical
                .iter()
                .chain(cheap.iter().take_while(|h| h.number <= top))
                .cloned()
                .collect();
            let (old, _, _) = chunked_driver(&state, &[], 3, 10);
            let client = RecordingClient::default();
            for header in canonical.iter().chain(&honest) {
                client.client.insert(header.clone(), BlockBody::default());
            }
            let (mut driver, recorded) = restarted(&old, &client);
            *driver.sync.verify_depth_mut() = 5;
            let target = honest.iter().find(|h| h.number == top + 10).unwrap();
            // The honest chain is heavier at the target's height than the cheap chain is now.
            let honest_at = total_difficulty(&canonical)
                + total_difficulty(&honest[..(target.number - 3) as usize]);
            assert!(honest_at > total_difficulty(&state));
            recorded.lock().unwrap().syncing.insert(target.hash());
            let honest_td = total_difficulty(&canonical) + total_difficulty(&honest);
            let peer = PeerId::random();
            driver.on_peer_event(session(peer, honest.last().unwrap(), Some(honest_td))).await;
            driver.settle().await;
            assert_eq!(
                heads(&recorded),
                [target.hash()],
                "{cheap_chunks} cheap chunk(s): the honest chain is out of reach (cooling: {})",
                driver.peer_state.is_peer_cooling(&peer)
            );
            let (base, _) = slot(&driver).expect("the honest chunk");
            assert_eq!(base.0, 3);
            assert!(!driver.peer_state.is_peer_cooling(&peer));
        }
    }

    /// The node of three cheap chunks of a chain forking at block 2 (the local head is 32), a
    /// required honest block 40, and a client that serves `served` after the canonical chain.
    fn after_three_cheap_chunks(
        chain: &CheapChain,
        served: &[SealedHeader],
        required: (u64, B256),
    ) -> (Driver<TestFactory, RecordingClient>, Arc<Mutex<Recorded>>, RecordingClient) {
        let CheapChain { canonical, cheap, .. } = chain;
        // Three cheap extension chunks of ten, attached at 2, 12 and 22: local head 32.
        let state: Vec<SealedHeader> =
            canonical.iter().chain(cheap.iter().take_while(|h| h.number <= 32)).cloned().collect();
        let (old, _, _) = chunked_driver(&state, &[], 3, 10);
        let client = RecordingClient::default();
        for header in canonical.iter().chain(served) {
            client.client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded) = restarted(&old, &client);
        *driver.sync.verify_depth_mut() = 5;
        driver.link.replace_required(requiring(&[required]));
        (driver, recorded, client)
    }

    #[tokio::test]
    async fn the_honest_chain_that_holds_a_required_block_is_adopted_over_three_cheap_chunks() {
        // The honest chain holds the required block 40 and forks at 2, 30 blocks below the head
        // of three cheap chunks: the required block is the trust anchor, and the search makes the
        // fork point reachable. The cheap chain, which holds another block at 40, is excluded.
        let chain = cheap_chain();
        let required = block_of(&chain.honest, 40);
        let (mut driver, recorded, client) =
            after_three_cheap_chunks(&chain, &chain.honest, required);
        let peer = PeerId::random();
        let probe = Arc::new(CheckProbe {
            inner: Some(Arc::new(chain::ClientProbe(client.clone()))),
            ..Default::default()
        });
        probe.answer(peer, 40, Ok(chain.honest[37].clone_header()));
        driver.probe = probe.clone();
        let target = chain.honest.iter().find(|h| h.number == 42).unwrap();
        recorded.lock().unwrap().syncing.insert(target.hash());

        driver
            .on_peer_event(session(peer, chain.honest.last().unwrap(), Some(chain.honest_td)))
            .await;
        driver.settle().await;

        assert!(driver.needed_checks(&peer).is_none(), "the honest peer showed the block");
        assert_eq!(
            heads(&recorded),
            [target.hash()],
            "the honest chain is out of reach (cooling {})",
            driver.peer_state.is_peer_cooling(&peer)
        );
        assert_eq!(slot(&driver).map(|(base, _)| base.0), Some(2));

        // The required block tells the two chains apart: the cheap chain (the local one, which its
        // claimant extends) holds another block at 40 and is excluded by the walk before any seal,
        // while the same claim is followed when the block required at 40 is the cheap chain's own.
        let cheap_td = U256::MAX >> 8;
        for (blocks, excluded) in [(required, true), (block_of(&chain.cheap, 40), false)] {
            let (mut driver, _recorded, client) =
                after_three_cheap_chunks(&chain, &chain.cheap, blocks);
            let seals = Arc::new(RecordingSeals::default());
            driver.seals = seals.clone();
            driver.probe = Arc::new(SearchProbe::over(&client));
            let local = driver.local_head().unwrap();
            let head = chain.cheap.last().unwrap();

            let far = chain::resolve_far(
                &driver.resolver(),
                PeerId::random(),
                &local,
                head,
                Some(cheap_td),
                5,
            )
            .await;

            if excluded {
                assert_matches!(far, Far::Excluded { number: 40, .. });
                assert!(seals.checked().is_empty(), "a seal was checked");
            } else {
                assert_matches!(far, Far::Ready { .. });
            }
        }
    }

    #[tokio::test]
    async fn a_required_block_is_still_enforced_on_a_chain_that_attaches_through_a_deep_ancestor() {
        // Another valid chain forks at 2 as well. `resolve_far` is called directly, so no probe of
        // the required blocks runs (a liar would show the honest block 40 to it anyway): the walk
        // refuses the chain before any seal. The control is the honest chain through the same path.
        let chain = cheap_chain();
        let required = block_of(&chain.honest, 40);
        let other = valid_chain(Some(&chain.canonical[2]), 60, FAST_BLOCK_TIME, 5);
        assert_ne!(block_of(&other, 40), required);
        let other_td = total_difficulty(&chain.canonical) + total_difficulty(&other);
        let honest_td = total_difficulty(&chain.canonical) + total_difficulty(&chain.honest);
        let cases = [(&other, other_td, true), (&chain.honest, honest_td, false)];
        for (served, td, excluded) in cases {
            let (mut driver, _recorded, client) =
                after_three_cheap_chunks(&chain, served, required);
            let seals = Arc::new(RecordingSeals::default());
            driver.seals = seals.clone();
            let probe = Arc::new(SearchProbe::over(&client));
            driver.probe = probe.clone();
            let peer = PeerId::random();
            let local = driver.local_head().unwrap();
            let head = served.last().unwrap();

            let far = chain::resolve_far(&driver.resolver(), peer, &local, head, Some(td), 5).await;

            // The search ran deep (more than the two probes of a fork within the verify depth,
            // plus the one of the target) and ended at the fork point.
            assert!(probe.asked.lock().unwrap().len() > 3, "{:?}", probe.asked.lock().unwrap());
            if excluded {
                assert_matches!(far, Far::Excluded { number: 40, .. });
                assert!(seals.checked().is_empty(), "a seal was checked");
            } else {
                assert_matches!(far, Far::Ready { .. });
                assert!(!seals.checked().is_empty());
            }
            assert_eq!(slot(&driver), None, "resolving never hands anything over");
        }
    }

    #[tokio::test]
    async fn a_claimant_that_lies_about_the_common_ancestor_gets_nothing_handed_over() {
        // The node is three cheap chunks in (head 32) and the claimant's chain really forks at 2,
        // but it answers the search as if it shared the local chain up to a higher block (a number
        // that is not its ancestor, or answers that are not monotone). The walk, the only thing that
        // proves anything, finds that its chain does not pass through that block and refuses at that
        // floor as misleading (the claimant is reported), with nothing sealed or handed over.
        let chain = cheap_chain();
        let local: Vec<SealedHeader> = chain
            .canonical
            .iter()
            .chain(chain.cheap.iter().take_while(|h| h.number <= 32))
            .cloned()
            .collect();
        type Claims = Box<dyn Fn(u64) -> bool + Send + Sync>;
        let cases: [(&str, Claims, u64); 2] = [
            ("a deep ancestor it does not build on", Box::new(|number| number <= 20), 21),
            (
                "answers that are not monotone",
                Box::new(|number| number % 2 == 1 && number < 27),
                14,
            ),
        ];
        for (name, claims, lowest_walked) in cases {
            let required = block_of(&chain.honest, 40);
            let (mut driver, recorded, client) =
                after_three_cheap_chunks(&chain, &chain.honest, required);
            let seals = Arc::new(RecordingSeals::default());
            driver.seals = seals.clone();
            // The probe has a client of its own, so that the walk's requests are told apart.
            let probe_client = RecordingClient::default();
            for header in chain.canonical.iter().chain(&chain.honest) {
                probe_client.client.insert(header.clone(), BlockBody::default());
            }
            let probe = Arc::new(SearchProbe::over(&probe_client).sharing(local.clone(), claims));
            driver.probe = probe.clone();
            let peer = PeerId::random();
            let head = chain.honest.last().unwrap();
            let before = rows_of_the_database(&driver);
            let local_head = driver.local_head().unwrap();
            assert_eq!(local_head.number, 32);

            let far = chain::resolve_far(
                &driver.resolver(),
                peer,
                &local_head,
                head,
                Some(chain.honest_td),
                5,
            )
            .await;

            // The claimant showed a block as its own and served a chain that does not hold it:
            // misleading, and reported (as the other lies a probe answer can tell). The block is
            // below the verify depth, so it was a deep walk, failed on the claimant's own chain.
            let below = "the fork attaches below the common ancestor the peer showed";
            assert_matches!(
                far,
                Far::DeepWalkFailed { why, misled: true } if why == below,
                "{name}: {far:?}"
            );
            assert_eq!(*probe.reported.lock().unwrap(), [peer], "{name}");
            assert!(seals.checked().is_empty(), "{name}: a seal was checked");
            assert!(probe.asked.lock().unwrap().len() <= 1 + 22, "{name}");
            // What the walk held and fetched is bounded by the floor the lie gave it.
            let lowest = client.lowest_requested().expect("the walk asked for headers");
            assert!(lowest >= lowest_walked, "{name}: the walk went down to {lowest}");
            assert_eq!(rows_of_the_database(&driver), before, "{name}");
            assert_eq!(slot(&driver), None, "{name}");

            // Through the driver: the claim and the claimant cool down, nothing is named; the
            // claimant is dropped as a source and loses the deep walk (it rests for an hour, as
            // `a_deep_walk_failing_on_the_claimants_chain_costs_an_hour_and_the_deep_walk` shows).
            driver.on_peer_event(session(peer, head, Some(chain.honest_td))).await;
            driver.settle().await;
            assert!(heads(&recorded).is_empty(), "{name}");
            assert_eq!(slot(&driver), None, "{name}");
            assert!(driver.peer_state.is_peer_cooling(&peer), "{name}");
            assert!(!driver.peer_state.peers().contains_key(&peer), "{name}: still a source");
            assert!(driver.peer_state.deep_walk_denied(&peer), "{name}");
        }
    }

    #[tokio::test]
    async fn an_extension_costs_one_probe_more_than_the_target() {
        // The common case: the claimant's chain extends the local one. The target is probed as
        // before (head 20, local 2, chunk 10: the header at 12), and the search asks once, for
        // the local head, and finds the local block there.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        let (mut driver, recorded, client) =
            chunked_driver(&canonical, &[&canonical, &far], 3, 10);
        let probe = Arc::new(SearchProbe::over(&client));
        driver.probe = probe.clone();
        recorded.lock().unwrap().syncing.insert(far[9].hash());

        driver.on_peer_event(session(PeerId::random(), tip, Some(td))).await;
        driver.settle().await;

        assert_eq!(heads(&recorded), [far[9].hash()]);
        assert_eq!(*probe.asked.lock().unwrap(), [12, 2]);

        // A head within a chunk is the target itself: the search is the only probe.
        let (mut driver, recorded, client) = far_driver(&canonical, &[&canonical, &far], 3);
        let probe = Arc::new(SearchProbe::over(&client));
        driver.probe = probe.clone();
        recorded.lock().unwrap().syncing.insert(tip.hash());
        driver.on_peer_event(session(PeerId::random(), tip, Some(td))).await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [tip.hash()]);
        assert_eq!(*probe.asked.lock().unwrap(), [2]);
    }

    #[tokio::test]
    async fn a_fork_within_the_verify_depth_costs_two_probes_and_no_search() {
        // The local head is 9, the fork leaves at 5 (verify depth 90,000: the base is the
        // genesis block). The search asks for the local head (not the local block) and for the
        // base (it is), and stops: the walk reaches the fork unaided.
        let canonical = valid_chain(None, 10, FAST_BLOCK_TIME, 0);
        let fork = valid_chain(Some(&canonical[5]), 20, FAST_BLOCK_TIME, 1);
        let tip = fork.last().unwrap();
        let (mut driver, recorded, client) = far_driver(&canonical, &[&canonical[..=5], &fork], 3);
        let probe = Arc::new(SearchProbe::over(&client));
        driver.probe = probe.clone();
        recorded.lock().unwrap().syncing.insert(tip.hash());
        let fork_td = total_difficulty(&canonical[..=5]) + total_difficulty(&fork);
        assert!(fork_td > total_difficulty(&canonical));

        driver.on_peer_event(session(PeerId::random(), tip, Some(fork_td))).await;
        driver.settle().await;

        assert_eq!(heads(&recorded), [tip.hash()]);
        assert_eq!(*probe.asked.lock().unwrap(), [9, 0]);
        assert_eq!(slot(&driver).map(|(base, _)| base.0), Some(5));
    }

    // ---- the common-ancestor search itself -----------------------------------------------------

    /// How a [`SearchProbe`] decides which numbers its claimant "shares" with the local chain.
    type Shares = Box<dyn Fn(u64) -> bool + Send + Sync>;

    /// A probe over a header client that records the numbers `header_at` was asked for and the
    /// peers reported, and that a test can make lie, fail or stall.
    #[derive(Default)]
    struct SearchProbe {
        /// What answers when nothing here says otherwise: the claimant, served by number.
        inner: Option<Arc<dyn chain::ChainProbe>>,
        asked: Mutex<Vec<u64>>,
        reported: Mutex<Vec<PeerId>>,
        disconnected: Mutex<Vec<PeerId>>,
        /// Numbers that fail.
        faults: Mutex<std::collections::HashMap<u64, chain::ProbeFault>>,
        /// Numbers answered with this header instead.
        answers: Mutex<std::collections::HashMap<u64, Header>>,
        /// Blocks of the local chain, and which numbers the claimant claims to share with it:
        /// the local block is answered there.
        shares: Option<(Vec<SealedHeader>, Shares)>,
        /// How long each answer takes.
        delay: Duration,
        /// Called with the number of probes asked so far, as each is asked.
        on_ask: Option<Box<dyn Fn(usize) + Send + Sync>>,
    }

    impl std::fmt::Debug for SearchProbe {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("SearchProbe")
        }
    }

    impl SearchProbe {
        fn over(client: &RecordingClient) -> Self {
            Self { inner: Some(Arc::new(chain::ClientProbe(client.clone()))), ..Default::default() }
        }

        fn sharing(
            mut self,
            local: Vec<SealedHeader>,
            shares: impl Fn(u64) -> bool + Send + Sync + 'static,
        ) -> Self {
            self.shares = Some((local, Box::new(shares)));
            self
        }
    }

    impl chain::ChainProbe for SearchProbe {
        fn header_at(
            &self,
            peer: PeerId,
            head: &SealedHeader,
            number: u64,
        ) -> futures::future::BoxFuture<'static, Result<Header, chain::ProbeFault>> {
            let asked = {
                let mut asked = self.asked.lock().unwrap();
                asked.push(number);
                asked.len()
            };
            if let Some(on_ask) = &self.on_ask {
                on_ask(asked);
            }
            let fault = self.faults.lock().unwrap().get(&number).cloned();
            let answer = self.answers.lock().unwrap().get(&number).cloned();
            let shared = self
                .shares
                .as_ref()
                .filter(|(_, shares)| shares(number))
                .and_then(|(local, _)| local.iter().find(|header| header.number == number))
                .map(SealedHeader::clone_header);
            let (inner, head, delay) = (self.inner.clone(), head.clone(), self.delay);
            Box::pin(async move {
                if !delay.is_zero() {
                    tokio::time::sleep(delay).await;
                }
                if let Some(fault) = fault {
                    return Err(fault);
                }
                if let Some(header) = answer.or(shared) {
                    return Ok(header);
                }
                inner.expect("an inner probe").header_at(peer, &head, number).await
            })
        }

        fn header_numbered(
            &self,
            peer: PeerId,
            number: u64,
        ) -> futures::future::BoxFuture<'static, Result<Header, chain::ProbeFault>> {
            self.inner.as_ref().expect("an inner probe").header_numbered(peer, number)
        }

        fn report_bad(&self, peer: PeerId) {
            self.reported.lock().unwrap().push(peer);
        }

        fn disconnect(&self, peer: PeerId) {
            self.disconnected.lock().unwrap().push(peer);
        }
    }

    /// A node over `local`, a claimant whose chain is `peer` (from the genesis block) and a probe
    /// over it.
    fn search_rig(
        local: &[SealedHeader],
        peer: &[SealedHeader],
    ) -> (Driver<TestFactory, RecordingClient>, Arc<SearchProbe>) {
        let (mut driver, _recorded, client) = far_driver(local, &[peer], 3);
        let probe = Arc::new(SearchProbe::over(&client));
        driver.probe = probe.clone();
        (driver, probe)
    }

    /// The search for the chain `peer`, with the claimed head and the chunk's target numbered
    /// `head` and `target`.
    async fn find(
        driver: &Driver<TestFactory, RecordingClient>,
        peer: &[SealedHeader],
        (head, target): (u64, u64),
        (verify_depth, maximum): (u64, u64),
    ) -> Result<Option<SealedHeader>, Far> {
        let local = driver.local_head().unwrap();
        chain::find_ancestor(
            &driver.resolver(),
            PeerId::random(),
            &local,
            &peer[head as usize],
            &peer[target as usize],
            verify_depth,
            maximum,
        )
        .await
    }

    /// The chain of a claimant that shares blocks 0 to `k` of `local` and goes on for 60 blocks of
    /// its own.
    fn forking_at(local: &[SealedHeader], k: usize) -> Vec<SealedHeader> {
        let fork = valid_chain(Some(&local[k]), 60, FAST_BLOCK_TIME, 1);
        local[..=k].iter().chain(&fork).cloned().collect()
    }

    #[tokio::test]
    async fn the_search_asks_for_the_head_the_verify_depth_the_deepest_and_bisects_between() {
        // The local head is 99, the verify depth 10 and the maximum 40: the numbers asked are
        // 99 (the head), 89 (the base) and 59 (the lowest), then a bisection of (59, 89).
        let local = valid_chain(None, 100, FAST_BLOCK_TIME, 0);
        // (the last block the claimant shares, the numbers asked, the ancestor found)
        let cases: [(usize, &[u64], Option<u64>); 7] = [
            // An extension.
            (99, &[99], None),
            // Within the verify depth, and exactly at the base.
            (95, &[99, 89], None),
            (89, &[99, 89], None),
            // Just below the base: the highest number of the bisection.
            (88, &[99, 89, 59, 74, 81, 85, 87, 88], Some(88)),
            (70, &[99, 89, 59, 74, 66, 70, 72, 71], Some(70)),
            // Exactly at the lowest number allowed.
            (59, &[99, 89, 59, 74, 66, 62, 60], Some(59)),
            // One below it: refused with the three probes.
            (58, &[99, 89, 59], None),
        ];
        for (k, asked, found) in cases {
            let peer = forking_at(&local, k);
            let (driver, probe) = search_rig(&local, &peer);
            let head = peer.len() as u64 - 1;

            let result = find(&driver, &peer, (head, head), (10, 40)).await;

            assert_eq!(*probe.asked.lock().unwrap(), asked, "fork at {k}");
            match (result, found) {
                (Ok(None), None) if k > 58 => {}
                (Ok(Some(ancestor)), Some(number)) => {
                    // The local block, read from the local chain.
                    assert_eq!((ancestor.number, ancestor.hash()), (number, local[k].hash()));
                }
                (Err(Far::ForkTooDeep), None) if k == 58 => {}
                (result, _) => panic!("fork at {k}: {result:?}"),
            }
            assert!(probe.reported.lock().unwrap().is_empty());
        }
    }

    #[tokio::test]
    async fn the_genesis_block_is_never_asked_for_as_the_lowest_number() {
        // The local head is 30 and the maximum 40: the lowest number is the genesis block, which
        // is common by definition (the handshake checks it) and is not probed. The bisection runs
        // between 0 and the base, 20.
        let local = valid_chain(None, 31, FAST_BLOCK_TIME, 0);
        let cases: [(usize, &[u64], u64); 2] = [
            (5, &[30, 20, 10, 5, 7, 6], 5),
            // Nothing but the genesis block shared: found, without ever having asked for it.
            (0, &[30, 20, 10, 5, 2, 1], 0),
        ];
        for (k, asked, found) in cases {
            let peer = forking_at(&local, k);
            let (driver, probe) = search_rig(&local, &peer);
            let head = peer.len() as u64 - 1;

            let result = find(&driver, &peer, (head, head), (10, 40)).await;

            assert_eq!(*probe.asked.lock().unwrap(), asked, "fork at {k}");
            let ancestor = result.unwrap().expect("an ancestor");
            assert_eq!((ancestor.number, ancestor.hash()), (found, local[k].hash()));
        }

        // A node that has only the genesis block: one probe, which finds it.
        let local = valid_chain(None, 1, FAST_BLOCK_TIME, 0);
        let peer = forking_at(&local, 0);
        let (driver, probe) = search_rig(&local, &peer);
        assert!(find(&driver, &peer, (60, 60), (10, 40)).await.unwrap().is_none());
        assert_eq!(*probe.asked.lock().unwrap(), [0]);

        // A claimant that shows another genesis block is refused.
        let (driver, probe) = search_rig(&local, &peer);
        let mut other = local[0].clone_header();
        other.extra_data = alloy_primitives::Bytes::from_static(b"another genesis");
        probe.answers.lock().unwrap().insert(0, other);
        let result = find(&driver, &peer, (60, 60), (10, 40)).await;
        assert_matches!(result, Err(Far::Refused("the peer shows another genesis block")));
    }

    #[tokio::test]
    async fn a_target_at_or_below_the_local_head_limits_the_search_to_the_block_below_it() {
        // The claimed chain's target (80) is not above the local head (99): the highest number
        // that can be compared is the one below the target, 79, and the base (89) is above it,
        // so it is not asked for.
        let local = valid_chain(None, 100, FAST_BLOCK_TIME, 0);
        let peer = forking_at(&local, 70);
        let (driver, probe) = search_rig(&local, &peer);
        let head = peer.len() as u64 - 1;
        let found = find(&driver, &peer, (head, 80), (10, 40)).await.unwrap().expect("found");
        assert_eq!(found.number, 70);
        assert_eq!(*probe.asked.lock().unwrap(), [79, 59, 69, 74, 71, 70]);

        // The claimant's chain is the local one up to the block below the target: no search.
        let peer = forking_at(&local, 95);
        let (driver, probe) = search_rig(&local, &peer);
        let head = peer.len() as u64 - 1;
        assert!(find(&driver, &peer, (head, 80), (10, 40)).await.unwrap().is_none());
        assert_eq!(*probe.asked.lock().unwrap(), [79]);

        // A target so low that the block below it is deeper than the maximum: refused with one
        // probe, however the fork lies.
        let peer = forking_at(&local, 40);
        let (driver, probe) = search_rig(&local, &peer);
        let head = peer.len() as u64 - 1;
        let result = find(&driver, &peer, (head, 50), (10, 40)).await;
        assert_matches!(result, Err(Far::ForkTooDeep));
        assert_eq!(*probe.asked.lock().unwrap(), [49]);
    }

    #[tokio::test]
    async fn a_maximum_below_the_verify_depth_is_the_verify_depth() {
        let local = valid_chain(None, 100, FAST_BLOCK_TIME, 0);
        let peer = forking_at(&local, 70);
        let (mut driver, probe) = search_rig(&local, &peer);
        driver.sync.set_max_fork_depth(3);
        assert_eq!(*driver.sync.max_fork_depth(), *driver.sync.verify_depth());
        // The search itself holds the floor too: the verify depth 10 is the deepest asked for, so
        // a fork at 70 is deeper than it, and with `lo == base` nothing more is probed.
        let head = peer.len() as u64 - 1;
        let result = find(&driver, &peer, (head, head), (10, 3)).await;
        assert_matches!(result, Err(Far::ForkTooDeep));
        assert_eq!(*probe.asked.lock().unwrap(), [99, 89]);
        const { assert!(MAX_FORK_DEPTH >= FORK_VERIFY_DEPTH) };
        assert_eq!(DriverConfig::default().max_fork_depth, MAX_FORK_DEPTH);
        // The probes of a search with the production bounds: three, and 19 to bisect.
        const { assert!(MAX_FORK_DEPTH - FORK_VERIFY_DEPTH <= 1 << 19) };
    }

    #[tokio::test]
    async fn a_probe_that_fails_ends_the_search_with_a_reason_of_its_own() {
        let local = valid_chain(None, 100, FAST_BLOCK_TIME, 0);
        let peer = forking_at(&local, 70);
        let head = peer.len() as u64 - 1;
        // (the number that fails, how, the outcome)
        for number in [99u64, 89, 59, 74] {
            for fault in [
                chain::ProbeFault::Unavailable,
                chain::ProbeFault::NoAnswer,
                chain::ProbeFault::OutOfRange,
                chain::ProbeFault::Malformed("a lie"),
            ] {
                let (driver, probe) = search_rig(&local, &peer);
                probe.faults.lock().unwrap().insert(number, fault.clone());

                let result = find(&driver, &peer, (head, head), (10, 40)).await;

                let reported = !probe.reported.lock().unwrap().is_empty();
                match (&fault, result) {
                    (chain::ProbeFault::Unavailable, Err(Far::Refused(reason))) => {
                        assert!(reason.contains("cannot serve"), "{reason}");
                    }
                    (chain::ProbeFault::NoAnswer, Err(Far::Refused(reason))) => {
                        assert!(reason.contains("did not answer"), "{reason}");
                    }
                    (chain::ProbeFault::OutOfRange, Err(Far::Refused(reason))) => {
                        assert!(reason.contains("out of range"), "{reason}");
                    }
                    (chain::ProbeFault::Malformed(_), Err(Far::Misleading("a lie"))) => {
                        assert!(reported, "a malformed answer is not reported");
                    }
                    (fault, result) => panic!("{fault:?} at {number}: {result:?}"),
                }
                if !matches!(fault, chain::ProbeFault::Malformed(_)) {
                    assert!(!reported, "{fault:?} was reported");
                }
                // The search stops at the failing probe.
                assert_eq!(probe.asked.lock().unwrap().last(), Some(&number));
            }
        }

        // A header with another number than the one asked for is malformed too.
        let (driver, probe) = search_rig(&local, &peer);
        probe.answers.lock().unwrap().insert(99, peer[98].clone_header());
        let result = find(&driver, &peer, (head, head), (10, 40)).await;
        assert_matches!(result, Err(Far::Misleading("the header served has another number")));
        assert_eq!(probe.reported.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_claimant_that_answers_slowly_cannot_hold_the_search_for_ever() {
        tokio::time::pause();
        let local = valid_chain(None, 100, FAST_BLOCK_TIME, 0);
        let peer = forking_at(&local, 70);
        let head = peer.len() as u64 - 1;
        // Each answer comes just inside the probe's own timeout, which alone would let the
        // eight probes of this search take more than three minutes.
        let (mut driver, rig) = search_rig(&local, &peer);
        let probe = Arc::new(SearchProbe {
            inner: rig.inner.clone(),
            delay: Duration::from_secs(25),
            ..Default::default()
        });
        driver.probe = probe.clone();
        let start = Instant::now();

        let result = find(&driver, &peer, (head, head), (10, 40)).await;

        assert_matches!(result, Err(Far::Refused("the ancestor search took too long")));
        let elapsed = start.elapsed();
        let limit = chain::SEARCH_TIMEOUT;
        assert!(elapsed >= limit && elapsed < limit + Duration::from_secs(1), "{elapsed:?}");
        // 25 s each: the fifth probe is the one cut off.
        assert_eq!(probe.asked.lock().unwrap().len(), 5);
    }

    #[tokio::test]
    async fn a_backfill_that_starts_stops_the_search() {
        let local = valid_chain(None, 100, FAST_BLOCK_TIME, 0);
        let peer = forking_at(&local, 70);
        let head = peer.len() as u64 - 1;
        let (driver, probe) = search_rig(&local, &peer);
        driver.link.backfill_end().force_active(true);

        let result = find(&driver, &peer, (head, head), (10, 40)).await;

        assert_matches!(result, Err(Far::Busy));
        assert!(probe.asked.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_backfill_that_starts_between_two_probes_stops_the_search() {
        // The backfill becomes active while the first probe is answered: the search stops before
        // the second one, and nothing else is asked.
        let local = valid_chain(None, 100, FAST_BLOCK_TIME, 0);
        let peer = forking_at(&local, 70);
        let head = peer.len() as u64 - 1;
        let (mut driver, _recorded, client) = far_driver(&local, &[&peer], 3);
        let backfill = driver.link.backfill_end();
        let mut probe = SearchProbe::over(&client);
        probe.on_ask = Some(Box::new(move |asked| {
            if asked == 1 {
                backfill.force_active(true);
            }
        }));
        let probe = Arc::new(probe);
        driver.probe = probe.clone();

        let result = find(&driver, &peer, (head, head), (10, 40)).await;

        assert_matches!(result, Err(Far::Busy));
        assert_eq!(probe.asked.lock().unwrap().len(), 1);
    }

    // ---- the required blocks ---

    fn requiring(pairs: &[(u64, B256)]) -> RequiredBlocks {
        RequiredBlocks::new(pairs.iter().map(|&(number, hash)| BlockNumHash::new(number, hash)))
            .unwrap()
    }

    #[tokio::test]
    async fn a_far_chain_that_holds_an_excluded_block_is_refused_before_any_seal() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let other = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 7);
        let tip = far.last().unwrap();
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        let at = far[5].number;
        // (what is required, the headers the claimant shows for it, whether the chain is
        // followed). The claimant shows the required block when it is asked (a liar does), so the
        // peer rule lets it through and what refuses the chain is the walk.
        let cases = [
            // Nothing required: the same chain is accepted.
            (RequiredBlocks::none(), vec![], true),
            // The chain's own block is the required one.
            (requiring(&[(at, far[5].hash())]), vec![far[5].clone_header()], true),
            // Another block at a number inside the chunk.
            (requiring(&[(at, other[5].hash())]), vec![other[5].clone_header()], false),
            // The tip itself is the excluded one.
            (
                requiring(&[(tip.number, other[17].hash())]),
                vec![other[17].clone_header()],
                false,
            ),
            // A number the chunk does not hold (below it, the local chain's): nothing to refuse.
            (
                requiring(&[(1, canonical[1].hash())]),
                vec![canonical[1].clone_header()],
                true,
            ),
        ];
        for (index, (required, shown, followed)) in cases.into_iter().enumerate() {
            let (mut driver, recorded, client) =
                far_driver(&canonical, &[&canonical, &far], 3);
            recorded.lock().unwrap().syncing.insert(tip.hash());
            let seals = Arc::new(RecordingSeals::default());
            driver.seals = seals.clone();
            let probe = Arc::new(CheckProbe::over(&client));
            let peer = PeerId::random();
            for header in shown {
                probe.answer(peer, header.number, Ok(header));
            }
            driver.probe = probe.clone();
            driver.link.replace_required(required);

            driver.on_peer_event(session(peer, tip, Some(td))).await;
            driver.settle().await;

            // Never the peer rule: the claimant was not reported for what it showed.
            assert!(probe.reported.lock().unwrap().len() <= 1, "case {index}");
            if followed {
                assert_eq!(heads(&recorded), [tip.hash()], "case {index}");
                assert!(slot(&driver).is_some(), "case {index}");
                assert!(!seals.checked().is_empty(), "case {index}");
            } else {
                // Nothing was sealed, offered or named, and nothing is cached as invalid: the
                // claim and the claimant cool down, the claimant is dropped as a source.
                assert!(seals.checked().is_empty(), "case {index}: a seal was checked");
                assert!(heads(&recorded).is_empty(), "case {index}");
                assert_eq!(slot(&driver), None, "case {index}");
                assert_eq!(*driver.sync.sync_target(), None, "case {index}");
                assert!(!driver.peer_state.peers().contains_key(&peer), "case {index}");
                assert!(driver.peer_state.is_peer_cooling(&peer), "case {index}");
                // The walk (not the peer rule) refused it: the claim cooled down with it, and the
                // claimant was reported once, by the driver.
                assert!(driver.sync.unavailable().contains_key(&tip.hash()), "case {index}");
                assert_eq!(*probe.reported.lock().unwrap(), [peer], "case {index}");
                for header in &far {
                    assert!(!driver.live.invalid().contains(&header.hash()), "case {index}");
                }
                assert_eq!(driver.provider.header(tip.hash()).unwrap(), None);
            }
        }
    }

    #[tokio::test]
    async fn the_honest_chain_is_adopted_when_the_cheap_chunk_holds_an_excluded_block() {
        // The cheap-chain scenario: the liar claims the most, and its first chunk (blocks 3 to 12)
        // is valid. The honest chain's block 8 is required, so the chunk is never handed
        // over, and the honest chain is the one adopted.
        let chain = cheap_chain();
        let CheapChain { canonical, cheap, honest, honest_td } = &chain;
        let required = requiring(&[block_of(honest, 8)]);
        assert_ne!(block_of(cheap, 8), block_of(honest, 8));
        let (mut driver, recorded, client) = chunked_driver(canonical, &[canonical, cheap], 3, 10);
        driver.link.replace_required(required.clone());
        let seals = Arc::new(RecordingSeals::default());
        driver.seals = seals.clone();
        // The liar shows the honest block 8 when it is asked, and serves its own chain: the peer
        // rule passes it, and the walk is what refuses its chunk.
        let liar = PeerId::random();
        let probe = Arc::new(CheckProbe {
            inner: Some(Arc::new(chain::ClientProbe(client.clone()))),
            ..Default::default()
        });
        probe.answer(liar, 8, Ok(honest[5].clone_header()));
        driver.probe = probe.clone();

        driver.on_peer_event(session(liar, cheap.last().unwrap(), Some(U256::MAX >> 8))).await;
        driver.settle().await;

        assert!(heads(&recorded).is_empty(), "the cheap chunk was named");
        assert_eq!(slot(&driver), None);
        assert!(seals.checked().is_empty());
        assert!(
            driver.peer_state.is_peer_cooling(&liar)
                && !driver.peer_state.peers().contains_key(&liar)
        );
        assert!(driver.sync.unavailable().contains_key(&cheap.last().unwrap().hash()));

        // The honest peer, served by a client that has the honest chain.
        let client = RecordingClient::default();
        for header in canonical.iter().chain(honest) {
            client.client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded) = restarted(&driver, &client);
        driver.link.replace_required(required);
        recorded.lock().unwrap().syncing.insert(honest[9].hash());
        let honest_peer = PeerId::random();
        driver
            .on_peer_event(session(honest_peer, honest.last().unwrap(), Some(*honest_td)))
            .await;
        driver.settle().await;

        assert_eq!(heads(&recorded), [honest[9].hash()]);
        let base = (2, canonical[2].hash(), total_difficulty(canonical));
        assert_eq!(slot(&driver), Some((base, hashes(&honest[..10]))));
        assert!(!driver.peer_state.is_peer_cooling(&honest_peer));
    }

    #[tokio::test]
    async fn a_local_chain_with_an_excluded_block_still_adopts_a_fork_that_holds_the_required_one() {
        // The local chain has block 8 of its own; the fork's is required. Startup says
        // so (and only that), and the fork, which attaches below block 8 and holds the required
        // block, is followed as any heavier fork is.
        let canonical = valid_chain(None, 10, FAST_BLOCK_TIME, 0);
        let fork = valid_chain(Some(&canonical[5]), 20, FAST_BLOCK_TIME, 1);
        let tip = fork.last().unwrap();
        let (mut driver, recorded, client) =
            far_driver(&canonical, &[&canonical[..=5], &fork], 3);
        recorded.lock().unwrap().syncing.insert(tip.hash());
        let fork_td = total_difficulty(&canonical[..=5]) + total_difficulty(&fork);
        assert!(fork_td > total_difficulty(&canonical));
        let (number, wanted) = block_of(&fork, 8);
        let required = requiring(&[(number, wanted), (3, canonical[3].hash())]);

        // The mismatch is found and nothing else is done about it. A matching block and one
        // above the local head are not reported.
        let with_one_above = requiring(&[(number, wanted), (3, canonical[3].hash()), (60, wanted)]);
        assert_eq!(
            audit_local_chain(&driver.provider, &with_one_above).unwrap(),
            [LocalMismatch { number, required: wanted, found: canonical[8].hash() }]
        );
        assert!(audit_local_chain(&driver.provider, &RequiredBlocks::none()).unwrap().is_empty());
        assert_eq!(driver.local_head().unwrap().hash(), canonical[9].hash());

        driver.link.replace_required(required);
        // The fork's peer shows the required block.
        let peer = PeerId::random();
        let probe = Arc::new(CheckProbe::over(&client));
        probe.answer(peer, 8, Ok(fork[2].clone_header()));
        probe.answer(peer, 3, Ok(canonical[3].clone_header()));
        driver.probe = probe;
        driver.on_peer_event(session(peer, tip, Some(fork_td))).await;
        driver.settle().await;

        assert_eq!(heads(&recorded), [tip.hash()]);
        let base = (5, canonical[5].hash(), total_difficulty(&canonical[..=5]));
        assert_eq!(slot(&driver), Some((base, hashes(&fork))));
        assert!(!driver.peer_state.is_peer_cooling(&peer));
    }

    #[tokio::test]
    async fn an_announced_block_at_a_required_number_with_another_hash_is_not_imported() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let block = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let cases = [
            (requiring(&[(block.number, B256::repeat_byte(0xaa))]), false),
            (requiring(&[(block.number, block.hash())]), true),
            (RequiredBlocks::none(), true),
        ];
        for (index, (required, imported)) in cases.into_iter().enumerate() {
            let client = TestFullBlockClient::default();
            let (mut driver, recorded, mut outcomes) =
                driver(&canonical, &client, B256Set::default());
            driver.link.replace_required(required);
            let peer = PeerId::random();

            deliver(&mut driver, announce(peer, &block, head_td + block.difficulty)).await;

            let recorded = recorded.lock().unwrap();
            if imported {
                assert_eq!(recorded.payloads, [block.hash()], "case {index}");
                assert_eq!(recorded.forkchoices, [forkchoice_state(block.hash())], "case {index}");
            } else {
                assert!(recorded.payloads.is_empty(), "case {index}: the block reached the engine");
                assert!(recorded.forkchoices.is_empty(), "case {index}: the block was named");
                let outcome = outcomes.try_recv().unwrap();
                assert_eq!(outcome.peer, peer);
                let reason = reject_reason(outcome);
                assert!(reason.contains("the block required there"), "case {index}");
                assert!(driver.live.invalid().contains(&block.hash()), "case {index}");
            }
        }
    }

    #[tokio::test]
    async fn an_ancestor_at_a_required_number_with_another_hash_stops_the_connection() {
        // As `deep_fork_is_connected_oldest_first_before_the_fork_choice`, with a required block
        // naming another block at the side chain's 100: the ancestors below it are connected, it
        // is not, and the last connected one, heavier than the head, is offered, never the tip.
        let canonical = valid_chain(None, 70, STEADY_BLOCK_TIME, 0);
        let side = valid_chain(Some(&canonical[64]), 405, FAST_BLOCK_TIME, 1);
        let client = TestFullBlockClient::default();
        for header in &side {
            client.insert(header.clone(), BlockBody::default());
        }
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        driver.link.replace_required(requiring(&[(side[100].number, B256::repeat_byte(0xaa))]));
        let tip = side.last().unwrap();
        let side_td = total_difficulty(&canonical[..=64]) + total_difficulty(&side);

        deliver(&mut driver, announce(PeerId::random(), tip, side_td)).await;

        let recorded = recorded.lock().unwrap();
        assert_eq!(recorded.payloads, hashes(&side[..100]));
        assert_eq!(recorded.forkchoices, [forkchoice_state(side[99].hash())]);
        assert!(driver.live.invalid().contains(&side[100].hash()));
        assert!(!driver.live.invalid().contains(&tip.hash()));
    }

    #[tokio::test]
    async fn a_claimed_head_at_a_required_number_with_another_hash_is_never_named() {
        // A near head whose parent is known needs no walk: it is held to the requirement as soon
        // as it is fetched, and a sync target that is not the required block is given up when it
        // is about to be sent.
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let block = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let required = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 5).remove(0);
        assert_ne!(block.hash(), required.hash());
        let client = TestFullBlockClient::default();
        client.insert(block.clone(), BlockBody::default());
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        driver.link.replace_required(requiring(&[(required.number, required.hash())]));
        // The claimant shows the required block when asked (a liar does): the head it claims is
        // what is refused.
        let peer = PeerId::random();
        let probe = Arc::new(CheckProbe::default());
        probe.answer(peer, required.number, Ok(required.clone_header()));
        driver.probe = probe;

        driver.on_peer_event(session(peer, &block, Some(head_td + block.difficulty))).await;
        driver.settle().await;

        assert!(heads(&recorded).is_empty());
        assert_eq!(*driver.sync.sync_target(), None);
        assert!(
            driver.peer_state.is_peer_cooling(&peer)
                && !driver.peer_state.peers().contains_key(&peer)
        );
        assert!(!driver.live.invalid().contains(&block.hash()));

        // A target that got that far (the requirement is what changed its meaning) is not sent.
        *driver.sync.sync_target_mut() = Some(SyncTarget {
            peer,
            claim: block.hash(),
            claim_td: head_td + block.difficulty,
            head: block.hash(),
            head_number: block.number,
            work: head_td + block.difficulty,
            has_chunk: false,
            progress: SyncProgress::default(),
            progress_at: Instant::now(),
            walk: None,
        });
        driver.on_tick().await;
        assert!(heads(&recorded).is_empty());
        assert_eq!(*driver.sync.sync_target(), None);
    }

    #[tokio::test]
    async fn a_near_walk_that_holds_an_excluded_block_is_refused_before_any_seal() {
        let canonical = valid_chain(None, 10, STEADY_BLOCK_TIME, 0);
        let fork = valid_chain(Some(&canonical[2]), 12, FAST_BLOCK_TIME, 1);
        let wrong = B256::repeat_byte(0xaa);
        for (required, excluded) in [
            (requiring(&[(fork[3].number, wrong)]), true),
            (requiring(&[(fork[3].number, fork[3].hash())]), false),
        ] {
            let (driver, ..) = far_driver(&canonical, &[&canonical[..=2], &fork], 20);
            let seals = Arc::new(RecordingSeals::default());
            let mut driver = driver;
            driver.seals = seals.clone();
            driver.link.replace_required(required);
            let local = driver.local_head().unwrap();

            let near =
                chain::resolve_near(&driver.resolver(), &local, fork.last().unwrap(), None, 10)
                    .await;

            if excluded {
                assert_matches!(near, Far::Excluded { number, .. } if number == fork[3].number);
                assert!(seals.checked().is_empty(), "a seal was checked");
            } else {
                assert_matches!(near, Far::Proven { .. });
            }
        }
    }

    /// A probe that answers the requests for a header at a number (the check of a peer's required
    /// blocks) with what a test scripts, and records what it was asked and told.
    #[derive(Debug, Default)]
    struct CheckProbe {
        /// What answers `header_at`, the probe of a chunk's target, when a test needs one.
        inner: Option<Arc<dyn chain::ChainProbe>>,
        answers: Mutex<std::collections::HashMap<(PeerId, u64), Result<Header, chain::ProbeFault>>>,
        asked: Mutex<Vec<(PeerId, u64)>>,
        reported: Mutex<Vec<PeerId>>,
        disconnected: Mutex<Vec<PeerId>>,
    }

    impl CheckProbe {
        /// A probe whose `header_at` is answered by `client`, as the network answers it.
        fn over(client: &RecordingClient) -> Self {
            Self { inner: Some(Arc::new(chain::ClientProbe(client.clone()))), ..Default::default() }
        }

        fn answer(&self, peer: PeerId, number: u64, answer: Result<Header, chain::ProbeFault>) {
            self.answers.lock().unwrap().insert((peer, number), answer);
        }
    }

    impl chain::ChainProbe for CheckProbe {
        fn header_at(
            &self,
            peer: PeerId,
            head: &SealedHeader,
            number: u64,
        ) -> futures::future::BoxFuture<'static, Result<Header, chain::ProbeFault>> {
            self.inner.as_ref().expect("an inner probe").header_at(peer, head, number)
        }

        fn header_numbered(
            &self,
            peer: PeerId,
            number: u64,
        ) -> futures::future::BoxFuture<'static, Result<Header, chain::ProbeFault>> {
            self.asked.lock().unwrap().push((peer, number));
            let answer = self
                .answers
                .lock()
                .unwrap()
                .get(&(peer, number))
                .cloned()
                .unwrap_or(Err(chain::ProbeFault::NoAnswer));
            Box::pin(async move { answer })
        }

        fn report_bad(&self, peer: PeerId) {
            self.reported.lock().unwrap().push(peer);
        }

        fn disconnect(&self, peer: PeerId) {
            self.disconnected.lock().unwrap().push(peer);
        }
    }

    /// The driver, what its engine recorded, its probe, the canonical chain, the far chain and
    /// the far chain's total difficulty.
    type CheckedDriver = (
        Driver<TestFactory, RecordingClient>,
        Arc<Mutex<Recorded>>,
        Arc<CheckProbe>,
        Vec<SealedHeader>,
        Vec<SealedHeader>,
        U256,
    );

    /// A far chain over a driver that asks `probe` for required blocks.
    fn checked_driver(required: RequiredBlocks) -> CheckedDriver {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        let (mut driver, recorded, client) = far_driver(&canonical, &[&canonical, &far], 3);
        recorded.lock().unwrap().syncing.insert(far.last().unwrap().hash());
        let probe = Arc::new(CheckProbe::over(&client));
        driver.probe = probe.clone();
        driver.link.replace_required(required);
        (driver, recorded, probe, canonical, far, td)
    }

    #[tokio::test]
    async fn a_peer_that_shows_another_block_at_a_required_number_is_never_picked() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let other = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 7);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let (number, hash) = block_of(&far, 8);
        let (mut driver, recorded, probe, _, _, td) = checked_driver(requiring(&[(number, hash)]));
        let tip = far.last().unwrap();
        // The liar claims more and shows another block 8; the honest peer shows the right one.
        let (liar, honest) = (PeerId::random(), PeerId::random());
        probe.answer(liar, number, Ok(other[5].clone_header()));
        probe.answer(honest, number, Ok(far[5].clone_header()));

        driver.on_peer_event(session(liar, tip, Some(td + U256::from(1_000)))).await;
        // Before it is checked the liar is no candidate, whatever it claims.
        assert!(driver.catch_up_target().unwrap().is_none());
        driver.on_peer_event(session(honest, tip, Some(td))).await;
        driver.settle().await;

        assert_eq!(*probe.reported.lock().unwrap(), [liar]);
        assert!(!driver.peer_state.peers().contains_key(&liar));
        assert!(driver.peer_state.is_peer_cooling(&liar));
        assert!(!driver.peer_state.is_peer_cooling(&honest));
        let target = driver.sync.sync_target().clone().expect("the honest peer's chain was named");
        assert_eq!(target.peer, honest);
        assert_eq!(heads(&recorded), [tip.hash()]);
        let mut asked = probe.asked.lock().unwrap().clone();
        asked.sort();
        let mut both = vec![(liar, number), (honest, number)];
        both.sort();
        assert_eq!(asked, both);
    }

    #[tokio::test]
    async fn an_unchecked_peer_is_checked_before_it_is_picked() {
        tokio::time::pause();
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let (number, hash) = block_of(&far, 8);
        let (mut driver, recorded, probe, _, _, td) = checked_driver(requiring(&[(number, hash)]));
        let tip = far.last().unwrap();
        let peer = PeerId::random();

        // The peer does not answer: nothing is decided about it and it is not picked.
        driver.on_peer_event(session(peer, tip, Some(td))).await;
        driver.settle().await;
        assert_eq!(*probe.asked.lock().unwrap(), [(peer, number)]);
        assert!(heads(&recorded).is_empty());
        assert!(driver.sync.resolving().is_none() && driver.sync.sync_target().is_none());
        assert!(
            driver.peer_state.peers().contains_key(&peer)
                && !driver.peer_state.is_peer_cooling(&peer)
        );
        assert_eq!(driver.needed_checks(&peer), Some(BlockNumHash::new(number, hash)));

        // It is not asked again before the retry time.
        driver.on_tick().await;
        driver.settle().await;
        assert_eq!(probe.asked.lock().unwrap().len(), 1);

        // After it, on a tick, and it answers: it is checked, and only then picked.
        tokio::time::advance(CHECK_RETRY + Duration::from_secs(1)).await;
        probe.answer(peer, number, Ok(far[5].clone_header()));
        driver.on_tick().await;
        driver.settle().await;
        assert_eq!(probe.asked.lock().unwrap().len(), 2);
        assert!(probe.reported.lock().unwrap().is_empty());
        assert!(driver.needed_checks(&peer).is_none());
        assert_eq!(heads(&recorded), [tip.hash()]);
        assert_eq!(driver.sync.sync_target().as_ref().map(|target| target.peer), Some(peer));
        // What it showed is kept for the session, so it is not asked again.
        assert_eq!(probe.asked.lock().unwrap().len(), 2);
    }

    #[tokio::test]
    async fn a_peer_whose_head_is_below_a_required_number_is_not_asked_for_it() {
        // A peer owes only the highest required block at or below its head number (the highest of
        // all while the number is unknown): one request, the lower blocks being implied by
        // linkage (`Driver::needed_checks`). Here two are required, one below the second.
        let (mut driver, _recorded, probe, _, far, td) =
            checked_driver(requiring(&[(8, B256::repeat_byte(1)), (12, B256::repeat_byte(2))]));
        let peer = PeerId::random();
        driver.on_peer_event(session(peer, far.last().unwrap(), Some(td))).await;
        driver.settle().await;
        // The head's number is unknown after a `Status`: the highest required block is owed, and
        // it is the only one asked for (the probe has no answer for it: no verdict).
        assert_eq!(driver.needed_checks(&peer), Some(BlockNumHash::new(12, B256::repeat_byte(2))));
        assert_eq!(*probe.asked.lock().unwrap(), [(peer, 12)]);
        // After it announced a head below the first none is owed, between the two the first is,
        // and from the second on the second is (not both).
        driver.peer_state.peer_numbers_mut().insert(peer, 7);
        assert!(driver.needed_checks(&peer).is_none());
        assert!(driver.catch_up_target().unwrap().is_some());
        driver.peer_state.peer_numbers_mut().insert(peer, 9);
        assert_eq!(driver.needed_checks(&peer), Some(BlockNumHash::new(8, B256::repeat_byte(1))));
        assert!(driver.catch_up_target().unwrap().is_none());
        driver.peer_state.peer_numbers_mut().insert(peer, 12);
        assert_eq!(driver.needed_checks(&peer), Some(BlockNumHash::new(12, B256::repeat_byte(2))));
        driver.peer_state.peer_numbers_mut().insert(peer, 500);
        assert_eq!(driver.needed_checks(&peer), Some(BlockNumHash::new(12, B256::repeat_byte(2))));
        // Once it showed block 12, that settles block 8 too, whatever head number it announces
        // next, and nothing above 12 is required.
        driver.peer_state.peer_checks_mut().get_mut(&peer).unwrap().shown = Some(12);
        for number in [0, 7, 9, 12, 500] {
            driver.peer_state.peer_numbers_mut().insert(peer, number);
            assert!(driver.needed_checks(&peer).is_none(), "head {number}");
        }
        // Having shown only block 8, it owes block 12 once its head reaches it.
        driver.peer_state.peer_checks_mut().get_mut(&peer).unwrap().shown = Some(8);
        driver.peer_state.peer_numbers_mut().insert(peer, 11);
        assert!(driver.needed_checks(&peer).is_none());
        driver.peer_state.peer_numbers_mut().insert(peer, 12);
        assert_eq!(driver.needed_checks(&peer), Some(BlockNumHash::new(12, B256::repeat_byte(2))));
    }

    /// The set of a node on Mordor: its chain spec's pin `pin`, its checkpoint `checkpoint` and
    /// nothing of the operator's, built as `retc node` builds it.
    fn pin_and_checkpoint(pin: (u64, B256), checkpoint: (u64, B256)) -> RequiredBlocks {
        let mut spec = (**etc_chainspec::MORDOR).clone();
        spec.params.required_block_hashes = std::iter::once(pin).collect();
        spec.params.checkpoint = Some(checkpoint);
        // Mordor's own ladder is for its own checkpoint, not for this one.
        spec.params.checkpoint_ladder = Vec::new();
        RequiredBlocks::from_sources(&spec, false, []).unwrap().0
    }

    /// A far-chain driver that requires the far chain's block 6 as a pin and its block 12 as the
    /// checkpoint, a probe that answers for what a test scripts, and the two blocks.
    fn pin_and_checkpoint_driver() -> (CheckedDriver, BlockNumHash, BlockNumHash) {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let (pin, checkpoint) = (block_of(&far, 6), block_of(&far, 12));
        let required = pin_and_checkpoint(pin, checkpoint);
        assert_eq!(required.len(), 2);
        let checked = checked_driver(required);
        let (pin, checkpoint) =
            (BlockNumHash::new(pin.0, pin.1), BlockNumHash::new(checkpoint.0, checkpoint.1));
        (checked, pin, checkpoint)
    }

    /// Connects `peer` the way a session does, with the head number `number` already known (a
    /// peer that announced a block), without starting its check.
    fn connect_with_head<C: BlockClient<Block = Block> + 'static>(
        driver: &mut Driver<TestFactory, C>,
        peer: PeerId,
        tip: &SealedHeader,
        td: U256,
        number: u64,
    ) {
        driver.peer_state.peers_mut().insert(peer, PeerHead { td, hash: tip.hash() });
        driver.peer_state.peer_numbers_mut().insert(peer, number);
        *driver.peer_state.check_generation_mut() += 1;
        let generation = *driver.peer_state.check_generation();
        driver
            .peer_state
            .peer_checks_mut()
            .insert(peer, PeerChecks { generation, ..Default::default() });
    }

    #[tokio::test]
    async fn required_blocks_a_peer_owes_only_the_highest_required_block_within_its_head() {
        // `Driver::needed_checks` with a pin and a checkpoint in one set (as on Classic and
        // Mordor): a peer whose head number is unknown is asked exactly one header, the
        // checkpoint's: the pin is implied by the checkpoint's ancestry.
        let ((mut driver, recorded, probe, _, far, td), _pin, checkpoint) =
            pin_and_checkpoint_driver();
        let tip = far.last().unwrap();
        let peer = PeerId::random();
        probe.answer(peer, checkpoint.number, Ok(far[9].clone_header()));
        assert_eq!(far[9].number, checkpoint.number);

        driver.on_peer_event(session(peer, tip, Some(td))).await;
        driver.settle().await;

        assert_eq!(*probe.asked.lock().unwrap(), [(peer, checkpoint.number)]);
        assert!(probe.reported.lock().unwrap().is_empty());
        assert!(driver.needed_checks(&peer).is_none());
        // It is picked on the strength of that one block.
        assert_eq!(heads(&recorded), [tip.hash()]);
    }

    #[tokio::test]
    async fn required_blocks_a_peer_with_a_head_between_a_pin_and_the_checkpoint_is_asked_the_pin() {
        // A peer whose announced head is at 9, above the pin (6) and below the checkpoint (12),
        // owes the pin only, one request; the checkpoint is above its head and is not asked.
        let ((mut driver, recorded, probe, _, far, td), pin, checkpoint) =
            pin_and_checkpoint_driver();
        let tip = far.last().unwrap();
        let peer = PeerId::random();
        probe.answer(peer, pin.number, Ok(far[3].clone_header()));
        assert_eq!(far[3].number, pin.number);
        connect_with_head(&mut driver, peer, tip, td, 9);
        assert_eq!(driver.needed_checks(&peer), Some(pin));

        driver.start_checks();
        driver.settle().await;

        assert_eq!(*probe.asked.lock().unwrap(), [(peer, pin.number)]);
        assert!(driver.needed_checks(&peer).is_none());
        assert_eq!(heads(&recorded), [tip.hash()]);
        // And a head below the pin owes nothing and is asked nothing.
        let low = PeerId::random();
        connect_with_head(&mut driver, low, tip, td, 5);
        assert_eq!(driver.needed_checks(&low), None);
        driver.start_checks();
        driver.settle().await;
        assert_eq!(probe.asked.lock().unwrap().len(), 1);
        assert_ne!(Some(checkpoint), driver.needed_checks(&low));
    }

    #[tokio::test]
    async fn required_blocks_a_peer_that_passed_on_the_pin_owes_the_checkpoint_once_its_head_is_above_it() {
        // What a peer has shown is the highest required number it showed (`PeerChecks::shown`);
        // what it owes is recomputed from its head number every time. A peer that showed the pin
        // and then announces a head above the checkpoint owes the checkpoint and is no candidate
        // until it showed it.
        for honest in [true, false] {
            let ((mut driver, recorded, probe, _, far, td), pin, checkpoint) =
                pin_and_checkpoint_driver();
            let tip = far.last().unwrap();
            let peer = PeerId::random();
            probe.answer(peer, pin.number, Ok(far[3].clone_header()));
            connect_with_head(&mut driver, peer, tip, td, 9);
            driver.start_checks();
            driver.settle().await;
            assert_eq!(*probe.asked.lock().unwrap(), [(peer, pin.number)]);
            assert!(driver.needed_checks(&peer).is_none());
            assert!(driver.catch_up_target().unwrap().is_some(), "passed on the pin: a candidate");

            // It announces a head above the checkpoint: it owes the checkpoint at once, and is no
            // candidate before it shows it.
            driver.peer_state.peer_numbers_mut().insert(peer, 15);
            assert_eq!(driver.needed_checks(&peer), Some(checkpoint));
            assert!(driver.catch_up_target().unwrap().is_none());
            let other = valid_chain(None, 13, STEADY_BLOCK_TIME, 9);
            let shown = if honest { far[9].clone_header() } else { other[12].clone_header() };
            probe.answer(peer, checkpoint.number, Ok(shown));
            // The retry of the first answer is not the pin's: the schedule starts afresh.
            driver.on_tick().await;
            driver.settle().await;

            assert_eq!(
                *probe.asked.lock().unwrap(),
                [(peer, pin.number), (peer, checkpoint.number)],
                "{honest}"
            );
            if honest {
                assert!(driver.needed_checks(&peer).is_none());
                assert!(probe.reported.lock().unwrap().is_empty());
                // Named, and sent again by the tick while the engine says SYNCING.
                assert!(!heads(&recorded).is_empty());
                assert!(heads(&recorded).iter().all(|head| *head == tip.hash()));
            } else {
                assert_eq!(*probe.reported.lock().unwrap(), [peer]);
                assert!(!driver.peer_state.peers().contains_key(&peer));
                // Its chain was named while it was eligible on the pin alone (head 9), and the
                // target is given up when the checkpoint shows it is on another chain.
                assert!(driver.sync.sync_target().is_none(), "the liar's target was kept");
                assert!(driver.catch_up_target().unwrap().is_none());
            }
        }
    }

    #[tokio::test]
    async fn required_blocks_a_peer_that_answers_empty_for_the_highest_is_retried_never_asked_lower() {
        // A peer that cannot serve the checkpoint (behind it, or withholding it) answers nothing: no
        // verdict, and the same highest block is asked again on the existing schedule (30 s three
        // times, then 600 s). It is never asked for the pin below, which would get it stuck.
        tokio::time::pause();
        let ((mut driver, recorded, probe, _, far, td), pin, checkpoint) =
            pin_and_checkpoint_driver();
        let tip = far.last().unwrap();
        let peer = PeerId::random();
        // The pin is answerable and the checkpoint is not: only the checkpoint is asked.
        probe.answer(peer, pin.number, Ok(far[3].clone_header()));
        probe.answer(peer, checkpoint.number, Err(chain::ProbeFault::Unavailable));

        driver.on_peer_event(session(peer, tip, Some(td))).await;
        driver.settle().await;
        assert_eq!(probe.asked.lock().unwrap().len(), 1);

        // Three more asks, each after CHECK_RETRY and not before it.
        for asked in 2..=CHECK_QUICK_TRIES as usize {
            tokio::time::advance(CHECK_RETRY - Duration::from_secs(1)).await;
            driver.on_tick().await;
            driver.settle().await;
            assert_eq!(probe.asked.lock().unwrap().len(), asked - 1, "asked before the retry time");
            tokio::time::advance(Duration::from_secs(2)).await;
            driver.on_tick().await;
            driver.settle().await;
            assert_eq!(probe.asked.lock().unwrap().len(), asked);
        }
        // From the fourth failure on the wait is CHECK_SLOW_RETRY.
        tokio::time::advance(CHECK_RETRY + Duration::from_secs(1)).await;
        driver.on_tick().await;
        driver.settle().await;
        assert_eq!(probe.asked.lock().unwrap().len(), CHECK_QUICK_TRIES as usize + 1);
        tokio::time::advance(CHECK_SLOW_RETRY - Duration::from_secs(5)).await;
        driver.on_tick().await;
        driver.settle().await;
        assert_eq!(probe.asked.lock().unwrap().len(), CHECK_QUICK_TRIES as usize + 1);
        tokio::time::advance(Duration::from_secs(10)).await;
        driver.on_tick().await;
        driver.settle().await;
        assert_eq!(probe.asked.lock().unwrap().len(), CHECK_QUICK_TRIES as usize + 2);

        let asked = probe.asked.lock().unwrap().clone();
        assert!(asked.iter().all(|&asked| asked == (peer, checkpoint.number)));
        // No verdict: still connected, not reported, not cooling, owes the checkpoint, no source.
        assert!(
            driver.peer_state.peers().contains_key(&peer)
                && !driver.peer_state.is_peer_cooling(&peer)
        );
        assert!(probe.reported.lock().unwrap().is_empty());
        assert!(probe.disconnected.lock().unwrap().is_empty());
        assert_eq!(driver.needed_checks(&peer), Some(checkpoint));
        // Its chain was never named (the forkchoice updates the ticks send are the local head's).
        assert!(!heads(&recorded).contains(&tip.hash()));
        assert!(driver.sync.sync_target().is_none() && driver.sync.resolving().is_none());
    }

    #[tokio::test]
    async fn without_required_blocks_no_peer_is_asked_for_anything() {
        let (mut driver, recorded, probe, _, far, td) = checked_driver(RequiredBlocks::none());
        let tip = far.last().unwrap();
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(td))).await;
        driver.settle().await;
        driver.on_tick().await;
        driver.settle().await;

        assert!(probe.asked.lock().unwrap().is_empty(), "a request was made");
        assert!(probe.reported.lock().unwrap().is_empty());
        assert!(
            driver.peer_state.peer_checks().is_empty() && driver.peer_state.checks().is_empty()
        );
        assert!(driver.needed_checks(&peer).is_none());
        // The target is named, and sent again by the tick while the engine says SYNCING.
        assert!(!heads(&recorded).is_empty());
        assert!(heads(&recorded).iter().all(|head| *head == tip.hash()));
    }

    // ---- unwind refusals, required blocks held locally, and the peers' checks -----------------

    #[tokio::test]
    async fn an_unwind_refused_verdict_cools_the_claim_the_head_and_the_peer_for_long() {
        // a pruned node cannot unwind that deep; walking, sealing and offering the same chunk
        // again every few minutes only for the backfill to refuse it again is the loop. Claim,
        // head and peer rest for an hour, and nothing is blamed on the peer.
        tokio::time::pause();
        let (mut driver, _recorded, far, peer) = syncing_to_a_far_head().await;
        let probe = Arc::new(CheckProbe::default());
        driver.probe = probe.clone();
        let tip = far.last().unwrap();
        let start = Instant::now();

        driver
            .on_verdict(Verdict {
                target: tip.hash(),
                kind: VerdictKind::UnwindRefused("pruned".into()),
            })
            .await;

        assert_eq!(*driver.sync.sync_target(), None);
        assert_eq!(driver.link.chunk_tip(), None);
        let until = *driver.sync.unavailable().get(&tip.hash()).expect("the claim is not cooling");
        assert!(until >= start + Duration::from_hours(1), "the claim cools for too little");
        assert!(UNWIND_REFUSED_COOLDOWN >= Duration::from_hours(1));
        assert!(driver.peer_state.is_peer_cooling(&peer), "the peer is not cooling");
        // It is not the peer's fault: still a connected peer, not reported, nothing cached.
        assert!(driver.peer_state.peers().contains_key(&peer));
        assert!(probe.reported.lock().unwrap().is_empty());
        assert!(!driver.live.invalid().contains(&tip.hash()));

        // Neither the short cooldowns nor a tick bring the claim back before the hour is over.
        tokio::time::advance(UNAVAILABLE_COOLDOWN + PEER_COOLDOWN + Duration::from_secs(1)).await;
        assert!(driver.peer_state.is_peer_cooling(&peer));
        assert!(driver.catch_up_target().unwrap().is_none());
        driver.on_tick().await;
        driver.settle().await;
        assert!(driver.sync.resolving().is_none() && driver.sync.sync_target().is_none());
        tokio::time::advance(UNWIND_REFUSED_COOLDOWN).await;
        assert!(!driver.peer_state.is_peer_cooling(&peer));
    }

    #[tokio::test]
    async fn a_stalled_verdict_cools_the_claim_the_head_and_the_peer_for_long() {
        // The backfill gave a run up because nobody served a body of the chunk. A withheld body is
        // not a proof, so the peer is not reported or removed and nothing is cached as invalid:
        // claim, head and peer rest for an hour, so the same chunk does not hold the engine again.
        tokio::time::pause();
        let (mut driver, _recorded, far, peer) = syncing_to_a_far_head().await;
        let probe = Arc::new(CheckProbe::default());
        driver.probe = probe.clone();
        let tip = far.last().unwrap();
        let start = Instant::now();

        driver
            .on_verdict(Verdict { target: tip.hash(), kind: VerdictKind::Stalled { block: 7 } })
            .await;

        assert_eq!(*driver.sync.sync_target(), None);
        assert_eq!(driver.link.chunk_tip(), None);
        let until = *driver.sync.unavailable().get(&tip.hash()).expect("the claim is not cooling");
        assert!(until >= start + Duration::from_hours(1), "the claim cools for too little");
        assert!(STALLED_COOLDOWN >= Duration::from_hours(1));
        assert!(driver.peer_state.is_peer_cooling(&peer), "the peer is not cooling");
        assert!(driver.peer_state.peers().contains_key(&peer));
        assert!(probe.reported.lock().unwrap().is_empty());
        assert!(!driver.live.invalid().contains(&tip.hash()));

        // Neither the short cooldowns nor a tick bring the claim back before the hour is over.
        tokio::time::advance(UNAVAILABLE_COOLDOWN + PEER_COOLDOWN + Duration::from_secs(1)).await;
        assert!(driver.peer_state.is_peer_cooling(&peer));
        assert!(driver.catch_up_target().unwrap().is_none());
        driver.on_tick().await;
        driver.settle().await;
        assert!(driver.sync.resolving().is_none() && driver.sync.sync_target().is_none());
        tokio::time::advance(STALLED_COOLDOWN).await;
        assert!(!driver.peer_state.is_peer_cooling(&peer));
    }

    #[tokio::test]
    async fn a_stalled_verdict_after_the_source_disconnected_still_cools_the_claim_and_the_peer() {
        // The source withholds a body and disconnects before the backfill gives the run up: the
        // target is cleared with the session and the verdict is for a head that is no longer the
        // target. It is still the source's chunk, so claim, head and peer id rest for an hour.
        tokio::time::pause();
        let (mut driver, _recorded, far, peer) = syncing_to_a_far_head().await;
        let tip = far.last().unwrap();
        driver.on_peer_event(PeerEvent::SessionClosed { peer_id: peer, reason: None }).await;
        assert_eq!(*driver.sync.sync_target(), None, "the target outlived its source");
        let start = Instant::now();

        driver
            .on_verdict(Verdict { target: tip.hash(), kind: VerdictKind::Stalled { block: 7 } })
            .await;

        let until = *driver.sync.unavailable().get(&tip.hash()).expect("the claim is not cooling");
        assert!(until >= start + STALLED_COOLDOWN, "the claim cools for too little");
        assert!(driver.peer_state.is_peer_cooling(&peer), "the peer is not cooling");

        // Back with a new session and the same claim, it is not picked before the hour is over.
        driver.on_peer_event(session(peer, tip, Some(U256::MAX >> 8))).await;
        driver.settle().await;
        assert!(driver.sync.resolving().is_none() && driver.sync.sync_target().is_none());
        tokio::time::advance(UNAVAILABLE_COOLDOWN + PEER_COOLDOWN + Duration::from_secs(1)).await;
        assert!(driver.peer_state.is_peer_cooling(&peer));
        assert!(driver.catch_up_target().unwrap().is_none());
        tokio::time::advance(STALLED_COOLDOWN).await;
        assert!(!driver.peer_state.is_peer_cooling(&peer));
    }

    #[tokio::test]
    async fn a_stalled_head_is_claimable_by_another_peer_but_not_by_the_one_that_stalled() {
        tokio::time::pause();
        let (mut driver, _recorded, far, peer) = syncing_to_a_far_head().await;
        let tip = far.last().unwrap();
        driver
            .on_verdict(Verdict { target: tip.hash(), kind: VerdictKind::Stalled { block: 7 } })
            .await;
        driver.on_peer_event(PeerEvent::SessionClosed { peer_id: peer, reason: None }).await;

        let other = PeerId::random();
        driver.on_peer_event(session(other, tip, Some(U256::MAX >> 8))).await;
        driver.on_peer_event(session(peer, tip, Some(U256::MAX >> 8))).await;

        let (picked, _) = driver.catch_up_target().unwrap().expect("another peer's claim is tried");
        assert_eq!(picked, other);
        assert!(!driver.is_claimable(&tip.hash(), &peer, Instant::now()));

        // Any other cooldown of the head holds for every peer again.
        driver.sync.cool_down(tip.hash(), tip.hash());
        assert!(!driver.is_claimable(&tip.hash(), &other, Instant::now()));
    }

    #[tokio::test]
    async fn a_local_required_block_verdict_gives_the_claim_up_and_blames_nobody() {
        // The backfill found the excluded block in the node's own chain. The claim cools down; the
        // peer is not reported, disconnected or removed as a source, but cools down too
        // (PEER_COOLDOWN) so its next claim is not walked and declined again at once.
        tokio::time::pause();
        let (mut driver, _recorded, far, peer) = syncing_to_a_far_head().await;
        let probe = Arc::new(CheckProbe::default());
        driver.probe = probe.clone();
        let tip = far.last().unwrap();
        let start = Instant::now();

        driver
            .on_verdict(Verdict {
                target: tip.hash(),
                kind: VerdictKind::RequiredBlockLocal { number: 2 },
            })
            .await;

        assert_eq!(*driver.sync.sync_target(), None);
        assert_eq!(driver.link.chunk_tip(), None);
        let until = *driver.sync.unavailable().get(&tip.hash()).expect("the claim is not cooling");
        assert!(until <= start + UNAVAILABLE_COOLDOWN + Duration::from_secs(1));
        assert!(is_fresh(peer_cooldown_left(&driver, &peer), PEER_COOLDOWN));
        assert!(driver.peer_state.peers().contains_key(&peer));
        assert!(probe.reported.lock().unwrap().is_empty());
        assert!(probe.disconnected.lock().unwrap().is_empty());
        assert!(!driver.live.invalid().contains(&tip.hash()));
    }
    /// A probe whose answers a test releases one at a time, and which records what it was told.
    #[derive(Debug, Default)]
    struct GatedProbe {
        gates: Mutex<Vec<tokio::sync::oneshot::Sender<Result<Header, chain::ProbeFault>>>>,
        reported: Mutex<Vec<PeerId>>,
        disconnected: Mutex<Vec<PeerId>>,
    }

    impl GatedProbe {
        /// Waits until `n` requests were made.
        async fn asked(&self, n: usize) {
            for _ in 0..10_000 {
                if self.gates.lock().unwrap().len() >= n {
                    return;
                }
                tokio::task::yield_now().await;
            }
            panic!("{n} requests were not made");
        }

        fn release(&self, index: usize, answer: Result<Header, chain::ProbeFault>) {
            let gate = self.gates.lock().unwrap().remove(index);
            let _ = gate.send(answer);
        }
    }

    impl chain::ChainProbe for GatedProbe {
        fn header_at(
            &self,
            _peer: PeerId,
            _head: &SealedHeader,
            _number: u64,
        ) -> futures::future::BoxFuture<'static, Result<Header, chain::ProbeFault>> {
            unreachable!("not used")
        }

        fn header_numbered(
            &self,
            _peer: PeerId,
            _number: u64,
        ) -> futures::future::BoxFuture<'static, Result<Header, chain::ProbeFault>> {
            let (gate, answer) = tokio::sync::oneshot::channel();
            self.gates.lock().unwrap().push(gate);
            Box::pin(async move { answer.await.unwrap_or(Err(chain::ProbeFault::NoAnswer)) })
        }

        fn report_bad(&self, peer: PeerId) {
            self.reported.lock().unwrap().push(peer);
        }

        fn disconnect(&self, peer: PeerId) {
            self.disconnected.lock().unwrap().push(peer);
        }
    }

    #[tokio::test]
    async fn a_check_result_of_an_old_session_does_not_land_on_the_new_one() {
        // the peer disconnects and reconnects while a check of its first session is in
        // flight. The old session's answer (a mismatch here) is not about the new session: it
        // does not penalise it and does not clear its `in_flight`.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let other = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 7);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let (number, hash) = block_of(&far, 8);
        let (mut driver, _recorded, _probe, _, _, td) = checked_driver(requiring(&[(number, hash)]));
        let gated = Arc::new(GatedProbe::default());
        driver.probe = gated.clone();
        let tip = far.last().unwrap();
        let peer = PeerId::random();

        driver.on_peer_event(session(peer, tip, Some(td))).await;
        gated.asked(1).await;
        driver.on_peer_event(PeerEvent::SessionClosed { peer_id: peer, reason: None }).await;
        driver.on_peer_event(session(peer, tip, Some(td))).await;
        gated.asked(2).await;
        assert_eq!(driver.peer_state.checks().len(), 2);

        // The old session's check ends first, with a header that is not the required one.
        gated.release(0, Ok(other[5].clone_header()));
        let checked = driver.peer_state.next_checked().await.unwrap();
        driver.on_checked(checked).await;

        assert!(gated.reported.lock().unwrap().is_empty(), "the new session was reported");
        assert!(driver.peer_state.peers().contains_key(&peer), "the new session was removed");
        assert!(!driver.peer_state.is_peer_cooling(&peer), "the new session is cooling");
        assert!(
            driver.peer_state.peer_checks().get(&peer).is_some_and(|state| state.in_flight),
            "the old result cleared the new session's check"
        );
        // So no second check of the new session may start meanwhile.
        driver.on_tick().await;
        assert_eq!(gated.gates.lock().unwrap().len(), 1);

        // The new session's own check ends and counts.
        gated.release(0, Ok(far[5].clone_header()));
        let checked = driver.peer_state.next_checked().await.unwrap();
        driver.on_checked(checked).await;
        assert!(driver.needed_checks(&peer).is_none());
        assert!(driver.peer_state.peer_checks().get(&peer).is_some_and(|state| !state.in_flight));
    }

    /// A probe that takes `delay` to answer each request, with the header of `chain` at the
    /// number or hash asked.
    #[derive(Debug)]
    struct SlowProbe {
        delay: Duration,
        chain: Vec<SealedHeader>,
    }

    impl chain::ChainProbe for SlowProbe {
        fn header_at(
            &self,
            _peer: PeerId,
            _head: &SealedHeader,
            _number: u64,
        ) -> futures::future::BoxFuture<'static, Result<Header, chain::ProbeFault>> {
            unreachable!("not used")
        }

        fn header_numbered(
            &self,
            _peer: PeerId,
            number: u64,
        ) -> futures::future::BoxFuture<'static, Result<Header, chain::ProbeFault>> {
            let header = self.chain.iter().find(|header| header.number == number).unwrap().clone_header();
            let delay = self.delay;
            Box::pin(async move {
                tokio::time::sleep(delay).await;
                Ok(header)
            })
        }

        fn header_by_hash(
            &self,
            _peer: PeerId,
            hash: B256,
        ) -> Option<futures::future::BoxFuture<'static, Result<Header, chain::ProbeFault>>> {
            let header =
                self.chain.iter().find(|header| header.hash() == hash).unwrap().clone_header();
            let delay = self.delay;
            Some(Box::pin(async move {
                tokio::time::sleep(delay).await;
                Ok(header)
            }))
        }

        fn report_bad(&self, _peer: PeerId) {}

        fn disconnect(&self, _peer: PeerId) {}
    }

    #[tokio::test]
    async fn a_check_of_a_required_block_is_bounded_as_a_whole() {
        // A peer owes one block, one request, so the bound is that of one request. A probe that
        // answers after `CHECK_TIMEOUT` (one that does not bound itself) still ends the check at
        // `CHECK_TIMEOUT`, with no verdict about the peer; a slow answer within it is shown.
        tokio::time::pause();
        let chain = valid_chain(None, 40, STEADY_BLOCK_TIME, 0);
        let owed = BlockNumHash::new(chain[20].number, chain[20].hash());
        let slow = Arc::new(SlowProbe {
            delay: CHECK_TIMEOUT + Duration::from_mins(1),
            chain: chain.clone(),
        });
        let start = Instant::now();

        let checked = check_required_blocks(slow, PeerId::random(), owed).await;

        let took = Instant::now() - start;
        assert!(took <= CHECK_TIMEOUT + Duration::from_millis(10), "the check took {took:?}");
        assert_eq!(checked.shown(), None);
        assert_eq!(checked.fault(), Some(CheckFault::Unanswered));

        let within = Arc::new(SlowProbe { delay: Duration::from_secs(25), chain });
        let checked = check_required_blocks(within, PeerId::random(), owed).await;
        assert_eq!((checked.shown(), checked.fault()), (Some(20), None));
    }

    #[test]
    fn the_audit_covers_every_header_up_to_the_headers_checkpoint() {
        // an interrupted sub-chunk leaves headers above `Finish`, up to the Headers
        // checkpoint. A wrong block among them is still the database's.
        let canonical = valid_chain(None, 10, STEADY_BLOCK_TIME, 0);
        let (factory, _store) = test_store();
        insert_canonical(&factory, &canonical);
        let writer = factory.provider_rw().unwrap();
        writer.save_stage_checkpoint(StageId::Finish, StageCheckpoint::new(5)).unwrap();
        writer.save_stage_checkpoint(StageId::Headers, StageCheckpoint::new(9)).unwrap();
        writer.commit().unwrap();
        let wrong = B256::repeat_byte(0xaa);
        let required = requiring(&[
            (3, canonical[3].hash()),
            (8, wrong),
            (9, canonical[9].hash()),
            // Above the Headers checkpoint: the database has nothing there.
            (12, wrong),
        ]);

        assert_eq!(
            audit_local_chain(&factory, &required).unwrap(),
            [LocalMismatch { number: 8, required: wrong, found: canonical[8].hash() }]
        );
    }

    // ---- required blocks: one set, three sources, one treatment ---------------------------------
    //
    // A chain spec pin, the release checkpoint and an operator block are united into one
    // `RequiredBlocks`, so the driver cannot tell the sources apart: each test below runs for the
    // three (`SOURCES`) and asserts the one outcome.

    /// Makes `driver` hold every chain to `pairs` as `source` gives them: its consensus, with the
    /// set the driver and the link share ([`Driver::use_consensus`]).
    fn require<C: BlockClient<Block = Block> + 'static>(
        driver: &mut Driver<TestFactory, C>,
        source: Source,
        pairs: &[(u64, B256)],
    ) {
        driver.use_consensus(source.consensus(pairs));
    }

    /// What is left of the cooldown of the hash `hash`, `None` when it is not cooling.
    fn claim_cooldown<C: BlockClient<Block = Block> + 'static>(
        driver: &Driver<TestFactory, C>,
        hash: &B256,
    ) -> Option<Duration> {
        driver
            .sync
            .unavailable()
            .get(hash)
            .map(|until| until.saturating_duration_since(Instant::now()))
    }

    /// What is left of the cooldown of `peer`, `None` when it is not cooling.
    fn peer_cooldown_left<C: BlockClient<Block = Block> + 'static>(
        driver: &Driver<TestFactory, C>,
        peer: &PeerId,
    ) -> Option<Duration> {
        let until = driver.peer_state.peer_cooldown().until.get(peer)?;
        Some(until.saturating_duration_since(Instant::now()))
    }

    /// Whether `left` is what remains of a cooldown of `length` that has just started.
    fn is_fresh(left: Option<Duration>, length: Duration) -> bool {
        left.is_some_and(|left| left <= length && left + Duration::from_secs(30) >= length)
    }

    /// Every outcome the driver reported so far, as the reason it gave (all must be errors).
    fn penalties(outcomes: &mut Outcomes) -> Vec<String> {
        let mut reasons = Vec::new();
        while let Ok(outcome) = outcomes.try_recv() {
            reasons.push(reject_reason(outcome));
        }
        reasons
    }

    /// A far claim (a peer claiming the tip of an 18-block chain over a 3-block local chain),
    /// with the competing chain `other`, that tests make fail in the way of a source.
    struct FarClaim {
        driver: Driver<TestFactory, RecordingClient>,
        recorded: Arc<Mutex<Recorded>>,
        client: RecordingClient,
        outcomes: Outcomes,
        probe: Arc<CheckProbe>,
        peer: PeerId,
        far: Vec<SealedHeader>,
        other: Vec<SealedHeader>,
        td: U256,
    }

    impl FarClaim {
        fn new() -> Self {
            let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
            let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
            let other = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 7);
            let td = total_difficulty(&canonical) + total_difficulty(&far);
            let (mut driver, recorded, client) = far_driver(&canonical, &[&canonical, &far], 3);
            let (outcomes_tx, outcomes) = mpsc::channel(64);
            driver.events = outcomes_tx;
            let outcomes = Outcomes(outcomes);
            let probe = Arc::new(CheckProbe::over(&client));
            driver.probe = probe.clone();
            let peer = PeerId::random();
            Self { driver, recorded, client, outcomes, probe, peer, far, other, td }
        }

        fn tip(&self) -> SealedHeader {
            self.far.last().unwrap().clone()
        }

        /// The set requires the block of `other[index]` through `source`, which `far` does not
        /// have, and the peer, a liar, shows it when it is asked for it, so that only the chain
        /// it serves can refuse it.
        fn requiring(mut self, source: Source, index: usize) -> Self {
            let header = self.other[index].clone_header();
            let pair = (header.number, self.other[index].hash());
            self.probe.answer(self.peer, header.number, Ok(header));
            require(&mut self.driver, source, &[pair]);
            self
        }

        /// The peer connects claiming the tip of `far`, and everything the claim starts runs.
        async fn claims(&mut self) {
            let tip = self.tip();
            self.driver.on_peer_event(session(self.peer, &tip, Some(self.td))).await;
            self.driver.settle().await;
        }

        /// What the claim left behind, `claim` being the hash the peer claimed.
        fn left(&mut self, claim: B256) -> Left {
            let mut cached: Vec<u64> = self
                .far
                .iter()
                .chain(&self.other)
                .filter(|header| self.driver.live.invalid().contains(&header.hash()))
                .map(|header| header.number)
                .collect();
            cached.sort_unstable();
            Left {
                peer_is_source: self.driver.peer_state.peers().contains_key(&self.peer),
                peer_cooling: is_fresh(
                    peer_cooldown_left(&self.driver, &self.peer),
                    PEER_COOLDOWN,
                ),
                claim_cooling: is_fresh(
                    claim_cooldown(&self.driver, &claim),
                    UNAVAILABLE_COOLDOWN,
                ),
                cached_invalid: cached,
                penalties: penalties(&mut self.outcomes),
                reported: self.probe.reported.lock().unwrap().len(),
                disconnected: self.probe.disconnected.lock().unwrap().len(),
                handed_over: slot(&self.driver).is_some(),
                named: heads(&self.recorded).len(),
                has_target: self.driver.sync.sync_target().is_some(),
            }
        }
    }

    /// What a failed far claim leaves behind, side by side for the three sources.
    #[derive(Debug, PartialEq)]
    struct Left {
        /// The peer is still a sync source (in `peers`).
        peer_is_source: bool,
        /// The peer is on cooldown for [`PEER_COOLDOWN`].
        peer_cooling: bool,
        /// The claimed hash is on cooldown for [`UNAVAILABLE_COOLDOWN`].
        claim_cooling: bool,
        /// The numbers of the headers of either chain cached as invalid (`LiveState::invalid`).
        cached_invalid: Vec<u64>,
        /// The import outcomes reported to the network manager (each costs the peer `BadBlock`),
        /// as the reason given.
        penalties: Vec<String>,
        /// The times the peer was reported through the probe (`BadMessage`).
        reported: usize,
        /// The times the peer was disconnected through the probe (`UselessPeer`).
        disconnected: usize,
        /// A chunk waits in the link.
        handed_over: bool,
        /// Forkchoice updates sent to the engine.
        named: usize,
        /// There is a sync target.
        has_target: bool,
    }

    /// What a failed claim of a peer whose chain holds a block a required block excludes leaves
    /// behind, whichever source requires it: the peer is reported through the probe, dropped as a
    /// source and cooled, the claim cools, nothing is cached as invalid, nothing is sealed, handed
    /// over or named. `directed` is whether the claimant itself showed the block (then it is also
    /// disconnected) or it was found in headers any peer may have served (the walk).
    fn excluded_left(directed: bool) -> Left {
        Left {
            peer_is_source: false,
            peer_cooling: true,
            claim_cooling: true,
            cached_invalid: Vec::new(),
            penalties: Vec::new(),
            reported: 1,
            disconnected: usize::from(directed),
            handed_over: false,
            named: 0,
            has_target: false,
        }
    }

    // ---- a far chain whose chunk holds the wrong block at N ----

    #[tokio::test]
    async fn required_blocks_a_far_chunk_holding_a_required_block_ends_the_walk_before_any_seal(
    ) {
        // `excluded` in the walk, every source: the walk ends at the header at the required number,
        // before the weight and any seal (`Far::Excluded`). The peer is reported through the probe,
        // dropped and cooled, the claim cools; nothing is cached as invalid and no outcome
        // penalises the peer.
        for source in SOURCES {
            let mut claim = FarClaim::new().requiring(source, 5);
            let tip = claim.tip();
            claim.recorded.lock().unwrap().syncing.insert(tip.hash());
            // The backstop would refuse the header too: the driver's check came first.
            let err = claim.driver.consensus.validate_header(&claim.far[5]).unwrap_err();
            assert!(err.to_string().contains("must have hash"), "{source:?}: {err}");
            let seals = Arc::new(RecordingSeals::default());
            claim.driver.seals = seals.clone();

            claim.claims().await;

            // The headers of the walk may have been served by any peer: reported and cooled, and
            // not disconnected.
            assert_eq!(claim.left(tip.hash()), excluded_left(false), "{source:?}");
            assert!(seals.checked().is_empty(), "{source:?}: a seal was checked");
        }
    }
    // ---- a far chain whose claimed head is at N with the wrong hash ----

    #[tokio::test]
    async fn required_blocks_a_claimed_head_at_a_required_number_is_refused_at_once() {
        // `resolve_sync`, every source: the claimed head is compared with the required block as soon
        // as its header is fetched, before the chunk's target is probed, a walk or a seal, whether
        // the head is far above its first chunk or inside it. Same cleanup as any excluded chain.
        for source in SOURCES {
            for chunk in [Some(5), None] {
                let mut claim = FarClaim::new().requiring(source, 17);
                if let Some(chunk) = chunk {
                    claim.driver.sync.set_chunk(chunk);
                }
                let tip = claim.tip();

                claim.claims().await;

                // The head is the one the peer announced: it is disconnected too.
                assert_eq!(claim.left(tip.hash()), excluded_left(true), "{source:?} {chunk:?}");
                assert!(
                    requested_numbers(&claim.client).is_empty(),
                    "{source:?} {chunk:?}: a header was requested by number"
                );
            }
        }
    }
    // ---- a live NewBlock at N with the wrong hash, parent known ----

    /// Four canonical blocks, a child of the last (number 4) and the hash another child of it
    /// has, which a pin or a required block names instead.
    fn live_block() -> (Vec<SealedHeader>, SealedHeader, B256) {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let block = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let wanted = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 5)[0].hash();
        (canonical, block, wanted)
    }


    /// The live block against the set `source` gives (every source): refused before the
    /// engine, cached, the peer penalised with the exact reason; no probe report, no cooldown;
    /// the same block from another peer is dropped without a second penalty.
    async fn live_block_against(source: Source) {
        let (canonical, block, wanted) = live_block();
        let td = total_difficulty(&canonical) + block.difficulty;
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        require(&mut driver, source, &[(block.number, wanted)]);
        let probe = Arc::new(CheckProbe::default());
        driver.probe = probe.clone();
        let peer = PeerId::random();

        deliver(&mut driver, announce(peer, &block, td)).await;

        assert!(recorded.lock().unwrap().payloads.is_empty(), "{source:?}: it reached the engine");
        assert!(recorded.lock().unwrap().forkchoices.is_empty());
        assert!(driver.live.invalid().contains(&block.hash()), "{source:?}");
        assert_eq!(
            penalties(&mut outcomes),
            [format!(
                "invalid block {}: block 4 is not the block required there ({wanted})",
                block.hash()
            )],
            "{source:?}"
        );
        assert!(probe.reported.lock().unwrap().is_empty());
        assert!(!driver.peer_state.is_peer_cooling(&peer));
        assert!(driver.sync.unavailable().is_empty());
        deliver(&mut driver, announce(PeerId::random(), &block, td)).await;
        assert!(
            penalties(&mut outcomes).is_empty(),
            "{source:?}: the cached hash was judged again"
        );
        assert!(recorded.lock().unwrap().payloads.is_empty());
    }

    #[tokio::test]
    async fn required_blocks_a_live_block_at_a_required_number_is_refused_before_the_engine() {
        // `precheck` / `check_required`, every source: the block is refused before the engine,
        // the consensus rule being the backstop where the engine validates.
        for source in SOURCES {
            live_block_against(source).await;
        }
    }

    #[tokio::test]
    async fn required_blocks_insert_refuses_an_excluded_block_without_a_trace() {
        // The backstop in `insert` (every source): a block that reaches it at a required number with
        // another hash is not sent to the engine and `None` is returned, with an error in the log
        // only: nothing is cached, nobody is penalised or reported. `check_required` stops every
        // block earlier.
        for source in SOURCES {
            let (canonical, block, wanted) = live_block();
            let client = TestFullBlockClient::default();
            let (mut driver, recorded, mut outcomes) =
                driver(&canonical, &client, B256Set::default());
            require(&mut driver, source, &[(block.number, wanted)]);
            let sealed = SealedBlock::new_unchecked(
                Block { header: block.clone_header(), body: BlockBody::default() },
                block.hash(),
            );

            let origin = Origin::Peer(PeerId::random());
            assert!(driver.insert(origin, &sealed).await.is_none(), "{source:?}");

            assert!(recorded.lock().unwrap().payloads.is_empty(), "{source:?}");
            assert!(driver.live.invalid().is_empty());
            assert!(penalties(&mut outcomes).is_empty());
        }
    }
    // ---- backstops: the consensus rule where the driver's own check did not run -----------------
    //
    // The driver refuses a chain, a block and a peer at a required number before they reach the
    // consensus. These tests reach the backstops with a driver whose consensus holds the set while
    // its link holds an EMPTY one, which production cannot build.

    /// Makes `driver` hold the set `source` gives (`pairs`) in its consensus only: its link, which
    /// the driver's own checks and walks read, is left empty.
    fn require_in_the_consensus_only<C: BlockClient<Block = Block> + 'static>(
        driver: &mut Driver<TestFactory, C>,
        source: Source,
        pairs: &[(u64, B256)],
    ) {
        require(driver, source, pairs);
        driver.link.replace_required(RequiredBlocks::none());
        assert!(driver.required().is_empty());
        assert!(!driver.consensus.required_blocks().is_empty());
    }

    #[tokio::test]
    async fn required_blocks_backstop_a_pin_in_a_far_chunk_is_found_by_the_seal_check_and_cached() {
        // `seal_chunk`, the backstop: with the walk's own check blind (the link's set empty), the
        // whole chunk is walked and weighed and the header at the required number fails
        // `validate_header`: `ChunkInvalid`. That header's hash is cached as invalid, the peer is
        // penalised through an import outcome (`BadBlock`), dropped and cooled, not reported through
        // the probe. Production never reaches it: the driver's check runs first.
        for source in SOURCES {
            let mut claim = FarClaim::new();
            let (number, wanted) = (claim.other[5].number, claim.other[5].hash());
            require_in_the_consensus_only(&mut claim.driver, source, &[(number, wanted)]);
            let tip = claim.tip();
            claim.recorded.lock().unwrap().syncing.insert(tip.hash());
            let bad = claim.far[5].clone();
            assert_eq!(bad.number, number);

            claim.claims().await;

            let reason = format!(
                "invalid block {}: block {} must have hash {wanted}, got {}",
                bad.hash(),
                bad.number,
                bad.hash()
            );
            assert_eq!(
                claim.left(tip.hash()),
                Left {
                    peer_is_source: false,
                    peer_cooling: true,
                    claim_cooling: true,
                    cached_invalid: vec![bad.number],
                    penalties: vec![reason],
                    reported: 0,
                    disconnected: 0,
                    handed_over: false,
                    named: 0,
                    has_target: false,
                },
                "{source:?}"
            );
            // The whole chunk was downloaded before the required block was looked at.
            assert_eq!(requested_numbers(&claim.client).len(), claim.far.len(), "{source:?}");
        }
    }

    #[tokio::test]
    async fn required_blocks_backstop_a_required_block_reaches_the_engine_which_condemns_it() {
        // The backstop: with `precheck` and `import` blind (the link's set empty) the block is sent
        // on and the engine's verdict is `INVALID`; the driver caches the hash and penalises the
        // peer once, so the same block from another peer is not sent again. Production does not
        // reach it: `precheck` refuses the block first.
        for source in SOURCES {
            let (canonical, block, wanted) = live_block();
            let td = total_difficulty(&canonical) + block.difficulty;
            let message = format!("block 4 must have hash {wanted}, got {}", block.hash());

            // The engine that accepts it is the proof that the driver did not look at the set.
            {
                let client = TestFullBlockClient::default();
                let (mut driver, recorded, mut outcomes) =
                    driver(&canonical, &client, B256Set::default());
                require_in_the_consensus_only(&mut driver, source, &[(4, wanted)]);
                deliver(&mut driver, announce(PeerId::random(), &block, td)).await;
                assert_eq!(recorded.lock().unwrap().payloads, [block.hash()], "{source:?}");
                assert!(driver.live.invalid().is_empty(), "{source:?}");
                assert_matches!(
                        outcomes.try_recv().unwrap().result,
                        Ok(BlockValidation::ValidBlock { .. }),
                        "{source:?}",
                    );
            }

            // The engine's verdict, as the real engine words it.
            let client = TestFullBlockClient::default();
            let (mut driver, _recorded, mut outcomes) =
                driver(&canonical, &client, B256Set::default());
            let (engine, attempts) =
                scripted_engine(PayloadStatusEnum::Invalid { validation_error: message.clone() });
            driver.engine = engine;
            require_in_the_consensus_only(&mut driver, source, &[(4, wanted)]);
            let peer = PeerId::random();
            deliver(&mut driver, announce(peer, &block, td)).await;
            assert!(driver.live.invalid().contains(&block.hash()), "{source:?}");
            let reason = format!("invalid block {}: {message}", block.hash());
            assert_eq!(penalties(&mut outcomes), [reason], "{source:?}");
            assert!(
                !driver.peer_state.is_peer_cooling(&peer),
                "{source:?}: no cooldown for a live block"
            );
            deliver(&mut driver, announce(PeerId::random(), &block, td)).await;
            let sent = attempts.load(Ordering::SeqCst);
            assert_eq!(sent, 1, "{source:?}: the cached hash was sent again");
            assert!(penalties(&mut outcomes).is_empty(), "{source:?}");
        }
    }

    // ---- a live block at N+k whose fetched ancestor at N is wrong ----

    /// A side chain of 405 blocks that forks off a 70-block local chain below its head, announced
    /// by its tip: the ancestors are fetched and connected oldest first.
    fn side_chain_announcement(
    ) -> (Vec<SealedHeader>, Vec<SealedHeader>, TestFullBlockClient, U256) {
        let canonical = valid_chain(None, 70, STEADY_BLOCK_TIME, 0);
        let side = valid_chain(Some(&canonical[64]), 405, FAST_BLOCK_TIME, 1);
        let client = TestFullBlockClient::default();
        for header in &side {
            client.insert(header.clone(), BlockBody::default());
        }
        let td = total_difficulty(&canonical[..=64]) + total_difficulty(&side);
        (canonical, side, client, td)
    }

    async fn ancestor_against(source: Source) {
        let (canonical, side, client, td) = side_chain_announcement();
        let (mut driver, recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let wrong = B256::repeat_byte(0xaa);
        require(&mut driver, source, &[(side[100].number, wrong)]);
        let probe = Arc::new(CheckProbe::default());
        driver.probe = probe.clone();
        let (peer, tip) = (PeerId::random(), side.last().unwrap());

        deliver(&mut driver, announce(peer, tip, td)).await;

        // The ancestors below the block are connected and the last of them named, the block is
        // refused and cached, its descendants (the tip) are not named, and the peer is penalised
        // once for it.
        assert_eq!(recorded.lock().unwrap().payloads, hashes(&side[..100]), "{source:?}");
        assert_eq!(heads(&recorded), [side[99].hash()], "{source:?}");
        assert!(driver.live.invalid().contains(&side[100].hash()), "{source:?}");
        assert!(!driver.live.invalid().contains(&side[99].hash()));
        assert!(!driver.live.invalid().contains(&tip.hash()));
        assert_eq!(
            penalties(&mut outcomes),
            [format!(
                "invalid block {}: block {} is not the block required there ({wrong})",
                side[100].hash(),
                side[100].number
            )],
            "{source:?}"
        );
        assert!(probe.reported.lock().unwrap().is_empty());
        assert!(!driver.peer_state.is_peer_cooling(&peer));
    }

    #[tokio::test]
    async fn required_blocks_a_fetched_ancestor_at_a_required_number_is_refused_by_the_driver() {
        // `import_connected` / `check_required`, every source, with the rules of the ancestor fetch
        // the driver builds (the consensus without its required blocks): the batch is accepted by
        // Reth's `validate_header_range` and the driver judges the block, caching it and penalising
        // the peer once.
        for source in SOURCES {
            ancestor_against(source).await;
        }
    }

    #[test]
    fn required_blocks_the_window_rules_do_not_apply_them() {
        // `WindowRules`, the rules the ancestor fetch validates with (`Driver::rules_of`), pass a
        // header at a required number with another hash, singly and as a range, for every source;
        // the consensus itself refuses it, and the gate on the number still holds.
        let chain = valid_chain(None, 8, STEADY_BLOCK_TIME, 0);
        let sibling = valid_chain(Some(&chain[3]), 1, STEADY_BLOCK_TIME, 9).remove(0);
        assert_eq!(sibling.number, chain[4].number);
        for source in SOURCES {
            let consensus = source.consensus(&[(chain[4].number, chain[4].hash())]);
            let (_, download) = Driver::<TestFactory, TestFullBlockClient>::rules_of(&consensus);
            let rules = WindowRules { inner: download, head: 4 };

            rules.validate_header(&sibling).unwrap();
            rules.validate_header_range(&[chain[3].clone(), sibling.clone()]).unwrap();
            assert!(consensus.validate_header(&sibling).is_err(), "{source:?}");
            let beyond = Header { number: 4 + MAX_ANCESTORS + 2, ..sibling.clone_header() };
            let far = SealedHeader::seal_slow(beyond);
            assert!(rules.validate_header(&far).is_err(), "{source:?}");
        }
    }

    #[tokio::test]
    async fn required_blocks_the_driver_holds_the_set_of_its_consensus() {
        // The driver's set is the consensus's, not a second copy: `spawn_with` refuses a link made
        // over another set (`attach`), for every source, and a consensus that requires nothing
        // gives a driver that requires nothing.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        for source in SOURCES {
            let consensus = source.consensus(&[(2, B256::repeat_byte(0xaa))]);
            let client = TestFullBlockClient::default();
            let (driver, ..) = driver_over_with(
                consensus.clone(),
                &canonical,
                u64::MAX,
                client,
                B256Set::default(),
                B256Set::default(),
            );
            assert_eq!(driver.required(), *consensus.required_blocks(), "{source:?}");
            assert_eq!(driver.consensus.required_blocks(), consensus.required_blocks());
            let (factory, _store) = test_store();
            let link = pair(consensus.required_blocks().clone()).0;
            attach(&link, &consensus, &factory).unwrap();
            let other = pair(RequiredBlocks::none()).0;
            assert!(attach(&other, &consensus, &factory).is_err(), "{source:?}");
        }
        let (driver, ..) = driver(&canonical, &TestFullBlockClient::default(), B256Set::default());
        assert!(driver.required().is_empty());
    }

    #[test]
    fn a_link_with_other_required_blocks_or_a_second_local_chain_is_refused() {
        let (factory, _store) = test_store();
        let consensus = SOURCES[0].consensus(&[(2, B256::repeat_byte(0xaa))]);
        // A link made over another set is refused, and nothing is registered in it.
        let other = pair(RequiredBlocks::none()).0;
        assert!(attach(&other, &consensus, &factory).is_err());
        assert!(other.backfill_end().local_chain().is_none());
        // A matching link takes the local chain, once.
        let link = pair(consensus.required_blocks().clone()).0;
        attach(&link, &consensus, &factory).unwrap();
        assert!(link.backfill_end().local_chain().is_some());
        assert!(attach(&link, &consensus, &factory).is_err());
    }

    #[tokio::test]
    async fn a_far_tip_is_not_named_when_the_link_holds_another_chunk() {
        // Nothing offers into an occupied slot in practice; if it happened, the offer is refused and
        // the far tip is not named: nothing is cooled, the held chunk is dropped as an orphan on the
        // next tick, and the claim is resolved again. The resolution runs on the blocking pool: no
        // paused clock.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let other = valid_chain(Some(&canonical[2]), 6, STEADY_BLOCK_TIME, 4);
        let tip = far.last().unwrap();
        let (mut driver, recorded, _client) = far_driver(&canonical, &[&canonical, &far], 3);
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        let peer = PeerId::random();
        driver.peer_state.peers_mut().insert(peer, PeerHead { td, hash: tip.hash() });
        driver.start_resolution(SyncRequest { peer, hash: tip.hash(), td });
        let resolved = driver.sync.next_resolved().await.unwrap();
        assert!(resolved.chunk().is_some());

        let base = crate::link::ChunkBase {
            number: 2,
            hash: canonical[2].hash(),
            td: total_difficulty(&canonical),
        };
        let other_tip = other.last().unwrap().hash();
        driver.link.offer_chunk(Chunk::new(base, other).unwrap()).unwrap();
        driver.on_resolved(resolved).await;

        assert!(heads(&recorded).is_empty());
        assert_eq!(*driver.sync.sync_target(), None);
        assert_eq!(driver.link.chunk_tip(), Some(other_tip));
        assert!(!driver.peer_state.is_peer_cooling(&peer));
        assert!(!driver.sync.unavailable().contains_key(&tip.hash()));
        // The next tick drops the orphan and the claim is resolved again.
        driver.on_tick().await;
        driver.settle().await;
        assert_eq!(heads(&recorded), [tip.hash()]);
    }

    // ---- a block with an uncle at N whose hash is not the required one ----

    async fn uncle_against(source: Source) {
        // Canonical blocks 0 to 9, block 5 on block 4 with an uncle at number 4 (a sibling of
        // block 4): the uncle is not the block required at 4, which is canonical block 4.
        let (canonical, genuine) = side_block_with_uncle();
        assert_eq!(genuine.header.number, 5);
        let uncle_number = genuine.body.ommers[0].number;
        assert_eq!(uncle_number, 4);
        assert_ne!(genuine.body.ommers[0].hash_slow(), canonical[4].hash());
        let td = total_difficulty(&canonical[..5]) + genuine.header.difficulty;
        let hash = genuine.header.hash_slow();

        {
            let client = TestFullBlockClient::default();
            let (mut driver, recorded, mut outcomes) =
                driver(&canonical, &client, B256Set::default());
            require(&mut driver, source, &[(uncle_number, canonical[4].hash())]);
            deliver(&mut driver, announce_block(PeerId::random(), &genuine, td)).await;
            // The block is imported: the requirement is about the block at its number, not
            // about the uncles it carries.
            assert_eq!(recorded.lock().unwrap().payloads, [hash]);
            assert!(driver.live.invalid().is_empty());
            assert_matches!(
                outcomes.try_recv().unwrap().result,
                Ok(BlockValidation::ValidBlock { .. })
            );
        }

        // Control: the same block is refused when it is its own number that is required.
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        require(&mut driver, source, &[(5, B256::repeat_byte(0xaa))]);
        deliver(&mut driver, announce_block(PeerId::random(), &genuine, td)).await;
        assert!(recorded.lock().unwrap().payloads.is_empty());
        assert!(driver.live.invalid().contains(&hash));
    }

    #[tokio::test]
    async fn required_blocks_a_required_block_is_not_checked_on_uncles() {
        // Every source: `check_required` looks at the block only; the consensus rule
        // skips uncle headers too (`EtcConsensus::validate_block_post_execution`).
        for source in SOURCES {
            uncle_against(source).await;
        }
    }

    // ---- the local database holds another block at N ----

    #[test]
    fn required_blocks_the_audit_reports_lowest_first_up_to_the_head_and_writes_nothing() {
        // `audit_local_chain`, every source: every required number up to the best block (the head
        // included) with another hash is reported, lowest first, block 0 included; a matching
        // block, a number above the head and a number the database has no block at are not.
        let canonical = valid_chain(None, 6, STEADY_BLOCK_TIME, 0);
        let (factory, _store) = test_store();
        insert_canonical(&factory, &canonical);
        let wrong = B256::repeat_byte(0xaa);
        let required = requiring(&[
            (0, wrong),
            (2, canonical[2].hash()),
            (3, wrong),
            (5, wrong),
            (6, wrong),
        ]);
        let writer = factory.provider_rw().unwrap();
        writer.save_stage_checkpoint(StageId::Finish, StageCheckpoint::new(5)).unwrap();
        writer.commit().unwrap();
        let before = factory.provider().unwrap().best_block_number().unwrap();
        assert_eq!(before, 5);

        assert_eq!(
            audit_local_chain(&factory, &required).unwrap(),
            [
                LocalMismatch { number: 0, required: wrong, found: canonical[0].hash() },
                LocalMismatch { number: 3, required: wrong, found: canonical[3].hash() },
                LocalMismatch { number: 5, required: wrong, found: canonical[5].hash() },
            ]
        );
        assert_eq!(factory.provider().unwrap().best_block_number().unwrap(), before);
        // Nothing is required: nothing is looked at.
        assert!(audit_local_chain(&factory, &RequiredBlocks::none()).unwrap().is_empty());
    }

    #[test]
    fn required_blocks_the_audit_reads_the_whole_set() {
        // Every source: the database's block 3 is not the required one, whoever requires it.
        let canonical = valid_chain(None, 6, STEADY_BLOCK_TIME, 0);
        let (factory, _store) = test_store();
        insert_canonical(&factory, &canonical);
        let wrong = B256::repeat_byte(0xaa);
        let writer = factory.provider_rw().unwrap();
        writer.save_stage_checkpoint(StageId::Finish, StageCheckpoint::new(5)).unwrap();
        writer.commit().unwrap();
        for source in SOURCES {
            let required = source.require(&[(3, wrong)]);
            assert_eq!(
                audit_local_chain(&factory, &required).unwrap(),
                [LocalMismatch { number: 3, required: wrong, found: canonical[3].hash() }],
                "{source:?}"
            );
            let agreeing = source.require(&[(3, canonical[3].hash())]);
            assert!(audit_local_chain(&factory, &agreeing).unwrap().is_empty(), "{source:?}");
        }
    }

    #[tokio::test]
    async fn required_blocks_required_block_verdict_reports_drops_and_cools() {
        // `VerdictKind::RequiredBlock`, every source: the backfill declined a chunk that holds an
        // excluded block, which is the peer's. The peer is reported, dropped as a source and cooled;
        // the claim and head cool; the target and chunk are given up; nothing is cached as invalid.
        // Not disconnected: the chunk is made of headers any peer may have served.
        let (mut driver, _recorded, far, peer) = syncing_to_a_far_head().await;
        let probe = Arc::new(CheckProbe::default());
        driver.probe = probe.clone();
        let (outcomes_tx, outcomes) = mpsc::channel(8);
        driver.events = outcomes_tx;
        let mut outcomes = Outcomes(outcomes);
        let tip = far.last().unwrap();

        driver
            .on_verdict(Verdict {
                target: tip.hash(),
                kind: VerdictKind::RequiredBlock { number: 5 },
            })
            .await;

        assert_eq!(*probe.reported.lock().unwrap(), [peer]);
        assert!(probe.disconnected.lock().unwrap().is_empty());
        assert!(!driver.peer_state.peers().contains_key(&peer));
        assert!(is_fresh(peer_cooldown_left(&driver, &peer), PEER_COOLDOWN));
        assert!(is_fresh(claim_cooldown(&driver, &tip.hash()), UNAVAILABLE_COOLDOWN));
        assert_eq!(*driver.sync.sync_target(), None);
        assert_eq!(driver.link.chunk_tip(), None);
        assert!(!driver.live.invalid().contains(&tip.hash()));
        assert!(penalties(&mut outcomes).is_empty());
    }

    #[tokio::test]
    async fn required_blocks_reconfirm_refuses_the_target_like_a_resolution_that_found_it() {
        // `reconfirm_target`, every source: a sync target that is not the block required at its
        // number is never sent. The target and its chunk are given up and the peer that gave it gets
        // the treatment of `ResolveOutcome::Excluded` (`refuse_excluded_claim`): reported, dropped,
        // cooled and disconnected, the claim and head cooling.
        for source in SOURCES {
            let (mut driver, recorded, far, peer) = syncing_to_a_far_head().await;
            let probe = Arc::new(CheckProbe::default());
            driver.probe = probe.clone();
            let target = driver.sync.sync_target().clone().unwrap();
            let sent = heads(&recorded).len();
            require(&mut driver, source, &[(target.head_number, B256::repeat_byte(0xaa))]);

            driver.on_tick().await;

            assert_eq!(*driver.sync.sync_target(), None, "{source:?}");
            assert_eq!(driver.link.chunk_tip(), None, "{source:?}");
            assert_eq!(heads(&recorded).len(), sent, "{source:?}: the target was sent again");
            let tip = far.last().unwrap();
            assert!(is_fresh(claim_cooldown(&driver, &tip.hash()), UNAVAILABLE_COOLDOWN));
            assert!(is_fresh(peer_cooldown_left(&driver, &peer), PEER_COOLDOWN), "{source:?}");
            assert!(
                !driver.peer_state.peers().contains_key(&peer),
                "{source:?}: the peer is still a source"
            );
            assert_eq!(*probe.reported.lock().unwrap(), [peer], "{source:?}");
            assert_eq!(*probe.disconnected.lock().unwrap(), [peer], "{source:?}");
            assert!(!driver.live.invalid().contains(&tip.hash()));
        }
    }
    // ---- peers: session start, eligibility, no answer ----

    #[tokio::test]
    async fn required_blocks_every_source_makes_the_driver_ask_a_peer() {
        // Every source: a peer that connects is asked for its header at the
        // required number (the one request by number), and one that shows another block is
        // reported, dropped as a source, cooled, disconnected, and its chain never named.
        for source in SOURCES {
            let (mut driver, recorded, probe, _canonical, far, td) =
                checked_driver(RequiredBlocks::none());
            let tip = far.last().unwrap();
            require(&mut driver, source, &[(far[5].number, B256::repeat_byte(0xaa))]);
            let peer = PeerId::random();
            probe.answer(peer, far[5].number, Ok(far[5].clone_header()));

            driver.on_peer_event(session(peer, tip, Some(td))).await;
            driver.settle().await;

            assert_eq!(*probe.asked.lock().unwrap(), [(peer, far[5].number)], "{source:?}");
            assert_eq!(*probe.reported.lock().unwrap(), [peer], "{source:?}");
            assert_eq!(*probe.disconnected.lock().unwrap(), [peer], "{source:?}");
            assert!(!driver.peer_state.peers().contains_key(&peer), "{source:?}");
            assert!(driver.peer_state.is_peer_cooling(&peer), "{source:?}");
            assert!(heads(&recorded).is_empty(), "{source:?}: the chain was named");
            assert!(driver.live.invalid().is_empty(), "{source:?}");
        }
    }
    #[tokio::test]
    async fn required_blocks_check_faults_map_to_a_verdict_a_malformed_answer_or_none() {
        // `check_required_blocks`: one request, for the block owed. The required header is shown;
        // another hash is a `Mismatch` and an answer no honest peer gives is `Malformed` (both
        // verdicts); no answer, a timeout, no header (the peer may be behind) or a number out of
        // range is `Unanswered` (no verdict).
        let chain = valid_chain(None, 6, STEADY_BLOCK_TIME, 0);
        let owed = BlockNumHash::new(chain[3].number, chain[3].hash());
        let peer = PeerId::random();
        let run = |answer: Option<Result<Header, chain::ProbeFault>>| {
            let probe = Arc::new(CheckProbe::default());
            if let Some(answer) = answer {
                probe.answer(peer, owed.number, answer);
            }
            let asked = probe.clone();
            async move {
                let checked = check_required_blocks(probe, peer, owed).await;
                // One request, for the number owed, whatever the answer.
                assert_eq!(*asked.asked.lock().unwrap(), [(peer, owed.number)]);
                checked
            }
        };

        let shown = run(Some(Ok(chain[3].clone_header()))).await;
        assert_eq!((shown.shown(), shown.fault()), (Some(3), None));

        let other = valid_chain(None, 6, STEADY_BLOCK_TIME, 9);
        let found = other[3].hash();
        let mismatch = run(Some(Ok(other[3].clone_header()))).await;
        assert_eq!(mismatch.shown(), None);
        assert_eq!(
            mismatch.fault(),
            Some(CheckFault::Mismatch { number: 3, required: chain[3].hash(), found })
        );

        let malformed = run(Some(Err(chain::ProbeFault::Malformed(
            "the header served is not the one asked for",
        ))))
        .await;
        assert_eq!(malformed.shown(), None);
        assert_eq!(
            malformed.fault(),
            Some(CheckFault::Malformed("the header served is not the one asked for"))
        );

        for fault in [
            chain::ProbeFault::Unavailable,
            chain::ProbeFault::NoAnswer,
            chain::ProbeFault::OutOfRange,
        ] {
            let unanswered = run(Some(Err(fault.clone()))).await;
            assert_eq!(unanswered.shown(), None, "{fault:?}");
            assert_eq!(unanswered.fault(), Some(CheckFault::Unanswered), "{fault:?}");
        }
        // Nothing scripted at all: the probe answers nothing, which is no verdict either.
        let silent = run(None).await;
        assert_eq!(silent.shown(), None);
        assert_eq!(silent.fault(), Some(CheckFault::Unanswered));
    }

    /// A far-head driver with a peer that has a sync target (the chunk's), required blocks set
    /// afterwards, and the peer's check state as `on_checked` expects it.
    async fn checked_syncing_driver() -> (
        Driver<TestFactory, RecordingClient>,
        Arc<CheckProbe>,
        Vec<SealedHeader>,
        PeerId,
    ) {
        let (mut driver, _recorded, far, peer) = syncing_to_a_far_head().await;
        let probe = Arc::new(CheckProbe::default());
        driver.probe = probe.clone();
        driver.link.replace_required(requiring(&[(5, B256::repeat_byte(0xaa))]));
        let state = PeerChecks { generation: 1, in_flight: true, ..Default::default() };
        driver.peer_state.peer_checks_mut().insert(peer, state);
        (driver, probe, far, peer)
    }

    #[tokio::test]
    async fn required_blocks_a_mismatch_reports_drops_cools_and_gives_its_target_up() {
        // `on_checked`, every source: a header with another hash at a required number: the peer is
        // reported, dropped as a source, cooled and disconnected (`UselessPeer`: its own answer to a
        // request aimed at it is the proof), and the sync target it gave is given up with its chunk
        // and its claim and head cooled. Nothing is cached as invalid.
        let (mut driver, probe, far, peer) = checked_syncing_driver().await;
        let tip = far.last().unwrap();
        let fault = CheckFault::Mismatch {
            number: 5,
            required: B256::repeat_byte(0xaa),
            found: B256::repeat_byte(0xbb),
        };

        driver
            .on_checked(Checked { peer, generation: 1, outcome: Err(fault) })
            .await;

        assert_eq!(*probe.reported.lock().unwrap(), [peer]);
        assert_eq!(*probe.disconnected.lock().unwrap(), [peer]);
        assert!(!driver.peer_state.peers().contains_key(&peer));
        assert!(is_fresh(peer_cooldown_left(&driver, &peer), PEER_COOLDOWN));
        assert_eq!(*driver.sync.sync_target(), None);
        assert_eq!(driver.link.chunk_tip(), None);
        assert!(is_fresh(claim_cooldown(&driver, &tip.hash()), UNAVAILABLE_COOLDOWN));
        assert!(!driver.live.invalid().contains(&tip.hash()));
    }

    #[tokio::test]
    async fn required_blocks_a_malformed_answer_is_a_verdict_like_a_mismatch() {
        // An answer no honest peer gives is handled as a mismatch (reported, dropped,
        // cooled, disconnected, target given up). Here the peer has no target, so no claim cools.
        let (mut driver, _recorded, _far, peer) = syncing_to_a_far_head().await;
        let probe = Arc::new(CheckProbe::default());
        driver.probe = probe.clone();
        *driver.sync.sync_target_mut() = None;
        driver.link.drop_chunk();
        driver.link.replace_required(requiring(&[(5, B256::repeat_byte(0xaa))]));
        let state = PeerChecks { generation: 1, in_flight: true, ..Default::default() };
        driver.peer_state.peer_checks_mut().insert(peer, state);
        let fault = CheckFault::Malformed("the header served is not the one asked for");

        driver
            .on_checked(Checked { peer, generation: 1, outcome: Err(fault) })
            .await;

        assert_eq!(*probe.reported.lock().unwrap(), [peer]);
        assert_eq!(*probe.disconnected.lock().unwrap(), [peer]);
        assert!(!driver.peer_state.peers().contains_key(&peer));
        assert!(is_fresh(peer_cooldown_left(&driver, &peer), PEER_COOLDOWN));
        assert!(driver.sync.unavailable().is_empty());
    }

    #[tokio::test]
    async fn required_blocks_no_answer_is_retried_after_30_seconds_three_times_then_600() {
        // `on_checked`: a peer that did not answer is no verdict. It stays a source
        // that is not eligible, is asked again after CHECK_RETRY for the first CHECK_QUICK_TRIES
        // tries and after CHECK_SLOW_RETRY from then on; nothing is reported, dropped or cooled.
        let (mut driver, probe, _far, peer) = checked_syncing_driver().await;
        for (tries, wait) in [
            (1, CHECK_RETRY),
            (CHECK_QUICK_TRIES, CHECK_RETRY),
            (CHECK_QUICK_TRIES + 1, CHECK_SLOW_RETRY),
            (CHECK_QUICK_TRIES + 5, CHECK_SLOW_RETRY),
        ] {
            let state = driver.peer_state.peer_checks_mut().get_mut(&peer).unwrap();
            state.tries = tries;
            state.in_flight = true;
            state.retry_at = None;
            let start = Instant::now();

            driver
                .on_checked(Checked {
                    peer,
                    generation: 1,
                    outcome: Err(CheckFault::Unanswered),
                })
                .await;

            let state = driver.peer_state.peer_checks().get(&peer).unwrap();
            assert!(!state.in_flight, "tries {tries}");
            let retry_at = state.retry_at.expect("a retry time");
            assert!(retry_at >= start + wait && retry_at <= start + wait + Duration::from_secs(5));
            assert!(
                driver.peer_state.peers().contains_key(&peer)
                    && !driver.peer_state.is_peer_cooling(&peer)
            );
            assert!(probe.reported.lock().unwrap().is_empty());
            assert!(probe.disconnected.lock().unwrap().is_empty(), "tries {tries}");
        }
    }

    #[tokio::test]
    async fn required_blocks_a_peer_that_failed_the_check_is_disconnected() {
        // A peer whose check found another block at a required number is disconnected
        // (`UselessPeer`), as well as reported, dropped as a source and cooled. A block it had
        // announced before the session closed is still judged on its merits (the live path checks
        // the block, not the peer) and its head claim is not recorded.
        let (canonical, block, _wanted) = live_block();
        let td = total_difficulty(&canonical) + block.difficulty;
        let client = TestFullBlockClient::default();
        let (mut driver, recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let probe = Arc::new(CheckProbe::default());
        driver.probe = probe.clone();
        let peer = PeerId::random();
        driver.link.replace_required(requiring(&[(2, canonical[2].hash())]));
        let state = PeerChecks { generation: 1, in_flight: true, ..Default::default() };
        driver.peer_state.peer_checks_mut().insert(peer, state);
        let fault = CheckFault::Mismatch {
            number: 2,
            required: canonical[2].hash(),
            found: B256::repeat_byte(0xbb),
        };

        driver
            .on_checked(Checked { peer, generation: 1, outcome: Err(fault) })
            .await;

        assert_eq!(*probe.disconnected.lock().unwrap(), [peer]);
        assert_eq!(*probe.reported.lock().unwrap(), [peer]);
        assert!(!driver.peer_state.peers().contains_key(&peer));
        deliver(&mut driver, announce(peer, &block, td)).await;
        assert_eq!(recorded.lock().unwrap().payloads, [block.hash()]);
        assert!(!driver.peer_state.peers().contains_key(&peer));
    }
    // ---- required number 0 ----

    #[tokio::test]
    async fn required_blocks_block_zero_is_asked_of_every_peer_and_audited() {
        // Every source: a required block at number 0 is a pair like any other: every peer is asked
        // for its header at 0 (the highest, here the only, block it owes) and the audit compares it
        // with the database's block 0. Block 0 is never in a chunk or a live block, so nothing else
        // looks at it.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        let (mut driver, _recorded, client) = far_driver(&canonical, &[&canonical, &far], 3);
        let probe = Arc::new(CheckProbe::over(&client));
        driver.probe = probe.clone();
        let genesis = canonical[0].clone();
        driver.link.replace_required(requiring(&[(0, genesis.hash())]));
        let peer = PeerId::random();
        probe.answer(peer, 0, Ok(genesis.clone_header()));

        driver.on_peer_event(session(peer, far.last().unwrap(), Some(td))).await;
        driver.settle().await;

        assert_eq!(*probe.asked.lock().unwrap(), [(peer, 0)]);
        assert!(driver.needed_checks(&peer).is_none());
        driver.peer_state.peer_numbers_mut().insert(peer, 0);
        assert!(driver.needed_checks(&peer).is_none());
        let wrong = B256::repeat_byte(0xaa);
        assert_eq!(
            audit_local_chain(&driver.provider, &requiring(&[(0, wrong)])).unwrap(),
            [LocalMismatch { number: 0, required: wrong, found: genesis.hash() }]
        );
        assert!(audit_local_chain(&driver.provider, &requiring(&[(0, genesis.hash())]))
            .unwrap()
            .is_empty());
        // A new peer's check, with the head number known to be 0, still asks for block 0.
        let late = PeerId::random();
        driver.peer_state.peer_numbers_mut().insert(late, 0);
        assert_eq!(driver.needed_checks(&late), Some(BlockNumHash::new(0, genesis.hash())));
    }

    // ---- a near claimed head at N with the wrong hash, and a near walk ----

    /// What a peer's claim of a near head at a required number with another hash leaves behind.
    #[derive(Debug, PartialEq)]
    struct NearLeft {
        peer_is_source: bool,
        peer_cooling: bool,
        claim_cooling: bool,
        cached_invalid: bool,
        penalties: Vec<String>,
        reported: usize,
        disconnected: usize,
        named: usize,
    }

    /// A peer connects claiming `block`, a child of the local head (number 4) that the node does
    /// not have, whose parent is known: the head is resolved without a walk. `source` requires
    /// the number 4 to be `wanted`, which the peer shows when asked.
    async fn near_claim(source: Source) -> NearLeft {
        let (canonical, block, wanted) = live_block();
        let wanted_header = valid_chain(Some(&canonical[3]), 1, STEADY_BLOCK_TIME, 5).remove(0);
        assert_eq!(wanted_header.hash(), wanted);
        let td = total_difficulty(&canonical) + block.difficulty;
        let client = TestFullBlockClient::default();
        client.insert(block.clone(), BlockBody::default());
        let (mut driver, recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let probe = Arc::new(CheckProbe::default());
        driver.probe = probe.clone();
        require(&mut driver, source, &[(4, wanted)]);
        let peer = PeerId::random();
        probe.answer(peer, 4, Ok(wanted_header.clone_header()));

        driver.on_peer_event(session(peer, &block, Some(td))).await;
        driver.settle().await;

        NearLeft {
            peer_is_source: driver.peer_state.peers().contains_key(&peer),
            peer_cooling: is_fresh(peer_cooldown_left(&driver, &peer), PEER_COOLDOWN),
            claim_cooling: is_fresh(claim_cooldown(&driver, &block.hash()), UNAVAILABLE_COOLDOWN),
            cached_invalid: driver.live.invalid().contains(&block.hash()),
            penalties: penalties(&mut outcomes),
            reported: probe.reported.lock().unwrap().len(),
            disconnected: probe.disconnected.lock().unwrap().len(),
            named: heads(&recorded).len(),
        }
    }

    /// The near claim of an excluded head, whichever source required it.
    fn near_excluded() -> NearLeft {
        NearLeft {
            peer_is_source: false,
            peer_cooling: true,
            claim_cooling: true,
            cached_invalid: false,
            penalties: vec![],
            reported: 1,
            disconnected: 1,
            named: 0,
        }
    }

    #[tokio::test]
    async fn required_blocks_a_near_claimed_head_at_a_required_number_is_excluded_early() {
        // `resolve_sync`, every source, and the early check against the consensus backstop: the head
        // is compared with the required block before it is validated, so `Excluded` comes first:
        // reported, dropped, cooled and disconnected, the claim cools; nothing is cached as
        // invalid. The consensus rule behind it (`HeadInvalid`) is not reached.
        for source in SOURCES {
            assert_eq!(near_claim(source).await, near_excluded(), "{source:?}");
        }
    }

    #[tokio::test]
    async fn required_blocks_a_near_walk_holding_a_required_block_ends_before_the_seals() {
        // Every source: the walk of a near head (a deep fork) ends at the header at the required
        // number (`Far::Excluded`, with the required hash and the one found), before any seal. The
        // control is the same walk with the required block on the chain's own block.
        let canonical = valid_chain(None, 10, STEADY_BLOCK_TIME, 0);
        let fork = valid_chain(Some(&canonical[2]), 12, FAST_BLOCK_TIME, 1);
        let wrong = B256::repeat_byte(0xaa);
        for source in SOURCES {
            for (hash, excluded) in [(wrong, true), (fork[3].hash(), false)] {
                let (mut driver, ..) = far_driver(&canonical, &[&canonical[..=2], &fork], 20);
                require(&mut driver, source, &[(fork[3].number, hash)]);
                let local = driver.local_head().unwrap();

                let near = chain::resolve_near(
                    &driver.resolver(),
                    &local,
                    fork.last().unwrap(),
                    None,
                    10,
                )
                .await;

                if excluded {
                    match near {
                        Far::Excluded { number, required, found, .. } => {
                            assert_eq!(
                                (number, required, found),
                                (fork[3].number, wrong, fork[3].hash()),
                                "{source:?}"
                            );
                        }
                        other => panic!("{source:?}: {other:?}"),
                    }
                } else {
                    assert_matches!(near, Far::Proven { .. }, "{source:?}: {near:?}");
                }
            }
        }
    }
    /// A far claim whose first chunk (5 headers) ends at `other[4]`'s number, required (sources B
    /// and C): the claimant is asked for its header at that number, the chunk's target, and it is
    /// not the required one.
    async fn chunk_target_against(source: Source) {
        let mut claim = FarClaim::new();
        claim.driver.sync.set_chunk(5);
        let mut claim = claim.requiring(source, 4);
        let tip = claim.tip();
        let number = claim.other[4].number;

        claim.claims().await;

        // Refused as soon as the target's header is in hand: the one request by number is the probe
        // for the target, before the ancestor search, the walk or a seal. The header is the
        // claimant's own answer to a request aimed at it, so it is disconnected too.
        assert_eq!(claim.left(tip.hash()), excluded_left(true), "{source:?}");
        assert_eq!(requested_numbers(&claim.client), [number], "{source:?}");
    }

    #[tokio::test]
    async fn required_blocks_a_required_block_at_the_chunk_target_stops_the_search() {
        // `resolve_far`, step 3, every source: see `chunk_target_against`.
        for source in SOURCES {
            chunk_target_against(source).await;
        }
    }

    // ---- the operator's trusted peers as sync sources ---------------------------------------------

    /// The session event of `peer` whose network kind is `kind`: trusted for a peer of Reth's
    /// `--trusted-peers`.
    fn session_of_kind(
        peer: PeerId,
        head: &SealedHeader,
        td: Option<U256>,
        kind: reth_network_api::PeerKind,
    ) -> PeerEvent {
        let PeerEvent::SessionEstablished(mut info) = session(peer, head, td) else {
            unreachable!("a session event")
        };
        info.peer_kind = kind;
        PeerEvent::SessionEstablished(info)
    }

    #[tokio::test]
    async fn a_peer_is_trusted_for_the_session_the_network_says_so() {
        use reth_network_api::PeerKind;
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let head_td = total_difficulty(&canonical);
        let client = TestFullBlockClient::default();
        let (mut driver, _recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        let head = &canonical[2];
        let (trusted, basic, fixed) = (PeerId::random(), PeerId::random(), PeerId::random());

        let as_trusted = session_of_kind(trusted, head, Some(head_td), PeerKind::Trusted);
        driver.on_peer_event(as_trusted).await;
        driver.on_peer_event(session_of_kind(basic, head, Some(head_td), PeerKind::Basic)).await;
        driver.on_peer_event(session_of_kind(fixed, head, Some(head_td), PeerKind::Static)).await;
        assert!(driver.peer_state.is_trusted(&trusted));
        // Only a trusted peer is one: a static peer (added at run time) is not.
        assert!(!driver.peer_state.is_trusted(&basic));
        assert!(!driver.peer_state.is_trusted(&fixed));

        // The session's end forgets it, and a later session of another kind replaces it.
        driver.on_peer_event(PeerEvent::SessionClosed { peer_id: trusted, reason: None }).await;
        assert!(!driver.peer_state.is_trusted(&trusted));
        let again = session_of_kind(trusted, head, Some(head_td), PeerKind::Trusted);
        driver.on_peer_event(again).await;
        assert!(driver.peer_state.is_trusted(&trusted));
        driver.on_peer_event(session_of_kind(trusted, head, Some(head_td), PeerKind::Basic)).await;
        assert!(!driver.peer_state.is_trusted(&trusted));

        // A `NewBlock` or a claim from a peer never makes it trusted: it is the session's kind.
        driver.peer_state.peers_mut().insert(basic, PeerHead { td: head_td, hash: head.hash() });
        assert!(!driver.peer_state.is_trusted(&basic));
    }

    /// A node on three blocks, a far chain of eight on top, and the head claim of its first `n`
    /// blocks.
    struct Sources {
        driver: Driver<TestFactory, TestFullBlockClient>,
        far: Vec<SealedHeader>,
        canonical: Vec<SealedHeader>,
    }

    impl Sources {
        fn new() -> Self {
            let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
            let far = valid_chain(Some(&canonical[2]), 8, STEADY_BLOCK_TIME, 0);
            let client = TestFullBlockClient::default();
            let (driver, _recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
            Self { driver, far, canonical }
        }

        /// The claim of a peer whose head is the `n`th block of the far chain.
        fn claim(&self, n: usize) -> PeerHead {
            let td = total_difficulty(&self.canonical) + total_difficulty(&self.far[..n]);
            PeerHead { td, hash: self.far[n - 1].hash() }
        }

        /// Connects a peer claiming the head `n` of the far chain, trusted or not, without any
        /// resolution starting.
        fn connect(&mut self, n: usize, trusted: bool) -> PeerId {
            let peer = PeerId::random();
            let claim = self.claim(n);
            self.driver.peer_state.peers_mut().insert(peer, claim);
            if trusted {
                self.driver.peer_state.trusted_mut().insert(peer);
            }
            peer
        }

        fn target(&self) -> Option<PeerId> {
            self.driver.catch_up_target().unwrap().map(|(peer, _)| peer)
        }
    }

    #[tokio::test]
    async fn a_trusted_peer_is_preferred_as_a_sync_source_over_a_heavier_one() {
        let mut sources = Sources::new();
        let heavy = sources.connect(8, false);
        let other = sources.connect(6, false);
        // Without a trusted peer the best claim is picked, as before.
        assert_eq!(sources.target(), Some(heavy));

        // A trusted peer that claims less than the others, still more than the local head, is the
        // one picked.
        let trusted = sources.connect(3, true);
        assert_eq!(sources.target(), Some(trusted));
        // And among several, the best claim of them.
        let trusted_best = sources.connect(5, true);
        assert_eq!(sources.target(), Some(trusted_best));
        assert!(other != trusted_best);
    }

    #[tokio::test]
    async fn a_trusted_peer_that_is_not_eligible_changes_nothing() {
        // On cooldown, claiming a head the node holds, claiming a head nobody serves, or not more
        // work than the local head: the others are picked as if it were not trusted.
        let local_head = |sources: &Sources| PeerHead {
            td: total_difficulty(&sources.canonical),
            hash: sources.canonical[2].hash(),
        };
        for case in ["cooling", "held", "unavailable", "not heavier"] {
            let mut sources = Sources::new();
            let heavy = sources.connect(8, false);
            let trusted = sources.connect(3, true);
            match case {
                "cooling" => sources.driver.peer_state.cooldown_peer(trusted),
                "held" => {
                    let held = PeerHead {
                        td: sources.claim(8).td + U256::from(1),
                        hash: sources.canonical[2].hash(),
                    };
                    sources.driver.peer_state.peers_mut().insert(trusted, held);
                }
                "unavailable" => {
                    let hash = sources.claim(3).hash;
                    let until = Instant::now() + Duration::from_secs(60);
                    sources.driver.sync.unavailable_mut().insert(hash, until);
                }
                _ => {
                    let flat = local_head(&sources);
                    sources.driver.peer_state.peers_mut().insert(trusted, flat);
                }
            }
            assert_eq!(sources.target(), Some(heavy), "{case}");
        }
        // Nobody eligible: nothing, trusted or not.
        let mut sources = Sources::new();
        let trusted = sources.connect(3, true);
        sources.driver.peer_state.cooldown_peer(trusted);
        assert_eq!(sources.target(), None);
    }

    #[tokio::test]
    async fn a_random_pick_and_the_rotation_stay_among_the_trusted_peers() {
        let mut sources = Sources::new();
        let heavy = sources.connect(8, false);
        let (first, second) = (sources.connect(3, true), sources.connect(4, true));
        let others = [heavy, sources.connect(6, false)];
        *sources.driver.sync.random_next_mut() = true;

        // Whatever index the pick gives, the peer is a trusted one.
        for index in 0..4 {
            *sources.driver.sync.pick_mut() = Box::new(move |len| index % len + len * 7);
            let peer = sources.target().unwrap();
            assert!(peer == first || peer == second, "index {index}: not a trusted peer");
            assert!(!others.contains(&peer), "index {index}");
        }
        // The peer that gave the last chunk is avoided for another trusted one ...
        *sources.driver.sync.random_next_mut() = false;
        for (avoided, expected) in [(first, second), (second, first)] {
            *sources.driver.sync.avoid_mut() = Some(avoided);
            *sources.driver.sync.pick_mut() = Box::new(|_| 0);
            assert_eq!(sources.target(), Some(expected));
        }
        // ... and when it is the only trusted one eligible it is not avoided for an untrusted one.
        sources.driver.peer_state.cooldown_peer(second);
        *sources.driver.sync.avoid_mut() = Some(first);
        assert_eq!(sources.target(), Some(first));
        // Without a trusted peer the rotation is the one it was.
        sources.driver.peer_state.cooldown_peer(first);
        *sources.driver.sync.avoid_mut() = Some(heavy);
        assert_eq!(sources.target(), Some(others[1]));
    }

    // ---- the warning about an old checkpoint ---------------------------------------------------

    /// A consensus over Mordor's rules whose chain spec has `checkpoint`, held as a required block
    /// unless `disabled` (as `--etc.no-checkpoint` does), and nothing else required.
    fn consensus_with_checkpoint(
        checkpoint: Option<(u64, B256)>,
        disabled: bool,
    ) -> Arc<EtcConsensus<EtcChainSpec>> {
        let mut spec = (**etc_chainspec::MORDOR).clone();
        spec.params.required_block_hashes = Default::default();
        spec.params.checkpoint = checkpoint;
        spec.params.checkpoint_ladder = Vec::new();
        let required = RequiredBlocks::from_sources(&spec, disabled, []).unwrap().0;
        let policy = etc_consensus::SealCheckPolicy::Sampled {
            interval: u64::MAX,
            full_from: u64::MAX,
        };
        Arc::new(EtcConsensus::with_required(Arc::new(spec), required).with_seal_policy(policy))
    }

    #[tokio::test]
    async fn the_operator_is_warned_once_when_the_checkpoint_is_far_below_the_claimed_head() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let checkpoint = (1, canonical[1].hash());
        let client = TestFullBlockClient::default();
        let (mut driver, _recorded, _outcomes) = driver(&canonical, &client, B256Set::default());
        driver.use_consensus(consensus_with_checkpoint(Some(checkpoint), false));
        driver.stale.set_limits(10, 100);

        // At or within the distance: nothing. Past it: a notice naming both blocks, once.
        assert_eq!(driver.note_claimed_head(11), None);
        let notice = driver.note_claimed_head(12).expect("a warning");
        assert_eq!((notice.protected_to, notice.claimed, notice.distance()), (1, 12, 11));
        assert!(notice.message().contains("checkpoint is old"));
        assert_eq!(driver.note_claimed_head(12), None);
        assert_eq!(driver.note_claimed_head(100), None);
        // Again only when it is a step worse.
        assert_eq!(driver.note_claimed_head(111), None);
        assert_eq!(driver.note_claimed_head(112).map(|notice| notice.distance()), Some(111));
        assert_eq!(driver.stale.warned_at(), Some(111));
    }

    #[tokio::test]
    async fn no_warning_without_a_checkpoint_in_force() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let checkpoint = (1, canonical[1].hash());
        let client = TestFullBlockClient::default();
        // The operator disabled it, the chain has none, and a head within the distance of a
        // higher required block of the operator's.
        for (consensus, claimed) in [
            (consensus_with_checkpoint(Some(checkpoint), true), 1_000),
            (consensus_with_checkpoint(None, false), 1_000),
            (test_consensus(), 1_000),
        ] {
            let (mut driver, _recorded, _outcomes) =
                driver(&canonical, &client, B256Set::default());
            driver.use_consensus(consensus);
            driver.stale.set_limits(10, 100);
            assert_eq!(driver.note_claimed_head(claimed), None);
            assert_eq!(driver.stale.warned_at(), None);
        }
    }

    #[tokio::test]
    async fn a_claim_that_comes_to_a_target_feeds_the_warning_and_one_that_does_not_does_not() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let far = valid_chain(Some(&canonical[2]), 18, STEADY_BLOCK_TIME, 0);
        let tip = far.last().unwrap();
        let td = total_difficulty(&canonical) + total_difficulty(&far);
        let checkpoint = (1, canonical[1].hash());
        // A node whose checkpoint is block 1, and whose peer claims block 20 (the tip of `far`):
        // 19 blocks above it, while the distance is 5.
        let node = || {
            let (mut driver, recorded, client) = far_driver(&canonical, &[&canonical, &far], 3);
            driver.use_consensus(consensus_with_checkpoint(Some(checkpoint), false));
            driver.stale.set_limits(5, 100);
            recorded.lock().unwrap().syncing.insert(tip.hash());
            let peer = PeerId::random();
            let probe = Arc::new(CheckProbe::over(&client));
            probe.answer(peer, 1, Ok(canonical[1].clone_header()));
            driver.probe = probe;
            (driver, peer)
        };

        // A claim whose resolution ends otherwise than in a target says nothing about the network,
        // whatever head number the view holds for it: a claimant that misleads, a head nobody
        // serves, another header for the head, a resolution that was aborted.
        for outcome in [
            ResolveOutcome::Misleading("a header no honest peer sends"),
            ResolveOutcome::HeadUnavailable,
            ResolveOutcome::WrongHeader { got: B256::repeat_byte(1) },
            ResolveOutcome::Aborted,
        ] {
            let (mut driver, peer) = node();
            driver.view.update(|view| view.claim = Some((tip.hash(), tip.number)));
            let request = SyncRequest { peer, hash: tip.hash(), td };
            let resolved = Resolved { request, outcome, outweighed: None, dissent_failed: None };
            driver.on_resolved(resolved).await;
            assert_eq!(driver.stale.warned_at(), None);
        }

        // A claim that comes to a target does, with the number of the claimed head.
        let (mut driver, peer) = node();
        driver.on_peer_event(session(peer, tip, Some(td))).await;
        driver.settle().await;
        assert_eq!(driver.stale.warned_at(), Some(19));
    }

    // ---------------------------------------------------------------------------------------
    // The node's own blocks (`crate::local`): imported like a peer's, without peer bookkeeping.
    // ---------------------------------------------------------------------------------------

    /// A driver over `canonical` that takes the node's own blocks from the returned producer.
    fn local_driver(
        canonical: &[SealedHeader],
        invalid: B256Set,
    ) -> (TestDriver, crate::local::LocalBlocks) {
        let client = TestFullBlockClient::default();
        let (driver, recorded, outcomes) = driver(canonical, &client, invalid);
        let (blocks, input) = crate::local::pair(4);
        ((driver.with_local(input), recorded, outcomes), blocks)
    }

    /// `header` with an empty body, as the node seals it.
    fn own_block(header: &SealedHeader) -> SealedBlock<Block> {
        SealedBlock::seal_slow(Block { header: header.clone_header(), body: BlockBody::default() })
    }

    /// The announcements on the block import's queue, in order, as (kind, hash, total
    /// difficulty). An outcome there is a failure: the node's own block is never reported.
    fn announcements(outcomes: &mut Outcomes) -> Vec<(&'static str, B256, U256)> {
        let mut seen = Vec::new();
        while let Ok(event) = outcomes.0.try_recv() {
            let (kind, block) = match event {
                BlockImportEvent::Announcement(BlockValidation::ValidHeader { block }) => {
                    ("header", block)
                }
                BlockImportEvent::Announcement(BlockValidation::ValidBlock { block }) => {
                    ("block", block)
                }
                BlockImportEvent::Outcome(outcome) => {
                    panic!("an outcome for {} on the queue", outcome.peer)
                }
            };
            seen.push((kind, block.hash, block.block.td.to::<U256>()));
        }
        seen
    }

    /// The counts of a producer that saw only `f`'s.
    fn counts(f: impl FnOnce(&mut crate::local::LocalCounts)) -> crate::local::LocalCounts {
        let mut counts = crate::local::LocalCounts::default();
        f(&mut counts);
        counts
    }

    /// The streams `Driver::step` reads, kept open by the returned senders.
    fn open_inputs() -> (
        (mpsc::UnboundedSender<PeerEvent>, broadcast::Sender<EtcBlockAnnouncement>),
        PeerEventStream,
        broadcast::Receiver<EtcBlockAnnouncement>,
    ) {
        let (events_tx, events) = mpsc::unbounded_channel::<PeerEvent>();
        let (announced, announcements) = broadcast::channel::<EtcBlockAnnouncement>(8);
        let peer_events = PeerEventStream::new(UnboundedReceiverStream::new(events));
        ((events_tx, announced), peer_events, announcements)
    }

    #[tokio::test]
    async fn a_local_block_is_inserted_and_gets_its_td() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let child = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let ((mut driver, recorded, _outcomes), _blocks) =
            local_driver(&canonical, B256Set::default());

        driver.import_local(own_block(&child)).await;

        assert_eq!(recorded.lock().unwrap().payloads, [child.hash()]);
        let td = total_difficulty(&canonical) + child.difficulty;
        assert_eq!(driver.td.header_td(child.hash()).unwrap(), Some(td));
        assert!(driver.has_block(child.hash()).unwrap());
    }

    #[tokio::test]
    async fn a_local_block_dated_past_the_clock_drift_is_kept() {
        // Its parent dated at the drift's edge: a peer's block is skipped, the node's own is not,
        // by the driver nor by the engine's header rules.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let child = dated(&canonical[2], now() + 20, 0);
        let ((mut driver, recorded, _outcomes), _blocks) =
            local_driver(&canonical, B256Set::default());

        driver.import_local(own_block(&child)).await;

        assert_eq!(heads(&recorded), [child.hash()]);
        let checked = driver.consensus.validate_header(&child);
        assert!(!matches!(checked, Err(ConsensusError::TimestampIsInFuture { .. })), "{checked:?}");
    }

    #[tokio::test]
    async fn the_network_hears_the_node_caught_up_once_no_peer_claims_more() {
        // Reth takes no transaction gossip while it thinks the node syncs, which it does from boot
        // until a block becomes canonical: a node at its peers' head must not wait for a block.
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let td = total_difficulty(&canonical);
        let told = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let (driver, _recorded, _outcomes) =
            driver(&canonical, &TestFullBlockClient::default(), B256Set::default());
        let counter = told.clone();
        let mut driver = driver.with_caught_up(move || {
            counter.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        });
        let told = || told.load(std::sync::atomic::Ordering::Relaxed);

        let ahead = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let peer = PeerId::random();
        driver.on_peer_event(session(peer, &ahead, Some(td + ahead.difficulty))).await;
        assert_eq!(told(), 0, "told with a peer ahead");
        driver.on_peer_event(PeerEvent::SessionClosed { peer_id: peer, reason: None }).await;
        // A backfill run's head is not where the node will be.
        let run = driver.link.backfill_end().begin(PipelineTarget::Sync(B256::random()));
        driver.on_peer_event(session(PeerId::random(), &canonical[2], Some(td))).await;
        assert_eq!(told(), 0, "told during a backfill run");
        run.finish(None);
        driver.on_peer_event(session(PeerId::random(), &canonical[2], Some(td))).await;
        assert_eq!(told(), 1, "not told at the peers' head");
    }

    /// `header` paid to `beneficiary`.
    fn paid_to(header: &SealedHeader, beneficiary: Address) -> SealedHeader {
        SealedHeader::seal_slow(Header { beneficiary, ..header.clone_header() })
    }

    /// Four canonical blocks, the head paid to `head_to`, and a sibling of the head paid to
    /// `side_to` with its total difficulty and number.
    fn full_tie(
        head_to: Address,
        side_to: Address,
    ) -> (Vec<SealedHeader>, SealedHeader) {
        let mut canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        canonical[3] = paid_to(&canonical[3], head_to);
        let side = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 1).remove(0);
        let side = paid_to(&side, side_to);
        assert_eq!(side.difficulty, canonical[3].difficulty);
        (canonical, side)
    }

    /// [`local_driver`] whose local authors (etherbase, `--txpool.locals`) are `authors`.
    fn mining_driver(
        canonical: &[SealedHeader],
        authors: impl IntoIterator<Item = Address>,
    ) -> (TestDriver, crate::local::LocalBlocks) {
        let client = TestFullBlockClient::default();
        let (driver, recorded, outcomes) = driver(canonical, &client, B256Set::default());
        let (blocks, input) = crate::local::pair(4);
        ((driver.with_local(input.with_local_authors(authors)), recorded, outcomes), blocks)
    }

    const ETHERBASE: Address = Address::repeat_byte(0xe7);
    const OTHER: Address = Address::repeat_byte(0x07);

    #[tokio::test]
    async fn at_a_full_tie_the_etherbase_block_wins() {
        // The node's own block takes the head.
        let (canonical, side) = full_tie(OTHER, ETHERBASE);
        let ((mut driver, recorded, _outcomes), blocks) =
            mining_driver(&canonical, [ETHERBASE]);
        driver.import_local(own_block(&side)).await;
        assert_eq!(heads(&recorded), [side.hash()]);
        assert_eq!(blocks.stats(), counts(|c| c.head = 1));

        // So does a peer's block paid to the etherbase.
        let (canonical, side) = full_tie(OTHER, ETHERBASE);
        let ((mut driver, recorded, _outcomes), _blocks) =
            mining_driver(&canonical, [ETHERBASE]);
        let td = total_difficulty(&canonical);
        deliver(&mut driver, announce(PeerId::random(), &side, td)).await;
        assert_eq!(heads(&recorded), [side.hash()]);
    }

    #[tokio::test]
    async fn at_a_full_tie_between_other_authors_the_coin_decides() {
        for (coin, switched) in [(false, false), (true, true)] {
            let (canonical, side) = full_tie(OTHER, ETHERBASE);
            let ((mut driver, recorded, _outcomes), blocks) = mining_driver(&canonical, None);
            *driver.live.coin_mut() = Box::new(move || coin);
            driver.import_local(own_block(&side)).await;
            assert_eq!(recorded.lock().unwrap().payloads, [side.hash()]);
            let expected: &[B256] = if switched { &[side.hash()] } else { &[] };
            assert_eq!(heads(&recorded), expected, "coin {coin}");
            let side_or_head = counts(|c| if switched { c.head = 1 } else { c.side = 1 });
            assert_eq!(blocks.stats(), side_or_head, "coin {coin}");
        }
    }

    #[tokio::test]
    async fn at_a_full_tie_a_txpool_locals_author_counts_as_local() {
        const LOCAL: Address = Address::repeat_byte(0x10);
        // Its block wins whatever the coin says.
        let (canonical, side) = full_tie(OTHER, LOCAL);
        let ((mut driver, recorded, _outcomes), _blocks) =
            mining_driver(&canonical, [ETHERBASE, LOCAL]);
        let td = total_difficulty(&canonical);
        deliver(&mut driver, announce(PeerId::random(), &side, td)).await;
        assert_eq!(heads(&recorded), [side.hash()]);

        // And its head stays, whatever the coin says.
        let (canonical, side) = full_tie(LOCAL, OTHER);
        let ((mut driver, recorded, _outcomes), _blocks) =
            mining_driver(&canonical, [ETHERBASE, LOCAL]);
        *driver.live.coin_mut() = Box::new(|| true);
        deliver(&mut driver, announce(PeerId::random(), &side, td)).await;
        assert!(heads(&recorded).is_empty(), "a local author's head was replaced at a tie");
    }

    #[tokio::test]
    async fn a_deferred_block_that_won_a_tie_is_made_the_head() {
        let (canonical, side) = full_tie(OTHER, ETHERBASE);
        let ((mut driver, recorded, _outcomes), _blocks) =
            mining_driver(&canonical, [ETHERBASE]);
        let td = total_difficulty(&canonical);
        // The engine does not make it the head at once: it is deferred with its tie won.
        recorded.lock().unwrap().syncing.insert(side.hash());
        deliver(&mut driver, announce(PeerId::random(), &side, td)).await;
        assert_eq!(*driver.live.deferred(), Some((side.hash(), td, side.number)));

        recorded.lock().unwrap().syncing.clear();
        driver.reconsider_deferred().await;

        assert_eq!(*driver.live.deferred(), None);
        assert_eq!(heads(&recorded), [side.hash(), side.hash()]);
    }

    #[tokio::test]
    async fn a_deferred_tie_against_another_head_follows_the_tie_rule() {
        // Deferred while the head's total difficulty was unknown, it meets a local author's head.
        let (canonical, side) = full_tie(ETHERBASE, OTHER);
        let ((mut driver, recorded, _outcomes), _blocks) =
            mining_driver(&canonical, [ETHERBASE]);
        *driver.live.coin_mut() = Box::new(|| true);
        let td = total_difficulty(&canonical);
        let tie = (side.hash(), td, side.number);
        driver.live.defer(true, tie, (Some(OTHER), None));
        driver.reconsider_deferred().await;
        assert_eq!(*driver.live.deferred(), None);
        assert!(heads(&recorded).is_empty(), "a local author's head was replaced at a tie");

        // Against another author's head the coin decides, once: a retry does not toss it again.
        let (canonical, side) = full_tie(OTHER, OTHER);
        let ((mut driver, recorded, _outcomes), _blocks) = mining_driver(&canonical, None);
        let tosses = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = tosses.clone();
        *driver.live.coin_mut() = Box::new(move || {
            counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed) == 0
        });
        recorded.lock().unwrap().syncing.insert(side.hash());
        let tie = (side.hash(), td, side.number);
        driver.live.defer(true, tie, (Some(OTHER), None));
        driver.reconsider_deferred().await;
        driver.reconsider_deferred().await;
        assert_eq!(*driver.live.deferred(), Some(tie), "the won tie was tossed again");
        recorded.lock().unwrap().syncing.clear();
        driver.reconsider_deferred().await;
        assert_eq!(*driver.live.deferred(), None);
        assert_eq!(heads(&recorded).last(), Some(&side.hash()));
        assert_eq!(tosses.load(std::sync::atomic::Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn a_block_of_unknown_author_never_wins_a_full_tie() {
        let (canonical, side) = full_tie(OTHER, OTHER);
        let ((mut driver, recorded, _outcomes), _blocks) = mining_driver(&canonical, None);
        *driver.live.coin_mut() = Box::new(|| true);
        let tie = (side.hash(), total_difficulty(&canonical), side.number);

        assert!(!driver.offer_head(tie, None, false).await.unwrap());
        assert!(heads(&recorded).is_empty());
        // The same block with its author wins the coin.
        assert!(driver.offer_head(tie, Some(OTHER), false).await.unwrap());
        assert_eq!(heads(&recorded), [side.hash()]);
    }

    #[tokio::test]
    async fn at_a_full_tie_an_etherbase_incumbent_stays() {
        // Against a peer's block paid to another address.
        let (canonical, side) = full_tie(ETHERBASE, OTHER);
        let ((mut driver, recorded, _outcomes), blocks) =
            mining_driver(&canonical, [ETHERBASE]);
        let td = total_difficulty(&canonical);
        deliver(&mut driver, announce(PeerId::random(), &side, td)).await;
        assert_eq!(recorded.lock().unwrap().payloads, [side.hash()]);

        // And against another block of its own.
        let own = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 2).remove(0);
        let own = paid_to(&own, ETHERBASE);
        driver.import_local(own_block(&own)).await;
        assert_eq!(recorded.lock().unwrap().payloads, [side.hash(), own.hash()]);
        assert!(heads(&recorded).is_empty(), "the etherbase's head was replaced at a tie");
        assert_eq!(blocks.stats(), counts(|c| c.side = 1));
    }

    #[tokio::test]
    async fn a_local_block_becomes_head_only_when_better() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let ((mut driver, recorded, _outcomes), blocks) =
            local_driver(&canonical, B256Set::default());

        // A sibling of the head with the same work and number: the head stays.
        let sibling = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 1).remove(0);
        assert_eq!(sibling.difficulty, canonical[3].difficulty);
        driver.import_local(own_block(&sibling)).await;
        assert_eq!(recorded.lock().unwrap().payloads, [sibling.hash()]);
        assert!(heads(&recorded).is_empty(), "a block that is not better was named");
        assert_eq!(blocks.stats(), counts(|c| c.side = 1));

        // Its child outweighs the head and is named.
        let child = valid_chain(Some(&sibling), 1, STEADY_BLOCK_TIME, 0).remove(0);
        driver.import_local(own_block(&child)).await;
        assert_eq!(heads(&recorded), [child.hash()]);
        assert_eq!(
            blocks.stats(),
            counts(|c| {
                c.side = 1;
                c.head = 1;
            })
        );
    }

    #[tokio::test]
    async fn a_local_head_sends_valid_header_then_valid_block() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let child = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let ((mut driver, _recorded, mut outcomes), _blocks) =
            local_driver(&canonical, B256Set::default());

        driver.import_local(own_block(&child)).await;

        let td = total_difficulty(&canonical) + child.difficulty;
        assert_eq!(
            announcements(&mut outcomes),
            [("header", child.hash(), td), ("block", child.hash(), td)]
        );
    }

    #[tokio::test]
    async fn a_local_block_on_a_non_head_parent_is_a_side_block_and_is_announced() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let side = valid_chain(Some(&canonical[1]), 1, STEADY_BLOCK_TIME, 1).remove(0);
        let ((mut driver, recorded, mut outcomes), blocks) =
            local_driver(&canonical, B256Set::default());

        driver.import_local(own_block(&side)).await;

        assert_eq!(recorded.lock().unwrap().payloads, [side.hash()]);
        assert!(heads(&recorded).is_empty());
        let td = total_difficulty(&canonical[..2]) + side.difficulty;
        assert_eq!(
            announcements(&mut outcomes),
            [("header", side.hash(), td), ("block", side.hash(), td)]
        );
        assert_eq!(blocks.stats(), counts(|c| c.side = 1));
    }

    #[tokio::test]
    async fn a_local_block_the_engine_already_holds_is_dropped() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let ((mut driver, recorded, mut outcomes), blocks) =
            local_driver(&canonical, B256Set::default());

        driver.import_local(own_block(&canonical[2])).await;

        assert!(recorded.lock().unwrap().payloads.is_empty());
        assert!(announcements(&mut outcomes).is_empty());
        assert_eq!(blocks.stats(), counts(|c| c.already_held = 1));
    }

    #[tokio::test]
    async fn a_local_block_outside_the_window_is_decided_like_a_peer_block_without_peer_bookkeeping()
    {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let ((mut driver, recorded, mut outcomes), blocks) =
            local_driver(&canonical, B256Set::default());
        // A side parent the provider does not see but whose total difficulty is stored.
        let side_parent = B256::repeat_byte(0x55);
        driver.td.insert(side_parent, total_difficulty(&canonical)).unwrap();
        driver.live.record_inserted(side_parent);
        let block = SealedHeader::seal_slow(Header {
            parent_hash: side_parent,
            number: canonical[3].number + MAX_ANCESTORS + 2,
            difficulty: U256::from(1),
            ommers_hash: EMPTY_OMMER_ROOT_HASH,
            transactions_root: EMPTY_ROOT_HASH,
            ..Default::default()
        });

        driver.import_local(own_block(&block)).await;

        assert!(recorded.lock().unwrap().payloads.is_empty());
        assert!(!driver.live.invalid().contains(&block.hash()), "the window cached the hash");
        assert!(announcements(&mut outcomes).is_empty());
        assert!(driver.is_wanted(block.hash()).unwrap());
        assert_eq!(blocks.stats(), counts(|c| c.failed = 1));
    }

    #[tokio::test]
    async fn an_invalid_local_block_penalises_nobody_and_is_not_postponed() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let child = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 0).remove(0);

        // A verdict: the hash is remembered as invalid, as any block's would be.
        let ((mut driver, recorded, mut outcomes), blocks) =
            local_driver(&canonical, B256Set::from_iter([child.hash()]));
        driver.import_local(own_block(&child)).await;
        assert_eq!(recorded.lock().unwrap().payloads, [child.hash()]);
        assert!(driver.live.invalid().contains(&child.hash()));
        assert!(driver.live.postponed().is_empty());
        assert!(announcements(&mut outcomes).is_empty(), "somebody was reported");
        assert_eq!(blocks.stats(), counts(|c| c.failed = 1));

        // A transient answer would postpone a peer's block; the node's own is dropped.
        let ((mut driver, _, mut outcomes), blocks) =
            local_driver(&canonical, B256Set::default());
        let transient = EtcConsensusError::UncleAncestorsUnavailable {
            block: child.hash(),
            missing: child.parent_hash,
        };
        let validation_error = ConsensusError::from(transient).to_string();
        let (engine, attempts) = scripted_engine(PayloadStatusEnum::Invalid { validation_error });
        driver.engine = engine;
        driver.import_local(own_block(&child)).await;
        assert_eq!(attempts.load(Ordering::SeqCst), 1);
        assert!(driver.live.postponed().is_empty(), "the node's own block was postponed");
        assert!(driver.live.invalid().is_empty());
        assert!(announcements(&mut outcomes).is_empty());
        assert_eq!(blocks.stats(), counts(|c| c.failed = 1));
    }

    #[tokio::test]
    async fn a_local_block_during_a_backfill_run_is_dropped() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let child = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let ((mut driver, recorded, mut outcomes), blocks) =
            local_driver(&canonical, B256Set::default());
        driver.link.backfill_end().force_active(true);

        driver.import_local(own_block(&child)).await;

        assert!(recorded.lock().unwrap().payloads.is_empty());
        assert!(announcements(&mut outcomes).is_empty());
        assert_eq!(blocks.stats(), counts(|c| c.dropped_backfill = 1));
    }

    #[tokio::test]
    async fn a_local_block_with_a_missing_parent_is_dropped() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let ((mut driver, recorded, mut outcomes), blocks) =
            local_driver(&canonical, B256Set::default());

        driver.import_local(own_block(&orphan(&canonical, 1))).await;

        assert!(recorded.lock().unwrap().payloads.is_empty());
        assert!(driver.fetch_state.fetches().is_empty(), "ancestors of the node's own block were fetched");
        assert!(announcements(&mut outcomes).is_empty());
        assert_eq!(blocks.stats(), counts(|c| c.missing_parent = 1));
    }

    #[tokio::test]
    async fn a_closed_local_channel_does_not_stop_the_driver() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let ((mut driver, _recorded, _outcomes), blocks) =
            local_driver(&canonical, B256Set::default());
        drop(blocks);
        let (_senders, mut peer_events, mut announced) = open_inputs();
        let mut tick = tick_interval();
        let mut verdicts = driver.link.subscribe();

        // The first tick is immediate.
        assert!(driver.step(&mut announced, &mut peer_events, &mut verdicts, &mut tick).await);
        // Then nothing is ready: the closed input neither ends the step nor makes it spin.
        let next = timeout(
            Duration::from_millis(100),
            driver.step(&mut announced, &mut peer_events, &mut verdicts, &mut tick),
        )
        .await;
        assert!(next.is_err(), "the step ended on a closed local input");
    }

    #[tokio::test]
    async fn a_local_head_counts_as_head() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let child = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let ((mut driver, recorded, mut outcomes), blocks) =
            local_driver(&canonical, B256Set::default());
        let (_senders, mut peer_events, mut announced) = open_inputs();
        let mut tick = tick_interval();
        // The immediate first tick is spent, so only the submitted block is ready.
        tick.tick().await;
        let mut verdicts = driver.link.subscribe();

        assert!(blocks.submit(own_block(&child)));
        assert!(driver.step(&mut announced, &mut peer_events, &mut verdicts, &mut tick).await);

        assert_eq!(heads(&recorded), [child.hash()]);
        assert_eq!(blocks.stats(), counts(|c| c.head = 1));
        assert_eq!(announcements(&mut outcomes).len(), 2);
    }

    // ---------------------------------------------------------------------------------------
    // Uncle candidates: every block the engine answers VALID for, the node's own or a peer's.
    // ---------------------------------------------------------------------------------------

    /// A peer's fetch of `block` connected through `ancestors` (oldest first) to a known block of
    /// total difficulty `parent_td`.
    fn connected(block: &SealedHeader, ancestors: &[SealedHeader], parent_td: U256) -> Fetched {
        Fetched {
            peer: PeerId::random(),
            hash: block.hash(),
            announced: None,
            kind: FetchKind::Ancestors,
            outcome: FetchOutcome::Connected {
                block: own_block(block),
                ancestors: ancestors.iter().rev().map(own_block).collect(),
                parent_td,
            },
        }
    }

    fn candidate_hashes(blocks: &crate::local::LocalBlocks) -> Vec<B256> {
        blocks.uncle_candidates().snapshot().iter().map(SealedHeader::hash).collect()
    }

    #[tokio::test]
    async fn valid_imported_blocks_become_uncle_candidates() {
        let canonical = valid_chain(None, 6, STEADY_BLOCK_TIME, 0);
        let ((mut driver, recorded, _outcomes), blocks) =
            local_driver(&canonical, B256Set::default());
        // A peer's branch on canonical block 3: two ancestors and the announced block.
        let branch = valid_chain(Some(&canonical[3]), 3, STEADY_BLOCK_TIME, 1);
        let parent_td = driver.td.header_td(canonical[3].hash()).unwrap().unwrap();

        driver.on_fetched(connected(&branch[2], &branch[..2], parent_td)).await;

        assert_eq!(recorded.lock().unwrap().payloads, hashes(&branch));
        assert_eq!(candidate_hashes(&blocks), hashes(&branch));
    }

    #[tokio::test]
    async fn a_rejected_block_is_not_a_candidate() {
        let canonical = valid_chain(None, 6, STEADY_BLOCK_TIME, 0);
        let branch = valid_chain(Some(&canonical[3]), 3, STEADY_BLOCK_TIME, 1);
        // The engine refuses the middle block, so the last one never reaches it.
        let ((mut driver, recorded, _outcomes), blocks) =
            local_driver(&canonical, B256Set::from_iter([branch[1].hash()]));
        let parent_td = driver.td.header_td(canonical[3].hash()).unwrap().unwrap();

        driver.on_fetched(connected(&branch[2], &branch[..2], parent_td)).await;

        assert_eq!(recorded.lock().unwrap().payloads, hashes(&branch[..2]));
        assert_eq!(candidate_hashes(&blocks), [branch[0].hash()]);

        // Nor is the node's own block the engine refuses.
        let child = valid_chain(Some(&canonical[5]), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let ((mut driver, _, _), blocks) =
            local_driver(&canonical, B256Set::from_iter([child.hash()]));
        driver.import_local(own_block(&child)).await;
        assert!(candidate_hashes(&blocks).is_empty());
    }

    #[tokio::test]
    async fn a_local_side_block_becomes_an_uncle_candidate() {
        let canonical = valid_chain(None, 4, STEADY_BLOCK_TIME, 0);
        let side = valid_chain(Some(&canonical[1]), 1, STEADY_BLOCK_TIME, 1).remove(0);
        let ((mut driver, recorded, _outcomes), blocks) =
            local_driver(&canonical, B256Set::default());
        let (_senders, mut peer_events, mut announced) = open_inputs();
        let mut tick = tick_interval();
        // The immediate first tick is spent, so only the submitted block is ready.
        tick.tick().await;
        let mut verdicts = driver.link.subscribe();
        let candidates = blocks.uncle_candidates().clone();
        let woken = candidates.notified();

        assert!(blocks.submit(own_block(&side)));
        assert!(driver.step(&mut announced, &mut peer_events, &mut verdicts, &mut tick).await);

        assert!(heads(&recorded).is_empty(), "the side block was made the head");
        assert_eq!(blocks.stats(), counts(|c| c.side = 1));
        assert_eq!(candidate_hashes(&blocks), [side.hash()]);
        timeout(Duration::from_secs(5), woken).await.expect("the waiter was not woken");
    }

    // ---------------------------------------------------------------------------------------
    // The sync phase the mining gate reads (`crate::local::SyncPhase`).
    // ---------------------------------------------------------------------------------------

    use crate::local::{LocalBlocks, SyncPhase};

    /// A driver over three blocks with the node's own input, and a peer's block above its head
    /// that the client serves, with the total difficulty it makes.
    fn phase_driver() -> (TestDriver, LocalBlocks, SealedHeader, U256) {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (driver, recorded, outcomes) = driver(&canonical, &client, B256Set::default());
        let (blocks, input) = crate::local::pair(4);
        let above = valid_chain(Some(&canonical[2]), 1, STEADY_BLOCK_TIME, 1).remove(0);
        client.insert(above.clone(), BlockBody::default());
        let td = total_difficulty(&canonical) + above.difficulty;
        ((driver.with_local(input), recorded, outcomes), blocks, above, td)
    }

    /// Makes a peer claim `head` and runs the tick and the resolution it starts; the engine
    /// answers `SYNCING` for `head`, so the target stays.
    async fn sync_to(
        (driver, recorded, _): &mut TestDriver,
        head: &SealedHeader,
        td: U256,
    ) -> PeerId {
        recorded.lock().unwrap().syncing.insert(head.hash());
        let peer = PeerId::random();
        driver.peer_state.peers_mut().insert(peer, PeerHead { td, hash: head.hash() });
        driver.on_tick().await;
        driver.settle().await;
        assert_eq!(driver.sync.sync_target().as_ref().map(|target| target.head), Some(head.hash()));
        peer
    }

    #[tokio::test(start_paused = true)]
    async fn phase_is_idle_at_boot_with_no_peers() {
        let ((mut driver, _recorded, _outcomes), blocks, _, _) = phase_driver();
        let phase = blocks.sync_phase();
        let (_senders, mut peer_events, mut announced) = open_inputs();
        let mut verdicts = driver.link.subscribe();
        let mut tick = tick_interval();

        // The first tick is immediate, the others come as the paused clock advances.
        for _ in 0..5 {
            assert!(driver.step(&mut announced, &mut peer_events, &mut verdicts, &mut tick).await);
        }

        assert!(!phase.has_changed().unwrap(), "the phase was published: {:?}", *phase.borrow());
        assert_eq!(*phase.borrow(), SyncPhase::Idle);
    }

    #[tokio::test]
    async fn phase_is_syncing_while_resolving() {
        let ((mut driver, _recorded, _outcomes), blocks, above, td) = phase_driver();
        let peer = PeerId::random();
        driver.peer_state.peers_mut().insert(peer, PeerHead { td, hash: above.hash() });

        driver.on_tick().await;

        assert_eq!(*driver.sync.resolving(), Some(above.hash()));
        assert_eq!(*blocks.sync_phase().borrow(), SyncPhase::Syncing);

        // A resolution that comes to nothing returns to idle.
        let request = SyncRequest { peer, hash: above.hash(), td };
        let resolved = Resolved {
            request,
            outcome: ResolveOutcome::Aborted,
            outweighed: None,
            dissent_failed: None,
        };
        driver.on_resolved(resolved).await;
        assert_eq!(*driver.sync.sync_target(), None);
        assert_eq!(*blocks.sync_phase().borrow(), SyncPhase::Idle);
    }

    #[tokio::test]
    async fn phase_is_syncing_with_a_target() {
        let (mut driver, blocks, above, td) = phase_driver();
        let mut phase = blocks.sync_phase();

        sync_to(&mut driver, &above, td).await;

        assert!(driver.0.sync.resolving().is_none());
        assert_eq!(*phase.borrow_and_update(), SyncPhase::Syncing);
        // The re-sent update the engine still answers `SYNCING` to changes nothing.
        driver.0.on_tick().await;
        assert!(!phase.has_changed().unwrap());
    }

    #[tokio::test]
    async fn reaching_the_target_latches() {
        let (mut driver, blocks, above, td) = phase_driver();
        sync_to(&mut driver, &above, td).await;

        // The engine reaches the target: the next re-send is answered `VALID`.
        driver.1.lock().unwrap().syncing.clear();
        driver.0.on_tick().await;

        assert_eq!(*driver.0.sync.sync_target(), None);
        assert_eq!(*blocks.sync_phase().borrow(), SyncPhase::Latched);
    }

    /// Sets a sync target whose head `above` is the tip of a chunk of a longer claim.
    fn set_chunk_target(
        driver: &mut Driver<TestFactory, TestFullBlockClient>,
        above: &SealedHeader,
        td: U256,
    ) -> PeerId {
        let peer = PeerId::random();
        driver.set_target(SyncTarget {
            peer,
            head: above.hash(),
            head_number: above.number,
            claim: B256::repeat_byte(7),
            claim_td: td + U256::from(1_000),
            work: td,
            has_chunk: false,
            progress: progress_at(above.number - 1),
            progress_at: Instant::now(),
            walk: None,
        });
        peer
    }

    #[tokio::test]
    async fn a_head_reached_by_sync_is_announced_once_by_hash() {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (mut driver, _recorded, mut outcomes) = driver(&canonical, &client, B256Set::default());
        let head = canonical[2].clone();
        let peer = PeerId::random();
        for _ in 0..2 {
            driver.set_target(SyncTarget {
                peer,
                head: head.hash(),
                head_number: head.number,
                claim: head.hash(),
                claim_td: U256::ZERO,
                work: U256::ZERO,
                has_chunk: false,
                progress: progress_at(head.number - 1),
                progress_at: Instant::now(),
                walk: None,
            });
            assert!(driver.forkchoice_to_target(peer, head.hash()).await);
        }

        let td = total_difficulty(&canonical);
        assert_eq!(announcements(&mut outcomes), [("block", head.hash(), td)]);
    }

    #[tokio::test]
    async fn reaching_a_chunk_tip_does_not_latch() {
        let ((mut driver, recorded, _outcomes), blocks, above, td) = phase_driver();
        // The tip of a chunk of a longer claim: the sync goes on from there.
        let peer = set_chunk_target(&mut driver, &above, td);
        assert_eq!(*blocks.sync_phase().borrow(), SyncPhase::Syncing);

        assert!(driver.forkchoice_to_target(peer, above.hash()).await);

        // Between chunks the head is stale: the phase stays `Syncing`, not latched.
        assert_eq!(heads(&recorded), [above.hash()]);
        assert_eq!(*driver.sync.sync_target(), None);
        assert!(driver.sync.between_chunks());
        assert_eq!(*blocks.sync_phase().borrow(), SyncPhase::Syncing);
    }

    #[tokio::test]
    async fn reaching_a_claim_with_a_heavier_one_eligible_does_not_latch() {
        let (mut driver, blocks, above, td) = phase_driver();
        let peer = sync_to(&mut driver, &above, td).await;
        // Another peer claims more work than the claim the sync is about to reach.
        let heavier = PeerHead { td: td + U256::from(1), hash: B256::repeat_byte(0x42) };
        driver.0.peer_state.peers_mut().insert(PeerId::random(), heavier);

        driver.1.lock().unwrap().syncing.clear();
        assert!(driver.0.forkchoice_to_target(peer, above.hash()).await);

        assert_eq!(*driver.0.sync.sync_target(), None);
        assert!(driver.0.sync.between_chunks());
        assert_eq!(*blocks.sync_phase().borrow(), SyncPhase::Syncing);
    }

    #[tokio::test]
    async fn a_follow_up_resolution_with_no_target_returns_to_idle() {
        let ((mut driver, _recorded, _outcomes), blocks, above, td) = phase_driver();
        let peer = set_chunk_target(&mut driver, &above, td);
        assert!(driver.forkchoice_to_target(peer, above.hash()).await);

        // The next chunk's resolution starts and comes to nothing.
        let other = PeerId::random();
        let claim = B256::repeat_byte(7);
        *driver.sync.resolving_mut() = Some(claim);
        let resolved = Resolved {
            request: SyncRequest { peer: other, hash: claim, td: td + U256::from(1_000) },
            outcome: ResolveOutcome::HeadUnavailable,
            outweighed: None,
            dissent_failed: None,
        };
        driver.on_resolved(resolved).await;

        assert!(!driver.sync.between_chunks());
        assert_eq!(*blocks.sync_phase().borrow(), SyncPhase::Idle);
    }

    #[tokio::test]
    async fn between_chunks_with_nothing_to_resolve_returns_to_idle() {
        let ((mut driver, _recorded, _outcomes), blocks, above, td) = phase_driver();
        let peer = set_chunk_target(&mut driver, &above, td);
        assert!(driver.forkchoice_to_target(peer, above.hash()).await);
        assert_eq!(*blocks.sync_phase().borrow(), SyncPhase::Syncing);

        // No peer claims more work and no backfill runs: nothing follows the chunk.
        driver.on_tick().await;

        assert!(driver.sync.resolving().is_none());
        assert!(!driver.sync.between_chunks());
        assert_eq!(*blocks.sync_phase().borrow(), SyncPhase::Idle);
    }

    #[tokio::test]
    async fn a_peer_head_latches() {
        let ((mut driver, recorded, _outcomes), blocks, above, _) = phase_driver();
        let parent_td = driver.td.header_td(above.parent_hash).unwrap().unwrap();

        // The node's own head does not latch.
        driver.import_local(own_block(&above)).await;
        assert_eq!(heads(&recorded), [above.hash()]);
        assert_eq!(*blocks.sync_phase().borrow(), SyncPhase::Idle);

        // A peer's block made the head does.
        let next = valid_chain(Some(&above), 1, STEADY_BLOCK_TIME, 0).remove(0);
        let td = parent_td + above.difficulty + next.difficulty;
        deliver(&mut driver, announce(PeerId::random(), &next, td)).await;

        assert_eq!(heads(&recorded), [above.hash(), next.hash()]);
        assert_eq!(*blocks.sync_phase().borrow(), SyncPhase::Latched);
    }

    #[tokio::test]
    async fn a_deferred_peer_head_latches_when_made_the_head() {
        let ((mut driver, recorded, _outcomes), blocks, above, td) = phase_driver();
        // The engine does not make the peer's block the head at once: it is deferred.
        recorded.lock().unwrap().syncing.insert(above.hash());
        deliver(&mut driver, announce(PeerId::random(), &above, td)).await;
        assert_eq!(*driver.live.deferred(), Some((above.hash(), td, above.number)));
        assert_eq!(*blocks.sync_phase().borrow(), SyncPhase::Idle);

        recorded.lock().unwrap().syncing.clear();
        driver.reconsider_deferred().await;

        assert_eq!(*driver.live.deferred(), None);
        assert_eq!(*blocks.sync_phase().borrow(), SyncPhase::Latched);
    }

    #[tokio::test]
    async fn a_deferred_local_head_does_not_latch() {
        let ((mut driver, recorded, _outcomes), blocks, above, td) = phase_driver();
        recorded.lock().unwrap().syncing.insert(above.hash());
        driver.import_local(own_block(&above)).await;
        assert_eq!(*driver.live.deferred(), Some((above.hash(), td, above.number)));

        recorded.lock().unwrap().syncing.clear();
        driver.reconsider_deferred().await;

        assert_eq!(*driver.live.deferred(), None);
        assert_eq!(*blocks.sync_phase().borrow(), SyncPhase::Idle);
    }

    #[tokio::test]
    async fn an_offer_that_does_not_latch_stays_so_when_deferred() {
        let ((mut driver, recorded, _outcomes), blocks, above, td) = phase_driver();
        recorded.lock().unwrap().syncing.insert(above.hash());
        let offered = (above.hash(), td, above.number);
        assert!(!driver.offer_head(offered, Some(above.beneficiary), false).await.unwrap());
        assert_eq!(*driver.live.deferred(), Some(offered));

        recorded.lock().unwrap().syncing.clear();
        driver.reconsider_deferred().await;

        assert_eq!(*driver.live.deferred(), None);
        assert_eq!(heads(&recorded), [above.hash(), above.hash()]);
        assert_eq!(*blocks.sync_phase().borrow(), SyncPhase::Idle);
    }

    /// A driver syncing to the tip of a near fork of five blocks off block 0, whose walk the
    /// target keeps: the fork's first block is lighter than the local head, its second heavier.
    /// The engine answers `SYNCING` for the tip.
    fn near_target_driver() -> (TestDriver, LocalBlocks, Vec<SealedHeader>, PeerId) {
        let canonical = valid_chain(None, 3, STEADY_BLOCK_TIME, 0);
        let client = TestFullBlockClient::default();
        let (driver, recorded, outcomes) = driver(&canonical, &client, B256Set::default());
        let (blocks, input) = crate::local::pair(4);
        let mut driver = driver.with_local(input);
        let fork = valid_chain(Some(&canonical[0]), 5, FAST_BLOCK_TIME, 1);
        let base = total_difficulty(&canonical[..1]);
        assert!(base + fork[0].difficulty < total_difficulty(&canonical));
        assert!(base + total_difficulty(&fork[..2]) > total_difficulty(&canonical));
        let tip = fork.last().unwrap();
        recorded.lock().unwrap().syncing.insert(tip.hash());
        let (peer, work) = (PeerId::random(), base + total_difficulty(&fork));
        driver.peer_state.peers_mut().insert(peer, PeerHead { td: work, hash: tip.hash() });
        driver.set_target(SyncTarget {
            peer,
            claim: tip.hash(),
            claim_td: work,
            head: tip.hash(),
            head_number: tip.number,
            work,
            has_chunk: false,
            progress: SyncProgress::default(),
            progress_at: Instant::now(),
            walk: Some(Arc::new(Walk::of(base, &fork))),
        });
        ((driver, recorded, outcomes), blocks, fork, peer)
    }

    /// The total difficulty of `fork[index]` in [`near_target_driver`].
    fn walked_td(fork: &[SealedHeader], index: usize) -> U256 {
        let genesis = valid_chain(None, 1, STEADY_BLOCK_TIME, 0);
        total_difficulty(&genesis) + total_difficulty(&fork[..=index])
    }

    #[tokio::test]
    async fn a_condemned_block_of_the_walk_ends_the_target_on_its_valid_parent() {
        let ((mut driver, recorded, mut outcomes), blocks, fork, peer) = near_target_driver();
        let tip = fork.last().unwrap().hash();
        driver.condemned.record(fork[3].num_hash(), "bad block");
        driver.condemned.record(fork[2].num_hash(), "bad block");

        driver.catch_up().await;

        // No update for the tip; the parent of the lowest condemned block is the head.
        assert_eq!(heads(&recorded), [fork[1].hash()]);
        assert_eq!(*driver.sync.sync_target(), None);
        assert!(!driver.peer_state.peers().contains_key(&peer));
        assert!(driver.peer_state.is_peer_cooling(&peer));
        let outcome = outcomes.try_recv().unwrap();
        assert_eq!(outcome.peer, peer);
        assert_eq!(
            reject_reason(outcome),
            format!("invalid block {tip}: descends from an invalid block")
        );
        assert!(outcomes.try_recv().is_err());
        assert!(driver.live.invalid().contains(&tip));
        assert!(!driver.live.invalid().contains(&fork[2].hash()));
        // The valid end is not the claim: it does not latch.
        assert_eq!(*blocks.sync_phase().borrow(), SyncPhase::Idle);
    }

    #[tokio::test]
    async fn a_condemned_block_without_a_heavier_parent_in_the_walk_offers_nothing() {
        // The parent is lighter than the head, or it is the local block below the walk.
        for condemned in [1, 0] {
            let ((mut driver, recorded, _outcomes), _blocks, fork, _peer) = near_target_driver();
            driver.condemned.record(fork[condemned].num_hash(), "bad block");

            driver.catch_up().await;

            assert!(heads(&recorded).is_empty(), "block {condemned}");
            assert_eq!(*driver.sync.sync_target(), None);
            assert!(driver.live.invalid().contains(&fork.last().unwrap().hash()));
        }
    }

    #[tokio::test]
    async fn an_invalid_answer_offers_the_parent_of_a_block_condemned_meanwhile() {
        // The engine names nothing before the update is sent, and condemns the block before it
        // answers `INVALID` for the tip.
        let ((mut driver, recorded, mut outcomes), _blocks, fork, peer) = near_target_driver();
        let tip = fork.last().unwrap().hash();
        let invalid = PayloadStatusEnum::Invalid { validation_error: "bad block".to_string() };
        recorded.lock().unwrap().answered.insert(tip, Some(invalid));
        driver.condemned.record(fork[2].num_hash(), "bad block");

        assert!(!driver.forkchoice_to_target(peer, tip).await);

        assert_eq!(heads(&recorded), [tip, fork[1].hash()]);
        assert_eq!(*driver.sync.sync_target(), None);
        let reason = reject_reason(outcomes.try_recv().unwrap());
        assert_eq!(reason, format!("invalid block {tip}: bad block"));
        assert!(outcomes.try_recv().is_err());
    }

    #[tokio::test(start_paused = true)]
    async fn an_invalid_answer_with_nothing_condemned_gives_the_target_up_a_tick_later() {
        let ((mut driver, recorded, _outcomes), _blocks, fork, peer) = near_target_driver();
        let tip = fork.last().unwrap().hash();
        let invalid = PayloadStatusEnum::Invalid { validation_error: "bad block".to_string() };
        recorded.lock().unwrap().answered.insert(tip, Some(invalid));

        // The record may lag the answer: the target is kept for a tick.
        driver.catch_up().await;
        assert!(driver.sync.sync_target().is_some());
        tokio::time::advance(TICK).await;
        driver.catch_up().await;

        assert_eq!(heads(&recorded), [tip, tip]);
        assert_eq!(*driver.sync.sync_target(), None);
        assert!(!driver.peer_state.peers().contains_key(&peer));
        assert!(driver.live.invalid().contains(&tip));
    }

    #[tokio::test(start_paused = true)]
    async fn an_invalid_answer_before_the_record_offers_the_valid_end_at_the_next_tick() {
        // The engine answers `INVALID` for the tip before its event reaches the record.
        let ((mut driver, recorded, mut outcomes), _blocks, fork, peer) = near_target_driver();
        let tip = fork.last().unwrap().hash();
        let invalid = PayloadStatusEnum::Invalid { validation_error: "bad block".to_string() };
        recorded.lock().unwrap().answered.insert(tip, Some(invalid));
        assert!(!driver.forkchoice_to_target(peer, tip).await);
        assert!(outcomes.try_recv().is_err(), "the tip was rejected before the record");

        driver.condemned.record(fork[2].num_hash(), "bad block");
        tokio::time::advance(TICK).await;
        driver.catch_up().await;

        assert_eq!(heads(&recorded), [tip, fork[1].hash()]);
        assert_eq!(*driver.sync.sync_target(), None);
        let reason = reject_reason(outcomes.try_recv().unwrap());
        assert_eq!(reason, format!("invalid block {tip}: descends from an invalid block"));
    }

    #[tokio::test]
    async fn a_syncing_tip_is_given_up_once_a_block_of_its_walk_is_condemned() {
        // More blocks above the condemned one than the engine buffers: the tip never turns
        // `INVALID`, and the next tick ends the target without waiting for the stall.
        let ((mut driver, recorded, _outcomes), _blocks, fork, _peer) = near_target_driver();
        let tip = fork.last().unwrap().hash();
        driver.catch_up().await;
        assert_eq!(heads(&recorded), [tip]);
        assert!(driver.sync.sync_target().is_some());

        driver.condemned.record(fork[2].num_hash(), "bad block");
        driver.catch_up().await;

        assert_eq!(heads(&recorded), [tip, fork[1].hash()]);
        assert_eq!(*driver.sync.sync_target(), None);
    }

    #[tokio::test]
    async fn the_valid_end_of_a_walk_is_deferred_and_never_latches() {
        // `SYNCING`: deferred, and made the head later without latching.
        let ((mut driver, recorded, _outcomes), blocks, fork, _peer) = near_target_driver();
        let end = fork[1].hash();
        recorded.lock().unwrap().syncing.insert(end);
        driver.condemned.record(fork[2].num_hash(), "bad block");
        driver.catch_up().await;
        assert_eq!(*driver.live.deferred(), Some((end, walked_td(&fork, 1), fork[1].number)));

        recorded.lock().unwrap().syncing.clear();
        driver.reconsider_deferred().await;
        assert_eq!(heads(&recorded), [end, end]);
        assert_eq!(*driver.live.deferred(), None);
        assert_eq!(*blocks.sync_phase().borrow(), SyncPhase::Idle);

        // `INVALID`: dropped.
        let ((mut driver, recorded, _outcomes), _blocks, fork, _peer) = near_target_driver();
        let invalid = PayloadStatusEnum::Invalid { validation_error: "bad block".to_string() };
        recorded.lock().unwrap().answered.insert(fork[1].hash(), Some(invalid));
        driver.condemned.record(fork[2].num_hash(), "bad block");
        driver.catch_up().await;
        assert_eq!(heads(&recorded), [fork[1].hash()]);
        assert_eq!(*driver.live.deferred(), None);
    }

    #[tokio::test(start_paused = true)]
    async fn a_failed_target_returns_to_idle_without_latching() {
        // Missed verdicts give the target up.
        let (mut driver, blocks, above, td) = phase_driver();
        sync_to(&mut driver, &above, td).await;
        driver.0.on_verdicts_missed(1);
        assert_eq!(*driver.0.sync.sync_target(), None);
        assert_eq!(*blocks.sync_phase().borrow(), SyncPhase::Idle);

        // So does a stall.
        let (mut driver, blocks, above, td) = phase_driver();
        sync_to(&mut driver, &above, td).await;
        tokio::time::advance(SYNC_TARGET_STALL).await;
        driver.0.expire_stalled_target();
        assert_eq!(*driver.0.sync.sync_target(), None);
        assert_eq!(*blocks.sync_phase().borrow(), SyncPhase::Idle);

        // And an engine that finds the target invalid.
        let (mut driver, blocks, above, td) = phase_driver();
        let peer = sync_to(&mut driver, &above, td).await;
        let invalid = PayloadStatusEnum::Invalid { validation_error: "bad block".to_string() };
        driver.1.lock().unwrap().answered.insert(above.hash(), Some(invalid));
        assert!(!driver.0.forkchoice_to_target(peer, above.hash()).await);
        assert_eq!(*driver.0.sync.sync_target(), None);
        assert_eq!(*blocks.sync_phase().borrow(), SyncPhase::Idle);
    }

    #[tokio::test]
    async fn latched_stays_latched_through_new_targets() {
        let (mut driver, blocks, above, td) = phase_driver();
        sync_to(&mut driver, &above, td).await;
        driver.1.lock().unwrap().syncing.clear();
        driver.0.on_tick().await;
        let mut phase = blocks.sync_phase();
        assert_eq!(*phase.borrow_and_update(), SyncPhase::Latched);

        // A new resolution and a new target, then the target given up: the phase does not move.
        // The mocked engine does not move the stored head, so the same tick resolved `above`
        // again for its peer.
        let driver = &mut driver.0;
        assert_eq!(*driver.sync.resolving(), Some(above.hash()));
        driver.settle().await;
        set_chunk_target(driver, &above, td);
        driver.on_verdicts_missed(1);

        assert_eq!(*driver.sync.sync_target(), None);
        assert!(!phase.has_changed().unwrap(), "the latched phase moved");
        assert_eq!(*phase.borrow(), SyncPhase::Latched);
    }
}
