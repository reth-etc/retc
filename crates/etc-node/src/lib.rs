//! Ethereum Classic node assembly for Reth's `NodeBuilder`, the top of the Retc crates.
//!
//! [`EtcNode`] is the `Node` that `retc` launches: an ETC pool ([`EtcPoolBuilder`]), Reth's
//! Ethereum payload builder, the executor ([`EtcExecutorBuilder`]), consensus
//! ([`EtcConsensusBuilder`], shared with the network through [`SharedConsensus`]), network
//! ([`EtcNetworkBuilder`]), payload types, `eth` API ([`EtcEthApiBuilder`]) and no consensus
//! layer: [`launch`] starts the `PoW` driver (`etc-sync`) and the engine's backfill instead. The
//! add-ons start the template service (`etc-mining`) and install the mining RPC over Reth's stubs.
//!
//! Design: `docs/architecture/README.md`, section "How Retc plugs into Reth".

use alloy_consensus::Header;
use alloy_primitives::{Address, Bytes, B256, U256};
use etc_chainspec::{
    EtcChainSpec, EtcHardfork, EtcHardforks, CLASSIC_CHAIN_ID, MORDOR_CHAIN_ID,
};
use etc_consensus::{AncestorLookup, EtcConsensus, RequiredBlocks, SealCheckPolicy};
use etc_cpu_miner::{CpuMiner, CpuMinerArgs};
use etc_engine::{EtcPayloadTypes, EtcPayloadValidatorBuilder};
use etc_etchash::{store::DatasetStore, EpochSchedule};
use etc_evm::EtcEvmConfig;
use etc_mining::{
    pending::{pending_block_module, GET_BLOCK_BY_NUMBER, GET_HEADER_BY_NUMBER},
    rpc::NO_ETHERBASE_MESSAGE,
    MinerGasPrice, MiningConfig, MiningHandle, MiningInputs,
};
use etc_network::{EtcNetwork, EtcNetworkPrimitives, PowNetworks};
use jsonrpsee::types::{error::INTERNAL_ERROR_CODE, ErrorObjectOwned};
use launch::DriverLinks;
use reth_ethereum_primitives::EthPrimitives;
use reth_network::NetworkHandle;
use reth_node_api::{FullNodeComponents, FullNodeTypes, NodeTypes, TxTy};
use reth_node_builder::{
    components::{
        BasicPayloadServiceBuilder, ComponentsBuilder, ConsensusBuilder, ExecutorBuilder,
        NetworkBuilder,
    },
    rpc::{BasicEngineValidatorBuilder, Identity, NoopEngineApiBuilder, RpcAddOns},
    BuilderContext, Node, NodeAdapter,
};
use reth_node_core::{cli::config::RethTransactionPoolConfig, version::version_metadata};
use reth_node_ethereum::node::EthereumPayloadBuilder;
use reth_ethereum_primitives::Block;
use reth_primitives_traits::{RecoveredBlock, SealedHeader};
use reth_rpc_convert::RpcConvert;
use reth_rpc_eth_api::EthApiTypes;
use reth_rpc_server_types::RethRpcModule;
use reth_provider::{BlockReader, EthStorage};
use reth_transaction_pool::{PoolTransaction, TransactionPool};
#[cfg(any(test, feature = "test-utils"))]
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Mutex, PoisonError,
};
use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};
use tracing::{error, warn};

/// Gas limit that mined blocks vote toward on classic and mordor when none is given.
const ETC_GAS_LIMIT_TARGET: u64 = 8_000_000;

mod cli;
mod filter;
mod gas_price;
mod launch;
mod log;
mod pool;
mod rpc;
mod shim;
mod version;

pub use cli::{
    command, import_checked, parse_cli, pruning_defaults, try_parse_cli_from, unsupported_flag,
    EtcCli, EtcCommands, ABOUT,
};
pub use gas_price::{gas_price_module, gas_price_module_with, oracle_default};
pub use launch::{
    compose, create_tables, launch, offline_components, BackfillStart, DriverStart, EtcLaunch,
    Wiring,
};
pub use log::{
    chain_name, client_version, seal_checks, startup_lines, stdout_filter_for,
    DEFAULT_STDOUT_FILTER,
};
pub use filter::{filter_module, CanonicalChain, FILTER_METHODS};
pub use rpc::{
    block_by_hash_module, correct_chain_config, net_version_module, syncing_module, EtcEthApi,
    EtcEthApiBuilder, EtcHeaderConverter, EtcRpcConverter,
};
pub use shim::pool_builder::EtcPoolBuilder;
pub use version::{
    client_version_of, init_identity, retc_version_metadata, BuildInfo, CLIENT_NAME,
    DISPLAY_NAME,
};

/// Extra `retc node` arguments.
#[derive(Debug, Clone, clap::Args)]
pub struct EtcArgs {
    /// Verify one Etchash seal every N blocks below `--etc.seal-check-full-from` instead of every
    /// seal. Difficulty is still checked for every header. 1 verifies every seal. Values above 1
    /// require `--etc.seal-check-full-from`.
    #[arg(long = "etc.seal-check-interval", default_value_t = 1)]
    pub seal_check_interval: u64,

    /// Block number from which every seal is verified regardless of the interval. Seals below it
    /// are sampled one in N (`--etc.seal-check-interval`); every seal from this block on is
    /// verified. Required when the interval is above 1.
    #[arg(long = "etc.seal-check-full-from")]
    pub seal_check_full_from: Option<u64>,

    /// Do not hold the chain to the checkpoint built into this release: a recent block of the
    /// public network, chosen when the release was cut, required like the chain's pins and
    /// `--required-block-hashes`. Disable it to give your own required blocks for the same number,
    /// or to sync a chain that does not hold it. Also set by `RETC_NO_CHECKPOINT=1`.
    #[arg(
        long = "etc.no-checkpoint",
        env = "RETC_NO_CHECKPOINT",
        value_parser = clap::builder::BoolishValueParser::new()
    )]
    pub no_checkpoint: bool,

    /// Mine: build block templates and serve work to miners. Requires `--miner.etherbase`.
    #[arg(long = "mine")]
    pub mine: bool,

    /// The address that receives the block rewards; also what `eth_coinbase` answers and whose
    /// blocks win fork-choice ties, with or without `--mine`.
    #[arg(long = "miner.etherbase", value_name = "ADDRESS")]
    pub miner_etherbase: Option<Address>,

    /// Extra data of mined blocks, the raw bytes of the text, at most 32. A longer value is
    /// ignored with a warning and the extra data is empty; an empty value is the default.
    #[arg(
        long = "miner.extradata",
        value_name = "DATA",
        value_parser = cli::parse_extra_data,
        default_value = version_metadata().extra_data.as_ref()
    )]
    pub miner_extradata: Bytes,

    /// Interval at which the block template is rebuilt when new transactions arrived, such as
    /// `2s` or `1500ms`. The default is 2s; a shorter value than 1s is raised to 1s with a
    /// warning.
    #[arg(long = "miner.recommit", value_name = "DURATION", value_parser = cli::parse_duration)]
    pub miner_recommit: Option<Duration>,

    /// Minimum gas price, in wei (decimal or 0x-hex), for a remote transaction to enter the pool
    /// and be mined; also the default suggestion of `eth_gasPrice`. The default is 1 gwei
    /// (1000000000); 0 means the default, with a warning.
    #[arg(long = "miner.gasprice", value_name = "WEI", value_parser = cli::parse_gas_price)]
    pub miner_gasprice: Option<u128>,

    /// Skip the check of the Etchash seal of submitted solutions (`eth_submitWork`). The seal is
    /// still checked when the block is imported.
    #[arg(long = "miner.noverify")]
    pub miner_noverify: bool,

    /// The CPU miner and its datasets: `--miner.threads` and `--ethash.*`.
    #[command(flatten)]
    pub cpu_miner: CpuMinerArgs,
}

/// The values of a command line without flags, except that the extra data is left empty (which
/// [`EtcArgs::mining_config`] reads as the default) and the environment is not read.
impl Default for EtcArgs {
    fn default() -> Self {
        Self {
            seal_check_interval: 1,
            seal_check_full_from: None,
            no_checkpoint: false,
            mine: false,
            miner_etherbase: None,
            miner_extradata: Bytes::new(),
            miner_recommit: None,
            miner_gasprice: None,
            miner_noverify: false,
            cpu_miner: default_cpu_miner_args(),
        }
    }
}

/// The CPU miner flags' defaults, from their own declaration so the platform's dataset directory
/// is resolved in one place.
fn default_cpu_miner_args() -> CpuMinerArgs {
    use clap::{Args as _, FromArgMatches as _};
    let matches = CpuMinerArgs::augment_args(clap::Command::new("retc"))
        .try_get_matches_from(["retc"])
        .expect("the CPU miner flags have defaults");
    CpuMinerArgs::from_arg_matches(&matches).expect("the CPU miner flags have defaults")
}

impl EtcArgs {
    /// The mining configuration of every node, built once at launch. Without Reth's
    /// `--builder.gaslimit` mined blocks vote toward 8,000,000 when `chain_id` is 61 or 63, else
    /// toward 30,000,000.
    ///
    /// # Errors
    ///
    /// With `--mine` and no etherbase, a zero one counting as none.
    pub fn mining_config(
        &self,
        builder_gas_limit: Option<u64>,
        chain_id: u64,
    ) -> eyre::Result<MiningConfig> {
        let etherbase = self.miner_etherbase.unwrap_or_default();
        if self.mine && etherbase.is_zero() {
            error!(err = NO_ETHERBASE_MESSAGE, "Cannot start mining without etherbase");
            eyre::bail!(
                "Failed to start mining: etherbase missing: {NO_ETHERBASE_MESSAGE} \
                 (--miner.etherbase <ADDRESS>)"
            );
        }
        let extra_data = if self.miner_extradata.is_empty() {
            Bytes::copy_from_slice(version_metadata().extra_data.as_bytes())
        } else {
            self.miner_extradata.clone()
        };
        let gas_limit_target = builder_gas_limit.or_else(|| {
            matches!(chain_id, CLASSIC_CHAIN_ID | MORDOR_CHAIN_ID).then_some(ETC_GAS_LIMIT_TARGET)
        });
        let config = MiningConfig::new(
            etherbase,
            extra_data,
            self.miner_recommit,
            gas_limit_target,
            self.miner_gasprice,
            self.miner_noverify,
        );
        Ok(config)
    }

    /// The CPU miner's search threads: `--miner.threads` with `--mine`, else 0, with a warning
    /// when threads were asked for without `--mine`.
    pub fn cpu_miner_threads(&self) -> usize {
        let threads = self.cpu_miner.threads;
        if threads > 0 && !self.mine {
            warn!(threads, "--miner.threads without --mine: the CPU miner does not start");
            return 0;
        }
        threads
    }

    /// Checks the combination of arguments. An interval above 1 needs `--etc.seal-check-full-from`:
    /// without it the node would sample from its own head at launch, which is block 0 on a fresh
    /// node, so the flag would silently do nothing on an initial sync.
    pub fn validate(&self) -> eyre::Result<()> {
        if self.seal_check_interval > 1 && self.seal_check_full_from.is_none() {
            eyre::bail!(
                "--etc.seal-check-interval {} requires --etc.seal-check-full-from <BLOCK>: seals \
                 below that block are sampled one in {}, every seal from it on is verified",
                self.seal_check_interval,
                self.seal_check_interval,
            );
        }
        Ok(())
    }
}

/// Type configuration for an Ethereum Classic node: the `--etc.*` arguments and the node's
/// required blocks.
#[derive(Debug, Clone)]
pub struct EtcNode {
    args: EtcArgs,
    /// The node's required blocks.
    required: RequiredBlocks,
    /// Where the network component leaves the handles the driver needs, see [`Self::networks`].
    networks: PowNetworks,
    /// The mining configuration, built once by [`launch`].
    config: MiningConfig,
    /// The miner's minimum gas price, read by the pool: the configured one on every node until
    /// `miner_setGasPrice`.
    gas_price: MinerGasPrice,
    /// Where the mining service finds the driver; `None` (no service) unless built by
    /// [`compose`].
    driver_links: Option<DriverLinks>,
    /// The running mining service, set by each launch's add-ons.
    #[cfg(any(test, feature = "test-utils"))]
    mining: Arc<Mutex<Option<MiningHandle>>>,
    /// Whether the add-ons started the CPU miner and it has not stopped.
    #[cfg(any(test, feature = "test-utils"))]
    cpu_miner: Arc<AtomicBool>,
    /// Whether the consensus skips the rules of a block's own content, see
    /// [`Self::without_content_rules`].
    #[cfg(any(test, feature = "test-utils"))]
    lax_content: bool,
}

impl EtcNode {
    /// Creates the node configuration for `args` and its mining `config` that holds every chain to
    /// `required` (see "Required blocks" in `docs/architecture/sync.md`). A parameter, not an
    /// option, so a node cannot be built without one.
    pub fn new(args: EtcArgs, config: MiningConfig, required: RequiredBlocks) -> Self {
        // Set before the pool is built, so peers' transactions meet the floor from the start.
        let gas_price = MinerGasPrice::default();
        gas_price.set(config.gas_price());
        Self {
            args,
            required,
            networks: PowNetworks::default(),
            config,
            gas_price,
            driver_links: None,
            #[cfg(any(test, feature = "test-utils"))]
            mining: Arc::default(),
            #[cfg(any(test, feature = "test-utils"))]
            cpu_miner: Arc::default(),
            #[cfg(any(test, feature = "test-utils"))]
            lax_content: false,
        }
    }

    /// Gives the node the driver's link and local-block input, so its add-ons start the mining
    /// service.
    #[must_use]
    pub(crate) fn with_driver_links(mut self, links: DriverLinks) -> Self {
        self.driver_links = Some(links);
        self
    }

    /// Returns the slot where the network component leaves the handles the driver needs
    /// (`etc_sync::driver::spawn_with` takes it). Clones of the node share it.
    pub fn networks(&self) -> PowNetworks {
        self.networks.clone()
    }

    /// Returns a [`ComponentsBuilder`] for an Ethereum Classic node. The consensus and network
    /// components share one [`EtcConsensus`], so the Etchash caches are built once.
    pub fn components<N>(
        &self,
    ) -> ComponentsBuilder<
        N,
        EtcPoolBuilder,
        BasicPayloadServiceBuilder<EthereumPayloadBuilder>,
        EtcNetworkBuilder,
        EtcExecutorBuilder,
        EtcConsensusBuilder,
    >
    where
        N: FullNodeTypes<Types = Self>,
    {
        let consensus = SharedConsensus::new(
            self.args.seal_check_interval,
            self.args.seal_check_full_from,
            self.required.clone(),
        );
        #[cfg(any(test, feature = "test-utils"))]
        let consensus = SharedConsensus { lax_content: self.lax_content, ..consensus };
        ComponentsBuilder::default()
            .node_types::<N>()
            .pool(EtcPoolBuilder::new(self.gas_price.clone()))
            .executor(EtcExecutorBuilder::default())
            // Idle: the driver sends no payload attributes. Mining templates are built in
            // `etc-mining`.
            .payload(BasicPayloadServiceBuilder::default())
            .network(EtcNetworkBuilder::new(consensus.clone(), self.networks.clone()))
            .consensus(EtcConsensusBuilder::new(consensus))
    }
}

impl NodeTypes for EtcNode {
    type Primitives = EthPrimitives;
    type ChainSpec = EtcChainSpec;
    type Storage = EthStorage;
    type Payload = EtcPayloadTypes;
}

impl<N> Node<N> for EtcNode
where
    N: FullNodeTypes<Types = Self>,
{
    type ComponentsBuilder = ComponentsBuilder<
        N,
        EtcPoolBuilder,
        BasicPayloadServiceBuilder<EthereumPayloadBuilder>,
        EtcNetworkBuilder,
        EtcExecutorBuilder,
        EtcConsensusBuilder,
    >;

    type AddOns = EtcAddOns<NodeAdapter<N>>;

    fn components_builder(&self) -> Self::ComponentsBuilder {
        self.components()
    }

    fn add_ons(&self) -> Self::AddOns {
        let miner_price = U256::from(self.config.gas_price());
        let args = self.args.clone();
        let template = self.config.clone();
        let price = self.gas_price.clone();
        let driver_links = self.driver_links.clone();
        #[cfg(any(test, feature = "test-utils"))]
        let mining = self.mining.clone();
        #[cfg(any(test, feature = "test-utils"))]
        let cpu_miner = self.cpu_miner.clone();
        let add_ons: Self::AddOns = RpcAddOns::new(
            EtcEthApiBuilder::new(Some(miner_price)),
            EtcPayloadValidatorBuilder::default(),
            NoopEngineApiBuilder::default(),
            BasicEngineValidatorBuilder::default(),
            Identity::new(),
            Identity::new(),
        );
        add_ons.extend_rpc_modules(move |ctx| {
            // The network id, where Reth answers the chain id, on every transport that serves
            // `net`.
            let network_id = ctx.config().chain.network_id();
            ctx.modules.add_or_replace_if_module_configured(
                RethRpcModule::Net,
                net_version_module(network_id),
            )?;
            // `eip158Block` at Atlantis in the chain config of `debug` and `admin`.
            let atlantis = ctx.config().chain.etc_fork_activation(EtcHardfork::Atlantis);
            correct_chain_config(ctx.modules, atlantis.block_number())?;
            // A suggestion that stays at its last value over empty blocks, on every transport
            // that serves `eth`.
            let oracle = ctx.config().rpc.gas_price_oracle.gas_price_oracle_config();
            ctx.modules.add_or_replace_if_module_configured(
                RethRpcModule::Eth,
                gas_price_module_with(
                    ctx.node().provider().clone(),
                    oracle_default(&oracle, miner_price),
                    &oracle,
                ),
            )?;
            // Block and log filters that deliver the new chain after a reorg.
            let reth = ctx.modules.methods_by(|name| FILTER_METHODS.contains(&name));
            if reth.method_names().next().is_some() {
                let filters = filter_module(reth, ctx.node().provider().clone());
                ctx.modules.add_or_replace_if_module_configured(RethRpcModule::Eth, filters)?;
            }
            let Some(links) = driver_links else { return Ok(()) };

            // The template service runs on every node, so `pending` has a block; with `--mine`
            // it also serves work.
            let config = ctx.config();
            let (link, local) = links.resolve(&config.datadir().static_files());
            let (sync_view, recent) = (local.sync_view(), local.recent_blocks().clone());
            // The pool learns of no block a backfill run writes: reconcile it at the run's end.
            let reconcile = pool::reconcile_unnotified_heads(
                ctx.node().provider().clone(),
                ctx.node().pool().clone(),
                link.clone(),
            );
            ctx.node().task_executor().spawn_task(reconcile);
            let local_transactions = config.txpool.pool_config().local_transactions_config;
            let node = ctx.node();
            // Every mining node checks submitted seals over the dataset, as the CPU miner searches.
            let datasets = args.mine.then(|| dataset_store(&args, &config.chain));
            let handle = etc_mining::spawn(
                MiningInputs {
                    provider: node.provider().clone(),
                    pool: node.pool().clone(),
                    evm_config: node.evm_config().clone(),
                    consensus: node.consensus().clone(),
                    local_transactions: local_transactions.clone(),
                    local,
                    link,
                    config: template,
                    price,
                    mine: args.mine,
                    datasets: datasets.clone(),
                },
                node.task_executor(),
            )?;
            spawn_cpu_miner(
                &args,
                &handle,
                datasets,
                node.task_executor(),
                #[cfg(any(test, feature = "test-utils"))]
                cpu_miner,
            );

            // The mining methods over Reth's stubs: in `eth` always, `miner_setGasPrice` with
            // `miner`.
            let rpc = handle.rpc(node.pool().clone(), local_transactions);
            ctx.modules.add_or_replace_if_module_configured(RethRpcModule::Eth, rpc.eth_module())?;
            ctx.modules
                .add_or_replace_if_module_configured(RethRpcModule::Miner, rpc.miner_module())?;

            // `pending` answers the template; Reth's methods answer every other block.
            let reth = ctx
                .modules
                .methods_by(|name| name == GET_BLOCK_BY_NUMBER || name == GET_HEADER_BY_NUMBER);
            if reth.method_names().next().is_some() {
                let converter = ctx.registry.eth_api().converter().clone();
                let pending = pending_block_module(reth, handle.current_template(), converter);
                ctx.modules.add_or_replace_if_module_configured(RethRpcModule::Eth, pending)?;
            }
            // `eth_syncing` from the driver's view, and the engine's side blocks by hash.
            let reth = ctx
                .modules
                .methods_by(|name| name == "eth_syncing" || name == "eth_getBlockByHash");
            if reth.method_names().next().is_some() {
                let provider = ctx.node().provider().clone();
                let syncing = syncing_module(reth.clone(), sync_view, provider);
                ctx.modules.add_or_replace_if_module_configured(RethRpcModule::Eth, syncing)?;
                let converter = ctx.registry.eth_api().converter().clone();
                let convert = move |block: &RecoveredBlock<Block>, full: bool| {
                    let block = block
                        .clone_into_rpc_block(
                            full.into(),
                            |tx, info| converter.fill(tx, info),
                            |header, size| converter.convert_header(header, Some(size)),
                        )
                        .map_err(ErrorObjectOwned::from)?;
                    serde_json::to_value(block).map_err(|err| {
                        ErrorObjectOwned::owned(INTERNAL_ERROR_CODE, err.to_string(), None::<()>)
                    })
                };
                let by_hash = block_by_hash_module(reth, recent, convert);
                ctx.modules.add_or_replace_if_module_configured(RethRpcModule::Eth, by_hash)?;
            }
            #[cfg(any(test, feature = "test-utils"))]
            {
                *mining.lock().unwrap_or_else(PoisonError::into_inner) = Some(handle);
            }
            Ok(())
        })
    }
}

/// The dataset store of `--ethash.*`, shared by the submitter and the CPU miner.
fn dataset_store(args: &EtcArgs, chain: &EtcChainSpec) -> DatasetStore {
    let flags = &args.cpu_miner;
    let schedule = EpochSchedule::new(chain.ecip1099_block());
    DatasetStore::new(&flags.dagdir, flags.dags_in_mem, flags.dags_on_disk, schedule)
}

/// Starts the CPU miner over `handle` and `store` (the submitter's, built with `--mine`) with
/// `--miner.threads` above 0, and stops it at the node's graceful shutdown. Tests read
/// `running`.
fn spawn_cpu_miner(
    args: &EtcArgs,
    handle: &MiningHandle,
    store: Option<DatasetStore>,
    executor: &reth_tasks::TaskExecutor,
    #[cfg(any(test, feature = "test-utils"))]
    running: Arc<AtomicBool>,
) {
    let threads = args.cpu_miner_threads();
    let Some(store) = store.filter(|_| threads > 0) else { return };
    let miner = CpuMiner::spawn(
        &args.cpu_miner,
        handle.current_work(),
        handle.submitter(),
        handle.local_rate(),
        store,
    );
    if !miner.is_running() {
        return;
    }
    #[cfg(any(test, feature = "test-utils"))]
    running.store(true, Ordering::Release);
    executor.spawn_with_graceful_shutdown_signal(|shutdown| async move {
        let guard = shutdown.await;
        // Joining the loop thread blocks until its running search ends, so off the async workers.
        if reth_tasks::spawn_blocking(move || miner.stop()).await.is_err() {
            warn!(target: "etc::cpu_miner", "CPU miner stop panicked");
        }
        #[cfg(any(test, feature = "test-utils"))]
        running.store(false, Ordering::Release);
        drop(guard);
    });
}

/// The add-ons of the ETC node: the `eth` API with `totalDifficulty`, `net_version` answering the
/// network id, the mining methods and the `PoW` payload validator. No consensus layer calls the
/// auth server, so it is off unless `--disable-auth-server=false` (an empty `engine` namespace).
pub type EtcAddOns<N> =
    RpcAddOns<N, EtcEthApiBuilder, EtcPayloadValidatorBuilder, NoopEngineApiBuilder>;

/// Builds the [`EtcEvmConfig`] component.
#[derive(Debug, Default, Clone, Copy)]
#[non_exhaustive]
pub struct EtcExecutorBuilder;

impl<N> ExecutorBuilder<N> for EtcExecutorBuilder
where
    N: FullNodeTypes<Types: NodeTypes<ChainSpec = EtcChainSpec, Primitives = EthPrimitives>>,
{
    type EVM = EtcEvmConfig;

    async fn build_evm(self, ctx: &BuilderContext<N>) -> eyre::Result<Self::EVM> {
        Ok(EtcEvmConfig::new(ctx.chain_spec()))
    }
}

/// Builds the ETC network: Reth's `NetworkBuilder` over `etc_network::build_network`. This type
/// only resolves the node's [`SharedConsensus`] and the slot of [`PowNetworks`] it leaves the
/// block import's handles in.
#[derive(Debug, Clone)]
pub struct EtcNetworkBuilder {
    consensus: SharedConsensus,
    networks: PowNetworks,
}

impl EtcNetworkBuilder {
    /// Creates a network builder that validates announced blocks with `consensus` and leaves the
    /// handles the driver needs in `networks`.
    pub const fn new(consensus: SharedConsensus, networks: PowNetworks) -> Self {
        Self { consensus, networks }
    }
}

impl<N, Pool> NetworkBuilder<N, Pool> for EtcNetworkBuilder
where
    N: FullNodeTypes<Types: NodeTypes<ChainSpec = EtcChainSpec, Primitives = EthPrimitives>>,
    Pool:
        TransactionPool<Transaction: PoolTransaction<Consensus = TxTy<N::Types>>> + Unpin + 'static,
{
    type Network = EtcNetwork<NetworkHandle<EtcNetworkPrimitives<Pool>>, N::Provider>;

    async fn build_network(
        self,
        ctx: &BuilderContext<N>,
        pool: Pool,
    ) -> eyre::Result<Self::Network> {
        let consensus = self.consensus.get_or_init(ctx.chain_spec(), ctx.head().number);
        etc_network::build_network(ctx, pool, consensus, &self.networks).await
    }
}

/// Installs the [`EtcConsensus`] shared with the network component and gives it the node's
/// provider as the source of canonical ancestors for the uncle rules.
#[derive(Debug, Clone)]
pub struct EtcConsensusBuilder {
    consensus: SharedConsensus,
}

impl EtcConsensusBuilder {
    /// Creates a builder that installs `consensus`.
    pub const fn new(consensus: SharedConsensus) -> Self {
        Self { consensus }
    }
}

impl<N> ConsensusBuilder<N> for EtcConsensusBuilder
where
    N: FullNodeTypes<Types: NodeTypes<ChainSpec = EtcChainSpec, Primitives = EthPrimitives>>,
{
    type Consensus = Arc<EtcConsensus<EtcChainSpec>>;

    async fn build_consensus(self, ctx: &BuilderContext<N>) -> eyre::Result<Self::Consensus> {
        let consensus = self.consensus.get_or_init(ctx.chain_spec(), ctx.head().number);
        install_ancestor_lookup(&consensus, ctx.provider().clone());
        Ok(consensus)
    }
}

/// Installs on `consensus` the [`AncestorLookup`] over `provider`, the canonical ancestors of the
/// uncle rules. A provider error counts as "not found". Used by the node and by
/// `retc import-checked`.
pub(crate) fn install_ancestor_lookup<P>(consensus: &EtcConsensus<EtcChainSpec>, provider: P)
where
    P: BlockReader<Block = Block> + Send + Sync + 'static,
{
    consensus
        .set_ancestor_lookup(AncestorLookup::new(move |hash| canonical_ancestor(&provider, hash)));
}

/// The block with `hash` as the uncle rules need it, read from `provider`: the body of the
/// [`AncestorLookup`] [`EtcConsensusBuilder`] installs. `None` for a missing block or a failed
/// read (the consensus reports it as transient). Runs on a validating thread, so the read may
/// block.
fn canonical_ancestor<P: BlockReader<Block = Block>>(
    provider: &P,
    hash: B256,
) -> Option<(SealedHeader, Vec<Header>)> {
    let Block { header, body } = provider.block(hash.into()).ok().flatten()?;
    Some((SealedHeader::new(header, hash), body.ommers))
}

/// One [`EtcConsensus`] for the consensus and network components of a node, built by whichever of
/// the two is built first (it needs the chain spec of [`BuilderContext`]), so the Etchash epoch
/// caches (16 to 67 MiB each) exist once.
#[derive(Debug, Clone)]
pub struct SharedConsensus {
    seal_check_interval: u64,
    seal_check_full_from: Option<u64>,
    /// The node's required blocks, the one set the consensus holds every header to.
    required: RequiredBlocks,
    consensus: Arc<OnceLock<Arc<EtcConsensus<EtcChainSpec>>>>,
    /// Whether the consensus is built [`EtcConsensus::without_content_rules`].
    #[cfg(any(test, feature = "test-utils"))]
    lax_content: bool,
}

impl SharedConsensus {
    /// Creates the slot for a consensus with the given seal-check args that holds every header to
    /// `required`, the node's one set.
    pub fn new(
        seal_check_interval: u64,
        seal_check_full_from: Option<u64>,
        required: RequiredBlocks,
    ) -> Self {
        Self {
            seal_check_interval,
            seal_check_full_from,
            required,
            consensus: Arc::new(OnceLock::new()),
            #[cfg(any(test, feature = "test-utils"))]
            lax_content: false,
        }
    }

    /// The seal policy these args describe: an interval of 0 or 1 verifies every seal, otherwise
    /// seals below `full_from` are sampled one in `interval`. `full_from` defaults to the launch
    /// `head`, so without it sampling never applies (`EtcArgs::validate` makes the flag mandatory).
    const fn policy(&self, head: u64) -> SealCheckPolicy {
        if self.seal_check_interval <= 1 {
            SealCheckPolicy::Full
        } else {
            SealCheckPolicy::Sampled {
                interval: self.seal_check_interval,
                full_from: match self.seal_check_full_from {
                    Some(block) => block,
                    None => head,
                },
            }
        }
    }

    /// Returns the consensus, building it for `chain_spec` on the first call. Every component
    /// of a node is built with the same chain spec and head, so later calls return the same
    /// instance.
    pub fn get_or_init(
        &self,
        chain_spec: Arc<EtcChainSpec>,
        head: u64,
    ) -> Arc<EtcConsensus<EtcChainSpec>> {
        self.consensus
            .get_or_init(|| {
                let consensus = EtcConsensus::with_required(chain_spec, self.required.clone());
                #[cfg(any(test, feature = "test-utils"))]
                let consensus = if self.lax_content {
                    consensus.without_content_rules()
                } else {
                    consensus
                };
                Arc::new(consensus.with_seal_policy(self.policy(head)))
            })
            .clone()
    }
}

#[cfg(any(test, feature = "test-utils"))]
impl EtcNode {
    /// The mining service of the launched node: its work, the way in for solutions and the
    /// local hash rate. `None` before the add-ons start it, or for a node not built by
    /// [`compose`]. Clones of the node share it. Tests only.
    pub fn mining_handle(&self) -> Option<MiningHandle> {
        self.mining.lock().unwrap_or_else(PoisonError::into_inner).clone()
    }

    /// This node with a consensus that skips the rules of a block's own content (signatures,
    /// chain ids, uncles), so it holds and serves blocks every other node refuses. Tests only.
    #[must_use]
    pub const fn without_content_rules(mut self) -> Self {
        self.lax_content = true;
        self
    }

    /// Whether the launched node runs the CPU miner: `--mine` with `--miner.threads` above 0.
    /// Tests only.
    pub fn cpu_miner_running(&self) -> bool {
        self.cpu_miner.load(Ordering::Acquire)
    }

    /// Replaces the slot of the network handles, for nodes that share one process (the e2e tests;
    /// the slot tells them apart by data directory).
    #[must_use]
    pub fn with_networks(mut self, networks: PowNetworks) -> Self {
        self.networks = networks;
        self
    }

    /// Returns the miner's minimum gas price cell the pool reads. Clones of the node share it.
    /// Tests only.
    pub fn miner_gas_price(&self) -> MinerGasPrice {
        self.gas_price.clone()
    }
}

/// A node that requires nothing and verifies every seal; only Reth's e2e harness needs `Default`.
/// `retc node` builds its node with [`EtcNode::new`].
#[cfg(any(test, feature = "test-utils"))]
impl Default for EtcNode {
    fn default() -> Self {
        let args = EtcArgs::default();
        let config = args.mining_config(None, 0).expect("a node that does not mine");
        Self::new(args, config, RequiredBlocks::none())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_consensus::{proofs::calculate_ommers_root, EMPTY_ROOT_HASH};
    use alloy_primitives::U256;
    use clap::Parser;
    use etc_chainspec::{CLASSIC, MORDOR};
    use alloy_eips::BlockNumHash;
    use etc_consensus::{
        test_utils::{test_consensus, valid_chain, STEADY_BLOCK_TIME},
        uncles::UncleError,
        EtcConsensusError,
    };
    use etc_engine::test_utils::{
        insert_canonical, insert_canonical_blocks, test_factory, TestFactory,
    };
    use reth_chainspec::EthChainSpec;
    use reth_consensus::{Consensus, ConsensusError, FullConsensus};
    use reth_ethereum_primitives::BlockBody;
    use reth_execution_types::BlockExecutionResult;
    use reth_primitives_traits::{RecoveredBlock, SealedBlock};
    use std::assert_matches;
    use std::slice;

    #[derive(Debug, Parser)]
    struct Cmd {
        #[command(flatten)]
        etc: EtcArgs,
    }

    fn parse(args: &[&str]) -> EtcArgs {
        Cmd::parse_from(std::iter::once("retc").chain(args.iter().copied())).etc
    }

    /// A slot that requires nothing, for the tests of the seal policy.
    fn shared(interval: u64, full_from: Option<u64>) -> SharedConsensus {
        SharedConsensus::new(interval, full_from, RequiredBlocks::none())
    }

    /// Serialises the tests that set `RETC_NO_CHECKPOINT`, which clap reads in every `parse`, so
    /// the one that sets it never shows a disabled checkpoint to another that depends on it.
    static TEST_ENV: std::sync::Mutex<()> = std::sync::Mutex::new(());

    #[test]
    fn shared_consensus_policy() {
        // An interval of 0 or 1 verifies every seal, whatever else is given.
        for interval in [0, 1] {
            assert_eq!(shared(interval, None).policy(500), SealCheckPolicy::Full);
            assert_eq!(
                shared(interval, Some(10)).policy(500),
                SealCheckPolicy::Full
            );
        }

        // Without `full_from`, sampling stops at the node's head at launch.
        let at_head = shared(100, None).policy(19_000_000);
        assert_eq!(at_head, SealCheckPolicy::Sampled { interval: 100, full_from: 19_000_000 });
        assert!(!at_head.should_check(18_999_999));
        assert!(at_head.should_check(19_000_000));
        assert!(at_head.should_check(19_000_001));
        // On a fresh node (head 0) every seal is verified: the sampling flag does nothing.
        let fresh = shared(100, None).policy(0);
        assert!(fresh.should_check(1) && fresh.should_check(12_345));

        // An explicit `full_from` is used as given, whatever the head.
        let explicit = shared(100, Some(19_000_000)).policy(500);
        assert_eq!(explicit, SealCheckPolicy::Sampled { interval: 100, full_from: 19_000_000 });
        assert!(!explicit.should_check(18_999_999));
        assert!(explicit.should_check(19_000_000));
        assert!(explicit.should_check(18_999_900));
    }

    #[test]
    fn an_interval_above_one_requires_full_from() {
        // Defaults and interval 1 (or 0) verify every seal and need nothing else.
        assert!(parse(&[]).validate().is_ok());
        assert!(parse(&["--etc.seal-check-interval", "0"]).validate().is_ok());
        assert!(parse(&["--etc.seal-check-interval", "1"]).validate().is_ok());
        assert!(parse(&["--etc.seal-check-full-from", "5"]).validate().is_ok());

        // An interval above 1 without `full_from` is refused with a message naming the flags.
        let err = parse(&["--etc.seal-check-interval", "2"]).validate().unwrap_err().to_string();
        assert!(err.contains("--etc.seal-check-interval 2"), "{err}");
        assert!(err.contains("--etc.seal-check-full-from"), "{err}");
        assert!(parse(&["--etc.seal-check-interval", "100"]).validate().is_err());

        // With `full_from`, including block 0, it is accepted.
        for full_from in ["0", "19000000"] {
            let args =
                parse(&["--etc.seal-check-interval", "100", "--etc.seal-check-full-from", full_from]);
            assert!(args.validate().is_ok());
        }
    }

    #[test]
    fn the_built_in_checkpoint_is_disabled_by_a_flag_or_the_environment() {
        // `TEST_ENV` serialises the tests that read or set `RETC_NO_CHECKPOINT`; the others look
        // at no field it changes.
        let _env = TEST_ENV.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        // SAFETY: serialised by `TEST_ENV` with every test that depends on the variable.
        unsafe { std::env::remove_var("RETC_NO_CHECKPOINT") };
        assert!(parse(&["--etc.no-checkpoint"]).no_checkpoint);
        // The flag takes no value and `validate` has nothing to say about it.
        assert!(parse(&["--etc.no-checkpoint"]).validate().is_ok());
        unsafe { std::env::set_var("RETC_NO_CHECKPOINT", "1") };
        let from_environment = parse(&[]).no_checkpoint;
        unsafe { std::env::remove_var("RETC_NO_CHECKPOINT") };
        assert!(from_environment);
        assert!(!parse(&[]).no_checkpoint);
    }

    #[test]
    fn shared_consensus_is_built_once() {
        let shared = shared(1, None);
        // The clone the other component holds sees the same instance, whatever spec it passes.
        let other_component = shared.clone();
        let first = shared.get_or_init(MORDOR.clone(), 0);
        let second = other_component.get_or_init(CLASSIC.clone(), 0);
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(first.chain_spec().chain_id(), MORDOR.chain_id());
    }

    /// The set `retc node` builds from Mordor's pins and checkpoint and the operator's `operator`
    /// blocks (`disabled` for `--etc.no-checkpoint`), as [`launch`] builds it.
    fn node_set(disabled: bool, operator: &[BlockNumHash]) -> RequiredBlocks {
        RequiredBlocks::from_sources(&**MORDOR, disabled, operator.iter().copied()).unwrap().0
    }

    #[test]
    fn the_shared_consensus_requires_exactly_the_set_it_is_given() {
        // The production wiring is `launch` -> `EtcNode::new(.., set)` -> `components()` ->
        // `SharedConsensus::new(.., set)` -> `get_or_init` -> `EtcConsensus::with_required`. This
        // pins the last links: the consensus both components get holds the node's set, not what
        // the chain spec alone gives (which would drop the operator's blocks).
        let operator = [BlockNumHash::new(77, B256::repeat_byte(0x77))];
        let chain_spec_alone = node_set(false, &[]);
        for (name, set) in [
            ("with an operator pair", node_set(false, &operator)),
            ("with the checkpoint disabled", node_set(true, &[])),
            ("with both", node_set(true, &operator)),
            ("empty", RequiredBlocks::none()),
        ] {
            let shared = SharedConsensus::new(1, None, set.clone());
            let consensus = shared.get_or_init(MORDOR.clone(), 0);
            assert_eq!(consensus.required_blocks(), &set, "{name}");
        }
        // The sets above differ from what the chain spec alone gives, so the check has teeth: an
        // operator pair is in the consensus, a disabled checkpoint is out of it.
        let checkpoint = MORDOR.params.checkpoint.expect("Mordor has a checkpoint");
        let with_operator = SharedConsensus::new(1, None, node_set(false, &operator))
            .get_or_init(MORDOR.clone(), 0);
        assert_ne!(with_operator.required_blocks(), &chain_spec_alone);
        assert_eq!(with_operator.required_blocks().at(77), Some(operator[0].hash));
        assert_eq!(with_operator.required_blocks().at(checkpoint.0), Some(checkpoint.1));
        let without_checkpoint =
            SharedConsensus::new(1, None, node_set(true, &[])).get_or_init(MORDOR.clone(), 0);
        assert_ne!(without_checkpoint.required_blocks(), &chain_spec_alone);
        assert_eq!(without_checkpoint.required_blocks().at(checkpoint.0), None);
        // The ladder goes with the checkpoint.
        let rungs = &MORDOR.params.checkpoint_ladder;
        assert!(!rungs.is_empty());
        for (number, _) in rungs {
            assert_eq!(without_checkpoint.required_blocks().at(*number), None);
            assert!(with_operator.required_blocks().at(*number).is_some());
        }
        assert_eq!(
            without_checkpoint.required_blocks().len(),
            chain_spec_alone.len() - 1 - rungs.len()
        );
    }

    #[test]
    fn both_components_of_the_node_share_one_consensus_with_the_nodes_set() {
        // The consensus and the network component hold clones of one slot (`components()`), so
        // whichever calls `get_or_init` first builds the consensus both use, with the same set.
        let set = node_set(true, &[BlockNumHash::new(5, B256::repeat_byte(5))]);
        let slot = SharedConsensus::new(1, None, set.clone());
        let (consensus_component, network_component) = (slot.clone(), slot);
        let first = network_component.get_or_init(MORDOR.clone(), 0);
        let second = consensus_component.get_or_init(MORDOR.clone(), 0);
        assert!(Arc::ptr_eq(&first, &second));
        assert_eq!(second.required_blocks(), &set);
    }

    #[test]
    fn the_node_type_carries_the_set_it_is_built_with() {
        // `EtcNode::components` needs a launched node and Reth's `FullNode` has no handle to the
        // consensus, so neither a unit nor an e2e test can read it. This pins the constructor,
        // which has no way to build a node without a set.
        let set = node_set(false, &[BlockNumHash::new(9, B256::repeat_byte(9))]);
        let args = EtcArgs::default();
        let config = args.mining_config(None, 0).unwrap();
        let node = EtcNode::new(args, config, set.clone());
        assert_eq!(node.required, set);
    }

    /// A chain of ten canonical blocks in a test database, the consensus of the tests with the
    /// node's ancestor lookup installed over it, and an uncle of block 10: a sibling of block 7,
    /// the child of block 6, valid by the parent rules.
    struct UncleNode {
        consensus: Arc<EtcConsensus<EtcChainSpec>>,
        factory: TestFactory,
        canonical: Vec<SealedHeader>,
        uncle: Header,
    }

    impl UncleNode {
        /// Builds the node. The lookup is [`canonical_ancestor`] over the database, as
        /// [`EtcConsensusBuilder`] installs it, and the consensus has never validated a block,
        /// so every ancestor it needs comes from the provider.
        fn new() -> Self {
            let consensus = test_consensus();
            let factory = test_factory();
            let canonical = valid_chain(None, 10, STEADY_BLOCK_TIME, 0);
            insert_canonical(&factory, &canonical);
            let provider = factory.clone();
            consensus.set_ancestor_lookup(AncestorLookup::new(move |hash| {
                canonical_ancestor(&provider, hash)
            }));
            let uncle = valid_chain(Some(&canonical[6]), 1, STEADY_BLOCK_TIME, 1).remove(0);
            assert_eq!(uncle.number, 7);
            assert_ne!(uncle.hash(), canonical[7].hash());
            assert_eq!(uncle.difficulty, canonical[7].difficulty);
            Self { consensus, factory, canonical, uncle: uncle.unseal() }
        }

        /// A block on `parent` carrying `uncles`, whose header obeys every rule the post-execution
        /// check applies to an empty block (difficulty, ommers root, empty receipts).
        fn block_on(&self, parent: &SealedHeader, uncles: Vec<Header>) -> SealedBlock<Block> {
            let timestamp = parent.timestamp + STEADY_BLOCK_TIME;
            let header = Header {
                number: parent.number + 1,
                parent_hash: parent.hash(),
                timestamp,
                difficulty: self.consensus.next_difficulty(parent.header(), timestamp),
                gas_limit: parent.gas_limit,
                ommers_hash: calculate_ommers_root(&uncles),
                transactions_root: EMPTY_ROOT_HASH,
                receipts_root: EMPTY_ROOT_HASH,
                ..Default::default()
            };
            SealedBlock::seal_slow(Block {
                header,
                body: BlockBody { transactions: Vec::new(), ommers: uncles, withdrawals: None },
            })
        }

        /// Runs the post-execution validation, where the uncle ancestry rules run, with an empty
        /// execution result: the blocks of these tests have no transactions.
        fn post_validate(&self, block: &SealedBlock<Block>) -> Result<(), ConsensusError> {
            let recovered = RecoveredBlock::new_sealed(block.clone(), Vec::new());
            let result = BlockExecutionResult::default();
            self.consensus.validate_block_post_execution(&recovered, &result, None, None)
        }
    }

    /// The ETC error inside a consensus error.
    fn etc_error(err: &ConsensusError) -> &EtcConsensusError {
        err.downcast_other_ref().unwrap_or_else(|| panic!("not an ETC error: {err}"))
    }

    #[test]
    fn the_ancestor_lookup_reads_the_block_and_its_uncles_from_the_provider() {
        let node = UncleNode::new();
        let uncle = node.uncle.clone();
        let tip = &node.canonical[9];
        let with_uncle = node.block_on(tip, vec![uncle.clone()]);
        insert_canonical_blocks(&node.factory, slice::from_ref(&with_uncle.clone_block()));

        // A canonical block comes back sealed with the hash asked for, and its uncles.
        let (header, ommers) = canonical_ancestor(&node.factory, with_uncle.hash()).unwrap();
        assert_eq!((header.hash(), header.number), (with_uncle.hash(), 10));
        assert_eq!(ommers, [uncle]);
        let (header, ommers) = canonical_ancestor(&node.factory, tip.hash()).unwrap();
        assert_eq!(header, *tip);
        assert!(ommers.is_empty());

        // A block the provider does not have is `None`.
        assert!(canonical_ancestor(&node.factory, B256::repeat_byte(0x99)).is_none());
    }

    #[test]
    fn a_valid_uncle_with_its_parent_found_only_through_the_provider_is_accepted() {
        let node = UncleNode::new();
        // Block 10 on block 9 with a sibling of block 7 as its uncle: the uncle's parent, block 6,
        // is one of the seven nearest ancestors, and only the provider has any of them.
        let block = node.block_on(&node.canonical[9], vec![node.uncle.clone()]);

        node.post_validate(&block).unwrap();
    }

    #[test]
    fn an_uncle_included_a_second_time_is_rejected() {
        let node = UncleNode::new();
        let first = node.block_on(&node.canonical[9], vec![node.uncle.clone()]);
        // Block 10 becomes canonical, with the uncle in its body in the database. It is not
        // validated here: that would put it in the consensus cache, ahead of the provider.
        insert_canonical_blocks(&node.factory, slice::from_ref(&first.clone_block()));

        // Block 11 includes it again: the provider returns block 10's uncles with the ancestor.
        let second = node.block_on(first.sealed_header(), vec![node.uncle.clone()]);
        let err = node.post_validate(&second).unwrap_err();

        assert!(!Consensus::<Block>::is_transient_error(&*node.consensus, &err));
        assert_matches!(
            etc_error(&err),
            EtcConsensusError::Uncle(UncleError::Duplicate { hash })
                if *hash == node.uncle.hash_slow()
        );
    }

    #[test]
    fn an_uncle_whose_difficulty_does_not_follow_from_its_parent_is_rejected() {
        let node = UncleNode::new();
        let difficulty = node.uncle.difficulty + U256::from(1);
        let forged = Header { difficulty, ..node.uncle.clone() };
        let block = node.block_on(&node.canonical[9], vec![forged.clone()]);

        let err = node.post_validate(&block).unwrap_err();

        assert!(!Consensus::<Block>::is_transient_error(&*node.consensus, &err));
        assert_matches!(
            etc_error(&err),
            EtcConsensusError::UncleHeader { hash, source }
                if *hash == forged.hash_slow()
                    && matches!(etc_error(source), EtcConsensusError::DifficultyMismatch { .. })
        );
    }

    #[test]
    fn an_ancestor_missing_from_the_provider_makes_the_block_transiently_unavailable() {
        let node = UncleNode::new();
        // Block 10 is not in the database, so block 11 on top of it cannot walk its ancestry.
        let missing = valid_chain(node.canonical.last(), 1, STEADY_BLOCK_TIME, 2).remove(0);
        let block = node.block_on(&missing, vec![node.uncle.clone()]);

        let err = node.post_validate(&block).unwrap_err();

        assert_matches!(
            etc_error(&err),
            EtcConsensusError::UncleAncestorsUnavailable { block: b, missing: m }
                if *b == block.hash() && *m == missing.hash()
        );
        // Neither accepted nor cached as invalid: Reth tries again.
        assert!(Consensus::<Block>::is_transient_error(&*node.consensus, &err));
    }

    /// A launched node answers `eth_gasPrice` and `eth_maxPriorityFeePerGas` with the oracle's
    /// default, 1 gwei, at genesis.
    #[tokio::test(flavor = "multi_thread")]
    async fn eth_gas_price_answers_one_gwei_at_genesis() -> eyre::Result<()> {
        use alloy_chains::Chain;
        use alloy_genesis::Genesis;
        use alloy_primitives::U256;
        use alloy_provider::Provider;
        use etc_chainspec::{EtcForkBlocks, EtcParams};
        use etc_engine::engine_tree_config;
        use reth_e2e_test_utils::E2ETestSetupBuilder;
        use reth_node_core::args::RpcServerArgs;

        reth_tracing::init_test_tracing();
        let mut genesis = Genesis::default().with_gas_limit(8_000_000).with_timestamp(1_700_000_000);
        genesis.config.chain_id = 61_000;
        let forks = EtcForkBlocks { homestead: Some(0), ..Default::default() };
        let params = EtcParams { network_id: 61_001, ..Default::default() };
        let chain = Arc::new(EtcChainSpec::new(Chain::from_id(61_000), genesis, forks, params));
        let (node, _wallet) = E2ETestSetupBuilder::<EtcNode>::new(1, chain)
            .with_tree_config_modifier(engine_tree_config)
            .with_rpc_modifier(|rpc| RpcServerArgs { disable_auth_server: true, ..rpc })
            .with_node_builder_modifier(|builder| {
                create_tables(&mut builder.adapter.database.db().clone())
                    .expect("the ETC tables are created");
                builder
            })
            .build_single()
            .await?;
        let rpc = node.rpc_provider();
        for method in ["eth_gasPrice", "eth_maxPriorityFeePerGas"] {
            let price: U256 = rpc.raw_request(method.into(), ()).await?;
            assert_eq!(price, U256::from(etc_mining::config::DEFAULT_GAS_PRICE), "{method}");
        }
        Ok(())
    }

    /// The mining wiring on launched nodes, each with its driver as `retc node` starts it.
    mod mining {
        use super::*;
        use alloy_chains::Chain;
        use alloy_consensus::{SignableTransaction, TxLegacy};
        use alloy_eips::eip2718::{Decodable2718, Encodable2718};
        use alloy_genesis::{Genesis, GenesisAccount};
        use alloy_network::TxSignerSync;
        use alloy_primitives::{address, TxKind};
        use alloy_provider::Provider;
        use etc_chainspec::{EtcForkBlocks, EtcParams};
        use etc_engine::engine_tree_config;
        use reth_e2e_test_utils::{wallet::test_signer, E2ETestSetupBuilder, NodeHelperType};
        use reth_ethereum_primitives::PooledTransactionVariant;
        use reth_node_core::{args::RpcServerArgs, node_config::NodeConfig};
        use reth_rpc_server_types::RpcModuleSelection;
        use reth_primitives_traits::SignedTransaction;
        use reth_transaction_pool::{
            error::{InvalidPoolTransactionError, PoolErrorKind},
            EthPooledTransaction,
        };
        use serde_json::{json, Value};
        use std::{sync::Mutex, time::Duration};

        const CHAIN_ID: u64 = 61_000;
        const GWEI: u128 = 1_000_000_000;
        const ETHERBASE: Address = address!("0x00000000000000000000000000000000000000e7");
        const METHOD_NOT_FOUND: i64 = -32601;

        type TestNode = NodeHelperType<EtcNode>;

        /// A custom chain with Homestead at genesis, a gas limit of 8,000,000 and the first test
        /// signer funded.
        fn chain() -> Arc<EtcChainSpec> {
            let funded = GenesisAccount::default().with_balance(U256::from(10u128.pow(21)));
            let mut genesis = Genesis::default()
                .with_gas_limit(8_000_000)
                .with_timestamp(1_700_000_000)
                .extend_accounts([(test_signer(0).address(), funded)]);
            genesis.config.chain_id = CHAIN_ID;
            let forks = EtcForkBlocks { homestead: Some(0), ..Default::default() };
            let params = EtcParams { network_id: CHAIN_ID + 1, ..Default::default() };
            Arc::new(EtcChainSpec::new(Chain::from_id(CHAIN_ID), genesis, forks, params))
        }

        /// Launches a node from the `retc node` flags `flags`, composed as `launch` does, with
        /// `modify` applied to its configuration. Returns the node and its node type, which
        /// holds the mining handle and the price cell.
        async fn launch(
            flags: &[&str],
            modify: impl Fn(NodeConfig<EtcChainSpec>) -> NodeConfig<EtcChainSpec>
                + Send
                + Sync
                + 'static,
        ) -> eyre::Result<(TestNode, EtcNode)> {
            reth_tracing::init_test_tracing();
            let args = parse(flags);
            args.validate()?;
            // Built once from the configuration the node gets, as `launch` builds it.
            let gas_limit = modify(NodeConfig::new(chain())).builder.gas_limit;
            let mining = args.mining_config(gas_limit, CHAIN_ID)?;
            let EtcLaunch { node, driver, backfill } =
                compose(
                    args,
                    mining,
                    RequiredBlocks::none(),
                    Wiring::Alone { trusted: RequiredBlocks::none() },
                );
            let (driver, backfill) = (Mutex::new(Some(driver)), Mutex::new(Some(backfill)));
            let etc_node = node.clone();
            let (test_node, _wallet) = E2ETestSetupBuilder::<EtcNode>::new(1, chain())
                .with_node(move |_| node.clone())
                .with_backfill(move |config| {
                    let etl_dir = config.datadir().data_dir().join("etl-tmp");
                    backfill.lock().unwrap().take().expect("one node").build(etl_dir)
                })
                .with_tree_config_modifier(engine_tree_config)
                .with_rpc_modifier(|rpc| RpcServerArgs { disable_auth_server: true, ..rpc })
                .with_node_config_modifier(modify)
                .with_node_builder_modifier(move |builder| {
                    create_tables(&mut builder.adapter.database.db().clone())
                        .expect("the ETC tables are created");
                    let driver = driver.lock().unwrap().take().expect("one node");
                    builder.on_node_started(driver.hook())
                })
                .build_single()
                .await?;
            Ok((test_node, etc_node))
        }

        /// The node's configuration unchanged.
        fn as_is(config: NodeConfig<EtcChainSpec>) -> NodeConfig<EtcChainSpec> {
            config
        }

        /// HTTP serves only `modules`.
        fn http_api(
            modules: &'static str,
        ) -> impl Fn(NodeConfig<EtcChainSpec>) -> NodeConfig<EtcChainSpec> + Send + Sync + 'static
        {
            move |mut config| {
                config.rpc.http_api = Some(modules.parse::<RpcModuleSelection>().unwrap());
                config
            }
        }

        /// The answer to `method`, or the error's code and message.
        async fn call(
            node: &TestNode,
            method: &'static str,
            params: Value,
        ) -> Result<Value, (i64, String)> {
            node.rpc_provider()
                .raw_request::<_, Value>(method.into(), params)
                .await
                .map_err(|err| {
                    let resp = err.as_error_resp().unwrap_or_else(|| panic!("{method}: {err}"));
                    (resp.code, resp.message.to_string())
                })
        }

        /// Waits for the template service to publish a template.
        async fn template(node: &EtcNode) -> etc_mining::work::Template {
            let handle = node.mining_handle().expect("the add-ons started mining");
            let mut slot = handle.current_template();
            tokio::time::timeout(Duration::from_secs(60), slot.wait_for(Option::is_some))
                .await
                .expect("a template within a minute")
                .unwrap()
                .clone()
                .unwrap()
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn six_eth_mining_methods_and_set_gas_price_are_replaced_not_duplicated(
        ) -> eyre::Result<()> {
            // Every module but `testing`, so `miner` too; a duplicate name would
            // have failed the launch.
            let (node, _) = launch(&[], as_is).await?;
            let id = B256::repeat_byte(1);
            let no_work = (-32000, "no mining work available yet".to_owned());
            let no_etherbase = (-32000, "etherbase must be explicitly specified".to_owned());
            assert_eq!(call(&node, "eth_getWork", json!([])).await, Err(no_work));
            let params = json!(["0x0000000000000000", id, B256::ZERO]);
            assert_eq!(call(&node, "eth_submitWork", params).await, Ok(json!(false)));
            let params = json!(["0x10", id]);
            assert_eq!(call(&node, "eth_submitHashrate", params).await, Ok(json!(true)));
            assert_eq!(call(&node, "eth_hashrate", json!([])).await, Ok(json!("0x10")));
            assert_eq!(call(&node, "eth_getHashrate", json!([])).await, Ok(json!(16)));
            assert_eq!(call(&node, "eth_mining", json!([])).await, Ok(json!(false)));
            for coinbase in ["eth_coinbase", "eth_etherbase"] {
                assert_eq!(call(&node, coinbase, json!([])).await, Err(no_etherbase.clone()));
            }
            assert_eq!(
                call(&node, "miner_setGasPrice", json!(["0x3b9aca00"])).await,
                Ok(json!(true))
            );
            Ok(())
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn miner_set_gas_price_absent_without_the_miner_module() -> eyre::Result<()> {
            let (node, _) = launch(&[], http_api("eth,net,web3")).await?;
            let err = call(&node, "miner_setGasPrice", json!(["0x1"])).await.unwrap_err();
            assert_eq!(err.0, METHOD_NOT_FOUND);
            assert_eq!(call(&node, "eth_getHashrate", json!([])).await, Ok(json!(0)));
            Ok(())
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_node_without_mine_answers_pending_with_a_zero_coinbase_and_serves_no_work(
        ) -> eyre::Result<()> {
            let (node, etc_node) = launch(&[], as_is).await?;
            let template = template(&etc_node).await;
            assert_eq!(template.beneficiary, Address::ZERO);
            assert_eq!(template.number, 1);

            let pending = call(&node, "eth_getBlockByNumber", json!(["pending", false])).await;
            let pending = pending.unwrap();
            assert_eq!(pending["number"], "0x1");
            for unsealed in ["hash", "nonce", "miner", "totalDifficulty"] {
                assert_eq!(pending[unsealed], Value::Null, "{unsealed}");
            }
            assert_eq!(pending["stateRoot"], json!(template.state_root));
            assert_eq!(pending["difficulty"], json!(template.difficulty));
            let header = call(&node, "eth_getHeaderByNumber", json!(["pending"])).await.unwrap();
            assert_eq!(header["number"], "0x1");
            assert_eq!(header["miner"], Value::Null);
            let latest = call(&node, "eth_getBlockByNumber", json!(["latest", false])).await;
            let latest = latest.unwrap();
            assert_eq!(latest["number"], "0x0");
            assert_ne!(latest["hash"], Value::Null);

            // No work and not mining, however long the gate has been open.
            let work = etc_node.mining_handle().unwrap().current_work();
            assert!(work.borrow().is_none());
            let err = call(&node, "eth_getWork", json!([])).await.unwrap_err();
            assert_eq!(err.1, "no mining work available yet");
            assert_eq!(call(&node, "eth_mining", json!([])).await, Ok(json!(false)));
            Ok(())
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn eth_gas_price_default_follows_miner_gasprice() -> eyre::Result<()> {
            let (node, _) = launch(&["--miner.gasprice", "2000000000"], as_is).await?;
            for method in ["eth_gasPrice", "eth_maxPriorityFeePerGas"] {
                let price = call(&node, method, json!([])).await.unwrap();
                assert_eq!(price, json!(U256::from(2 * GWEI)), "{method}");
            }
            // An explicit oracle default wins over the miner's price.
            let (node, _) = launch(&["--miner.gasprice", "2000000000"], |mut config| {
                config.rpc.gas_price_oracle.default_suggested_fee = Some(U256::from(3 * GWEI));
                config
            })
            .await?;
            let price = call(&node, "eth_gasPrice", json!([])).await.unwrap();
            assert_eq!(price, json!(U256::from(3 * GWEI)));
            Ok(())
        }

        /// The encoding of a legacy transfer from the first test signer at `gas_price`.
        fn signed_transfer(gas_price: u128) -> Vec<u8> {
            let mut tx = TxLegacy {
                chain_id: Some(CHAIN_ID),
                gas_limit: 21_000,
                gas_price,
                to: TxKind::Call(Address::repeat_byte(0x42)),
                ..Default::default()
            };
            let signature = test_signer(0).sign_transaction_sync(&mut tx).unwrap();
            tx.into_signed(signature).encoded_2718()
        }

        /// [`signed_transfer`] as a peer delivers it.
        fn remote_transfer(gas_price: u128) -> EthPooledTransaction {
            let tx = PooledTransactionVariant::decode_2718_exact(&signed_transfer(gas_price));
            EthPooledTransaction::from_pooled(tx.unwrap().try_into_recovered().unwrap())
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn an_rpc_transaction_may_pay_zero_and_a_peer_one_may_not() -> eyre::Result<()> {
            let (node, etc_node) = launch(&[], as_is).await?;
            // Without a miner price only the minimal fee holds a peer's transaction back.
            etc_node.miner_gas_price().set(0);
            let err = node.inner.pool.add_external_transaction(remote_transfer(0)).await;
            let err = err.unwrap_err();
            assert!(
                matches!(
                    err.kind,
                    PoolErrorKind::InvalidTransaction(InvalidPoolTransactionError::Underpriced)
                ),
                "{err:?}"
            );
            let raw = alloy_primitives::hex::encode_prefixed(signed_transfer(0));
            assert!(call(&node, "eth_sendRawTransaction", json!([raw])).await.is_ok());
            Ok(())
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn mine_serves_work_and_sets_the_pool_price() -> eyre::Result<()> {
            let etherbase = ETHERBASE.to_string();
            let (node, etc_node) =
                launch(&["--mine", "--miner.etherbase", &etherbase], as_is).await?;
            assert_eq!(etc_node.miner_gas_price().get(), GWEI);
            let pool = &node.inner.pool;
            let err = pool.add_external_transaction(remote_transfer(1)).await.unwrap_err();
            assert!(
                matches!(
                    err.kind,
                    PoolErrorKind::InvalidTransaction(InvalidPoolTransactionError::Underpriced)
                ),
                "{err:?}"
            );
            pool.add_external_transaction(remote_transfer(GWEI)).await?;
            assert_eq!(call(&node, "eth_coinbase", json!([])).await, Ok(json!(ETHERBASE)));

            // The gate opens on the indexed genesis and the node serves work for its etherbase.
            assert_eq!(template(&etc_node).await.beneficiary, ETHERBASE);
            let mut work = etc_node.mining_handle().unwrap().current_work();
            tokio::time::timeout(Duration::from_secs(60), work.wait_for(Option::is_some))
                .await
                .expect("work within a minute")?;
            let got = call(&node, "eth_getWork", json!([])).await.unwrap();
            assert_eq!(got.as_array().map(Vec::len), Some(4));
            assert_eq!(got[3], "0x1");
            assert_eq!(call(&node, "eth_mining", json!([])).await, Ok(json!(true)));

            Ok(())
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_node_without_mine_holds_remote_transactions_to_the_miner_price(
        ) -> eyre::Result<()> {
            let (node, etc_node) = launch(&["--miner.gasprice", "0x77359400"], as_is).await?;
            assert_eq!(etc_node.miner_gas_price().get(), 2 * GWEI);
            let pool = &node.inner.pool;
            let err = pool.add_external_transaction(remote_transfer(GWEI)).await.unwrap_err();
            assert!(
                matches!(
                    err.kind,
                    PoolErrorKind::InvalidTransaction(InvalidPoolTransactionError::Underpriced)
                ),
                "{err:?}"
            );
            pool.add_external_transaction(remote_transfer(2 * GWEI)).await?;
            Ok(())
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn the_etherbase_is_answered_without_mine() -> eyre::Result<()> {
            let etherbase = ETHERBASE.to_string();
            let (node, etc_node) = launch(&["--miner.etherbase", &etherbase], as_is).await?;
            for coinbase in ["eth_coinbase", "eth_etherbase"] {
                assert_eq!(call(&node, coinbase, json!([])).await, Ok(json!(ETHERBASE)));
            }
            assert_eq!(call(&node, "eth_mining", json!([])).await, Ok(json!(false)));
            // The pending block of a node that does not mine has no coinbase.
            assert_eq!(template(&etc_node).await.beneficiary, Address::ZERO);
            Ok(())
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn miner_set_gas_price_leaves_eth_gas_price_unchanged() -> eyre::Result<()> {
            let (node, etc_node) = launch(&[], as_is).await?;
            let before = call(&node, "eth_gasPrice", json!([])).await.unwrap();
            assert_eq!(before, json!(U256::from(GWEI)));
            let params = json!([U256::from(5 * GWEI)]);
            assert_eq!(call(&node, "miner_setGasPrice", params).await, Ok(json!(true)));
            assert_eq!(etc_node.miner_gas_price().get(), 5 * GWEI);
            assert_eq!(call(&node, "eth_gasPrice", json!([])).await.unwrap(), before);
            Ok(())
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_mining_node_with_threads_zero_starts_no_cpu_miner() -> eyre::Result<()> {
            let etherbase = ETHERBASE.to_string();
            let flags = ["--mine", "--miner.etherbase", &etherbase, "--miner.threads", "0"];
            let (node, etc_node) = launch(&flags, as_is).await?;
            let mut work = etc_node.mining_handle().unwrap().current_work();
            tokio::time::timeout(Duration::from_secs(60), work.wait_for(Option::is_some))
                .await
                .expect("work within a minute")?;
            assert!(!etc_node.cpu_miner_running());
            assert_eq!(call(&node, "eth_hashrate", json!([])).await, Ok(json!("0x0")));

            // Threads without `--mine` start nothing either.
            let (_, etc_node) = launch(&["--miner.threads", "2"], as_is).await?;
            template(&etc_node).await;
            assert!(!etc_node.cpu_miner_running());
            Ok(())
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn a_mining_node_with_threads_starts_the_cpu_miner() -> eyre::Result<()> {
            // A dataset directory under a regular file: the epoch's generation fails at once
            // instead of writing 1 GiB, and the miner idles until the next work.
            let file = tempfile::NamedTempFile::new()?;
            let dagdir = file.path().join("dags");
            let (etherbase, dagdir) = (ETHERBASE.to_string(), dagdir.to_str().unwrap().to_owned());
            let flags = [
                "--mine",
                "--miner.etherbase",
                &etherbase,
                "--miner.threads",
                "1",
                "--ethash.dagdir",
                &dagdir,
            ];
            let (_node, etc_node) = launch(&flags, as_is).await?;
            assert!(etc_node.cpu_miner_running());
            template(&etc_node).await;
            assert!(etc_node.cpu_miner_running());
            Ok(())
        }

        #[tokio::test(flavor = "multi_thread")]
        async fn miner_gaslimit_reaches_the_template() -> eyre::Result<()> {
            // A custom chain: without the flag the template votes toward 30,000,000.
            for (gas_limit, expected) in [(Some(8_000_000), 8_000_000u64), (None, 8_007_811)] {
                let (node, etc_node) = launch(&[], move |mut config| {
                    config.builder.gas_limit = gas_limit;
                    config
                })
                .await?;
                assert_eq!(template(&etc_node).await.gas_limit, expected, "{gas_limit:?}");
                let pending = call(&node, "eth_getBlockByNumber", json!(["pending", false])).await;
                assert_eq!(pending.unwrap()["gasLimit"], json!(U256::from(expected)));
            }
            Ok(())
        }
    }
}
