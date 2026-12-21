//! Miner infrastructure for Retc: configuration, gas price, block template, work registry,
//! submission of solved work, the mining RPC and the pending block. [`spawn`] starts the template
//! service and returns the [`MiningHandle`] the RPC modules and the CPU miner are built from.

pub mod config;
pub mod gate;
pub mod hashrate;
pub mod methods;
pub mod pending;
pub mod price;
pub mod rpc;
pub mod service;
pub mod submit;
pub mod template;
pub mod work;

pub use config::MiningConfig;
pub use price::MinerGasPrice;

use alloy_consensus::Header;
use alloy_primitives::Address;
use etc_chainspec::{EtcChainSpec, EtcHardforks};
use etc_consensus::EtcConsensus;
use etc_etchash::{store::DatasetStore, EpochSchedule};
use etc_evm::EtcEvmConfig;
use etc_sync::{link::DriverEnd, local::LocalBlocks};
use gate::{Gate, NodeChain};
use hashrate::{HashrateTable, LocalRate};
use reth_chain_state::CanonStateSubscriptions;
use reth_ethereum_primitives::{EthPrimitives, TransactionSigned};
use reth_provider::{
    BlockHashReader, BlockNumReader, DatabaseProviderFactory, HeaderProvider, ProviderError,
};
use reth_storage_api::StateProviderFactory;
use reth_tasks::TaskExecutor;
use reth_transaction_pool::{
    LocalTransactionConfig, PoolTransaction, TransactionListenerKind, TransactionPool,
};
use rpc::MiningRpc;
use service::{MiningService, NodeTemplates, ServiceInputs};
use std::sync::Arc;
use submit::Submitter;
use template::TemplateBuilder;
use tokio::sync::watch;
use work::{Template, Work, WorkRegistry};

/// What [`spawn`] builds the template service of a node from.
#[derive(Debug)]
pub struct MiningInputs<Provider, Pool> {
    /// The node's provider.
    pub provider: Provider,
    /// The node's transaction pool.
    pub pool: Pool,
    /// The node's EVM configuration.
    pub evm_config: EtcEvmConfig,
    /// The node's consensus, shared with its components.
    pub consensus: Arc<EtcConsensus<EtcChainSpec>>,
    /// Which transactions skip the miner's gas price (the pool's own configuration).
    pub local_transactions: LocalTransactionConfig,
    /// The producer's end of the driver's local-block input.
    pub local: LocalBlocks,
    /// A clone of the driver's end of the link, for its backfill flag.
    pub link: DriverEnd,
    /// The mining configuration; its etherbase is what `eth_coinbase` answers, and the coinbase
    /// of templates only with `mine`.
    pub config: MiningConfig,
    /// The miner's minimum gas price.
    pub price: MinerGasPrice,
    /// `--mine`: serve work on the head.
    pub mine: bool,
    /// Where submitted seals are checked over the full dataset once it exists; a submission whose
    /// dataset is missing starts generating it and is checked with the epoch cache. `None`: the
    /// cache only.
    pub datasets: Option<DatasetStore>,
}

/// What a running template service offers: the work, the way in for solutions and the hash
/// rates. Cheap to clone.
#[derive(Debug, Clone)]
pub struct MiningHandle {
    registry: WorkRegistry,
    submitter: Submitter,
    hashrate: HashrateTable,
    mining: watch::Receiver<bool>,
    etherbase: Option<Address>,
    price: MinerGasPrice,
}

impl MiningHandle {
    /// The current work, `None` while nothing is served.
    pub fn current_work(&self) -> watch::Receiver<Option<Work>> {
        self.registry.subscribe_work()
    }

    /// The current template, what `pending` answers.
    pub fn current_template(&self) -> watch::Receiver<Option<Template>> {
        self.registry.subscribe_template()
    }

    /// The way in for solved work.
    pub fn submitter(&self) -> Submitter {
        self.submitter.clone()
    }

    /// Where a local miner reports its hash rate.
    pub fn local_rate(&self) -> LocalRate {
        self.hashrate.local_rate()
    }

    /// The mining RPC methods over this service; `pool` and `local` are what
    /// `miner_setGasPrice` prunes.
    pub fn rpc<Pool>(&self, pool: Pool, local: LocalTransactionConfig) -> MiningRpc<Pool>
    where
        Pool: TransactionPool + 'static,
    {
        MiningRpc::new(self, pool, local)
    }
}

/// Starts the template service (on every node, for `pending`; with `inputs.mine` it serves work)
/// as a critical task stopped by the graceful shutdown. Call it inside a Tokio runtime; it fails
/// when the canonical head cannot be read.
pub fn spawn<Provider, Pool>(
    inputs: MiningInputs<Provider, Pool>,
    executor: &TaskExecutor,
) -> Result<MiningHandle, ProviderError>
where
    Provider: StateProviderFactory
        + CanonStateSubscriptions<Primitives = EthPrimitives>
        + DatabaseProviderFactory
        + HeaderProvider<Header = Header>
        + BlockHashReader
        + BlockNumReader
        + Clone
        + Send
        + Sync
        + 'static,
    Pool: TransactionPool<Transaction: PoolTransaction<Consensus = TransactionSigned>>
        + Clone
        + 'static,
{
    let MiningInputs {
        provider,
        pool,
        evm_config,
        consensus,
        local_transactions,
        local,
        link,
        config,
        price,
        mine,
        datasets,
    } = inputs;
    let number = provider.best_block_number()?;
    let head = provider
        .sealed_header(number)?
        .ok_or_else(|| ProviderError::HeaderNotFound(number.into()))?;

    let schedule = EpochSchedule::new(consensus.chain_spec().ecip1099_block());
    let registry = WorkRegistry::new(schedule);
    let hashrate = HashrateTable::new();
    let gate = Gate::new(local.sync_phase(), link.clone(), NodeChain::new(provider.clone()));
    // Without `--mine` the gate still opens for the template, but the node is not mining.
    let mining = if mine { gate.subscribe() } else { watch::channel(false).1 };
    let etherbase = config.configured_etherbase();
    let noverify = config.noverify();
    let builder = TemplateBuilder::new(
        provider.clone(),
        pool.clone(),
        evm_config,
        consensus.clone(),
        local_transactions,
    );
    let service = MiningService::new(ServiceInputs {
        source: NodeTemplates::new(builder, consensus.clone()),
        registry: registry.clone(),
        gate,
        candidates: local.uncle_candidates().clone(),
        local: local.clone(),
        hashrate: hashrate.clone(),
        config,
        price: price.clone(),
        mine,
        heads: provider.subscribe_to_canonical_state(),
        new_txs: pool.pending_transactions_listener_for(TransactionListenerKind::All),
        head,
    });
    let head_number = service.head_number();
    let mut submitter =
        Submitter::new(registry.clone(), consensus, link, executor, local, head_number, noverify);
    if let Some(store) = datasets {
        submitter = submitter.with_dataset(store);
    }
    executor.spawn_critical_with_graceful_shutdown_signal("etc-mining", |shutdown| async move {
        let mut guard = None;
        service.run(async { guard = Some(shutdown.await) }).await;
        drop(guard);
    });
    Ok(MiningHandle { registry, submitter, hashrate, mining, etherbase, price })
}
