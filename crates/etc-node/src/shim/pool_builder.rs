//! UPSTREAM SHIM (`docs/UPSTREAM_SHIMS.md`, item 8, "Pool validator hook"): Reth's
//! `EthereumPoolBuilder` builds its validator inside `build_pool` and offers no way to change it,
//! so this is a copy of that body (Reth `crates/ethereum/node/src/node.rs`) with the ETC validator
//! ([`crate::pool::etc_validator`]) in place of the stock one, which also takes over the pool's
//! minimal protocol fee, and blobs always off (no `set_eip4844`, KZG settings or warm-up task).
//! Its maintenance tasks are those of `spawn_maintenance_tasks` (Reth
//! `crates/node/builder/src/components/pool.rs`), with the canonical stream bounded by
//! [`crate::pool::bound_reinjection`] (item 8, "A re-injection depth in the pool's maintenance").
//!
//! Remove when: `EthereumPoolBuilder` accepts a modifier of its validator and
//! `MaintainPoolConfig` a re-injection depth.
//!
//! Re-check on every Reth bump: diff this `build_pool` against `EthereumPoolBuilder::build_pool`
//! and the tasks against `spawn_maintenance_tasks`.

use crate::pool::{bound_reinjection, etc_validator};
use etc_chainspec::EtcChainSpec;
use etc_mining::MinerGasPrice;
use reth_ethereum_primitives::EthPrimitives;
use reth_evm::ConfigureEvm;
use reth_node_api::{FullNodeTypes, NodeTypes};
use reth_node_builder::{
    components::{create_blob_store, PoolBuilder},
    BuilderContext,
};
use futures::StreamExt;
use reth_provider::CanonStateSubscriptions;
use reth_transaction_pool::{
    blobstore::DiskFileBlobStore,
    maintain::{
        backup_local_transactions_task, maintain_transaction_pool_future,
        LocalTransactionBackupConfig, MaintainPoolConfig,
    },
    validate::EthTransactionValidatorBuilder,
    CoinbaseTipOrdering, EthTransactionPool, Pool, TransactionValidationTaskExecutor,
};
use tracing::{debug, info};

/// Builds Reth's Ethereum transaction pool with the ETC validator: only the transaction types an
/// ETC block can include (`crate::pool::etc_validator`), and the miner's minimum gas price for
/// transactions that are not local.
#[derive(Debug, Default, Clone)]
#[non_exhaustive]
pub struct EtcPoolBuilder {
    price: MinerGasPrice,
}

impl EtcPoolBuilder {
    /// A builder whose pool reads the miner's gas price from `price`.
    pub const fn new(price: MinerGasPrice) -> Self {
        Self { price }
    }
}

impl<N, Evm> PoolBuilder<N, Evm> for EtcPoolBuilder
where
    N: FullNodeTypes<Types: NodeTypes<ChainSpec = EtcChainSpec, Primitives = EthPrimitives>>,
    Evm: ConfigureEvm<Primitives = EthPrimitives> + 'static,
{
    type Pool = EthTransactionPool<N::Provider, DiskFileBlobStore, Evm>;

    async fn build_pool(
        self,
        ctx: &BuilderContext<N>,
        evm_config: Evm,
    ) -> eyre::Result<Self::Pool> {
        let mut pool_config = ctx.pool_config();
        // Reth's floor binds every origin; the ETC validator applies it to peers only.
        let floor = std::mem::take(&mut pool_config.minimal_protocol_basefee);
        let blob_store = create_blob_store(ctx)?;

        let builder = EthTransactionValidatorBuilder::new(ctx.provider().clone(), evm_config)
            .with_max_tx_input_bytes(ctx.config().txpool.max_tx_input_bytes)
            .with_local_transactions_config(pool_config.local_transactions_config.clone())
            .set_tx_fee_cap(ctx.config().rpc.rpc_tx_fee_cap)
            .with_max_tx_gas_limit(ctx.config().txpool.max_tx_gas_limit)
            .with_minimum_priority_fee(ctx.config().txpool.minimum_priority_fee);
        let validator = TransactionValidationTaskExecutor::spawn(
            etc_validator(builder, blob_store.clone(), self.price, floor),
            ctx.task_executor(),
            ctx.config().txpool.additional_validation_tasks,
        );

        let ordering = CoinbaseTipOrdering::default();
        let transaction_pool = Pool::new(validator, ordering, blob_store, pool_config.clone());
        let txpool = &ctx.config().txpool;
        if !txpool.disable_transactions_backup {
            let path = txpool.transactions_backup_path.clone();
            let path = path.unwrap_or_else(|| ctx.config().datadir().txpool_transactions());
            let config = LocalTransactionBackupConfig::with_local_txs_backup(path);
            let pool = transaction_pool.clone();
            ctx.task_executor().spawn_critical_with_graceful_shutdown_signal(
                "local transactions backup task",
                |shutdown| backup_local_transactions_task(shutdown, pool, config),
            );
        }
        let events = ctx.provider().canonical_state_stream().map(bound_reinjection);
        ctx.task_executor().spawn_critical_task(
            "txpool maintenance task",
            maintain_transaction_pool_future(
                ctx.provider().clone(),
                transaction_pool.clone(),
                events,
                ctx.task_executor().clone(),
                MaintainPoolConfig {
                    max_tx_lifetime: pool_config.max_queued_lifetime,
                    no_local_exemptions: pool_config.local_transactions_config.no_exemptions,
                    ..Default::default()
                },
            ),
        );

        info!(target: "reth::cli", "Transaction pool initialized");
        debug!(target: "reth::cli", "Spawned txpool maintenance task");

        Ok(transaction_pool)
    }
}
