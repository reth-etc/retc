//! The block template build: an unsealed block on a parent, with its uncles and the pool's best
//! transactions, executed and assembled by the node's own EVM configuration.

use crate::{MinerGasPrice, MiningConfig};
use alloy_consensus::Header;
use etc_chainspec::EtcChainSpec;
use etc_consensus::EtcConsensus;
use etc_evm::EtcEvmConfig;
use reth_ethereum_primitives::{Block, TransactionSigned};
use reth_evm::{
    database::StateProviderDatabase,
    execute::{BlockBuilder, BlockBuilderOutcome, BlockExecutionError, BlockValidationError},
    ConfigureEvm, EvmEnv as _,
};
use reth_evm_ethereum::EthBlockExecutionCtx;
use reth_primitives_traits::{
    transaction::error::InvalidTransactionError, RecoveredBlock, SealedHeader,
};
use reth_provider::ProviderError;
use reth_storage_api::{EvmStateProviderAdapter, StateProviderFactory};
use reth_transaction_pool::{
    error::InvalidPoolTransactionError, BestTransactionsAttributes, LocalTransactionConfig,
    PoolTransaction, TransactionPool,
};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};
use tracing::trace;

/// The lowest gas limit a header may carry.
pub const MIN_GAS_LIMIT: u64 = 5000;
/// The bound divisor of the gas limit's step.
const GAS_LIMIT_BOUND_DIVISOR: u64 = 1024;

/// The gas limit of a block on a parent with `parent_gas_limit`: one step of `parent / 1024 - 1`
/// toward `target` (raised to [`MIN_GAS_LIMIT`]), not past it. Wrapping, as the reference is.
pub const fn gas_limit(parent_gas_limit: u64, target: u64) -> u64 {
    let delta = (parent_gas_limit / GAS_LIMIT_BOUND_DIVISOR).wrapping_sub(1);
    let target = if target < MIN_GAS_LIMIT { MIN_GAS_LIMIT } else { target };
    if parent_gas_limit < target {
        let limit = parent_gas_limit.wrapping_add(delta);
        return if limit > target { target } else { limit };
    }
    if parent_gas_limit > target {
        let limit = parent_gas_limit.wrapping_sub(delta);
        return if limit < target { target } else { limit };
    }
    parent_gas_limit
}

/// The timestamp of a block on a parent with `parent_timestamp` when the head arrived at
/// `head_time` (seconds): the arrival time, or one second after the parent when it is not later.
pub const fn timestamp(parent_timestamp: u64, head_time: u64) -> u64 {
    if head_time > parent_timestamp {
        head_time
    } else {
        parent_timestamp + 1
    }
}

/// The parent of a template and the timestamp every template on it carries, taken once when the
/// head arrived so rebuilds on the same head keep it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TemplateParent {
    header: SealedHeader,
    timestamp: u64,
}

impl TemplateParent {
    /// The parent `header`, which became the head at `head_time` (unix seconds).
    pub fn new(header: SealedHeader, head_time: u64) -> Self {
        let timestamp = timestamp(header.timestamp, head_time);
        Self { header, timestamp }
    }

    /// The parent header.
    pub const fn header(&self) -> &SealedHeader {
        &self.header
    }

    /// The timestamp of a block built on this parent.
    pub const fn timestamp(&self) -> u64 {
        self.timestamp
    }
}

/// Stops a running build: `stop` ends the transaction loop and keeps the block; `discard` also
/// skips the state root, the block being dropped.
#[derive(Debug, Default)]
pub struct Interrupt {
    stop: AtomicBool,
    discard: AtomicBool,
}

impl Interrupt {
    /// Ends the transaction loop; the block is still finished.
    pub fn stop(&self) {
        self.stop.store(true, Ordering::Relaxed);
    }

    /// Ends the build without finishing the block.
    pub fn discard(&self) {
        self.discard.store(true, Ordering::Relaxed);
        self.stop();
    }

    /// Whether [`Self::stop`] or [`Self::discard`] was called.
    pub fn is_stopped(&self) -> bool {
        self.stop.load(Ordering::Relaxed)
    }

    /// Whether [`Self::discard`] was called.
    pub fn is_discarded(&self) -> bool {
        self.discard.load(Ordering::Relaxed)
    }
}

/// A built, unsealed block: nonce and mix hash are left for the miner.
#[derive(Debug, Clone)]
pub struct BuiltTemplate {
    /// The block, with the state root of its execution.
    pub block: RecoveredBlock<Block>,
    /// Whether the interrupt stopped the transaction loop before the pool ran out.
    pub interrupted: bool,
}

/// Why a template could not be built.
#[derive(Debug, thiserror::Error)]
pub enum TemplateError {
    /// The parent's state could not be read.
    #[error(transparent)]
    Provider(#[from] ProviderError),
    /// Executing or assembling the block failed.
    #[error(transparent)]
    Execution(#[from] BlockExecutionError),
    /// The build was discarded before the block was finished.
    #[error("template build discarded")]
    Discarded,
}

/// Builds templates on the node's state, pool, EVM configuration and consensus rules.
#[derive(Debug, Clone)]
pub struct TemplateBuilder<Provider, Pool> {
    provider: Provider,
    pool: Pool,
    evm_config: EtcEvmConfig,
    consensus: Arc<EtcConsensus<EtcChainSpec>>,
    local: LocalTransactionConfig,
}

impl<Provider, Pool> TemplateBuilder<Provider, Pool>
where
    Provider: StateProviderFactory,
    Pool: TransactionPool<Transaction: PoolTransaction<Consensus = TransactionSigned>>,
{
    /// A builder over `provider` and `pool`; `local` tells which transactions skip the miner's
    /// minimum gas price (the pool validator's own configuration).
    pub const fn new(
        provider: Provider,
        pool: Pool,
        evm_config: EtcEvmConfig,
        consensus: Arc<EtcConsensus<EtcChainSpec>>,
        local: LocalTransactionConfig,
    ) -> Self {
        Self { provider, pool, evm_config, consensus, local }
    }

    /// Builds a block on `parent` with `uncles` and, when `with_txs`, the pool's transactions,
    /// local senders' first; `interrupt` stops or discards it. Reads the database and computes a
    /// state root: call it from a blocking thread.
    pub fn build(
        &self,
        parent: &TemplateParent,
        uncles: &[Header],
        config: &MiningConfig,
        price: &MinerGasPrice,
        with_txs: bool,
        interrupt: &Interrupt,
    ) -> Result<BuiltTemplate, TemplateError> {
        let parent_header = parent.header();
        let timestamp = parent.timestamp();
        let draft = Header {
            parent_hash: parent_header.hash(),
            beneficiary: config.etherbase(),
            timestamp,
            number: parent_header.number + 1,
            gas_limit: gas_limit(parent_header.gas_limit, config.gas_limit_target()),
            difficulty: self.consensus.next_difficulty(parent_header.header(), timestamp),
            extra_data: config.extra_data().clone(),
            ..Default::default()
        };
        let env = match self.evm_config.evm_env(&draft) {
            Ok(env) => env,
            Err(never) => match never {},
        };
        let base_fee = env.block_base_fee();

        let state = self.provider.state_by_block_hash(parent_header.hash())?;
        let adapter = EvmStateProviderAdapter(&*state);
        let evm = self.evm_config.evm_with_env(StateProviderDatabase::new(&adapter), env.clone());
        let ctx = EthBlockExecutionCtx {
            tx_count_hint: None,
            parent_hash: parent_header.hash(),
            parent_beacon_block_root: None,
            ommers: uncles,
            withdrawals: None,
            extra_data: draft.extra_data.clone(),
            slot_number: None,
        };
        let mut builder = self.evm_config.create_block_builder(evm, env, parent_header, ctx);
        builder.apply_pre_execution_changes()?;

        let mut interrupted = false;
        if with_txs {
            let mut gas_used = 0u64;
            // Two passes in the pool's order: local senders' transactions, then the others.
            for locals in [true, false] {
                let mut best = self.pool.best_transactions_with_attributes(
                    BestTransactionsAttributes::base_fee(base_fee),
                );
                while let Some(pool_tx) = best.next() {
                    if interrupt.is_stopped() {
                        interrupted = true;
                        break;
                    }
                    let local = self.local.is_local(pool_tx.origin, &pool_tx.sender());
                    if local != locals {
                        continue;
                    }
                    let available = draft.gas_limit.saturating_sub(gas_used);
                    if pool_tx.gas_limit() > available {
                        best.mark_invalid(
                            &pool_tx,
                            InvalidPoolTransactionError::ExceedsGasLimit(
                                pool_tx.gas_limit(),
                                available,
                            ),
                        );
                        continue;
                    }
                    // Only the miner's view: the pool keeps it and its sender's later ones.
                    if price.excludes(&pool_tx.transaction, local) {
                        best.mark_invalid(&pool_tx, InvalidPoolTransactionError::Underpriced);
                        continue;
                    }

                    let tx = pool_tx.to_consensus();
                    let hash = *tx.tx_hash();
                    let output = match builder.execute_transaction(tx) {
                        Ok(output) => output,
                        Err(BlockExecutionError::Validation(BlockValidationError::InvalidTx {
                            error,
                            ..
                        })) => {
                            if !error.is_nonce_too_low() {
                                best.mark_invalid(
                                    &pool_tx,
                                    InvalidPoolTransactionError::Consensus(
                                        InvalidTransactionError::TxTypeNotSupported,
                                    ),
                                );
                            }
                            trace!(
                                target: "etc::mining", %error, ?hash,
                                "skipping invalid transaction"
                            );
                            continue;
                        }
                        Err(BlockExecutionError::Validation(
                            BlockValidationError::TransactionGasLimitMoreThanAvailableBlockGas {
                                transaction_gas_limit,
                                block_available_gas,
                            },
                        )) => {
                            best.mark_invalid(
                                &pool_tx,
                                InvalidPoolTransactionError::ExceedsGasLimit(
                                    transaction_gas_limit,
                                    block_available_gas,
                                ),
                            );
                            continue;
                        }
                        Err(err) => return Err(err.into()),
                    };
                    gas_used += output.tx_gas_used();
                }
                if interrupted {
                    break;
                }
            }
        }
        if interrupt.is_discarded() {
            return Err(TemplateError::Discarded);
        }

        let BlockBuilderOutcome { block, .. } = builder.finish(&*state, None)?;
        Ok(BuiltTemplate { block, interrupted })
    }
}
