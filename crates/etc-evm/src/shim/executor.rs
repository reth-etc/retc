//! UPSTREAM SHIM (`docs/UPSTREAM_SHIMS.md`, item 3): Reth's Ethereum block executor always starts
//! a block with Ethereum's reward ladder and has no post-block hook, so Retc wraps it and forwards
//! its fifteen `BlockExecutor` methods.
//!
//! Remove when: `EthBlockExecutor::new_with_rules` and a reward hook exist in Reth (item 3).
//! The ETC part is `crate::reward_hook` and [`crate::rewards`]; nothing here knows what a reward
//! is.

use crate::{
    reward_hook::{apply_rewards, reward_era_at, EthExecutor},
    EtcEvmFactory,
};
use alloy_eip7928::{BlockAccessIndex, BlockAccessList};
use etc_chainspec::EtcChainSpec;
use evm2::{
    block::ethereum::EthBlockRules,
    evm::{Bal, DynDatabase},
    interpreter::Host,
    BaseEvmTypes, Evm, TxResult, TxStateChanges,
};
use reth_ethereum_primitives::{Receipt, TransactionSigned};
use reth_evm::{
    BlockExecutionError, BlockExecutionOutput, BlockExecutor, BlockExecutorFactory, BundleState,
    CommitChanges, ExecutorTx, GasOutput, StateUpdate,
};
use reth_evm_ethereum::{
    EthBlockExecutionCtx, EthBlockExecutorFactory, EthEvmEnv, RethReceiptBuilder,
};
use std::{borrow::Cow, sync::Arc};

/// Block executor for Ethereum Classic: Reth's `EthBlockExecutor` with evm2's block reward
/// disabled, crediting the ETC rewards (`apply_rewards`) when the block finishes.
#[expect(missing_debug_implementations)]
pub struct EtcBlockExecutor<'a> {
    inner: EthExecutor<'a>,
    /// Reward era of the block, see [`reward_era_at`].
    era: u64,
}

impl<'a> EtcBlockExecutor<'a> {
    fn new(mut inner: EthExecutor<'a>, era: u64) -> Self {
        // Replaces the Ethereum reward ladder `EthBlockExecutor::new` derived (nothing has executed
        // yet), keeping the context the executor already holds. The Byzantium and Constantinople
        // aliases would otherwise pay 3 and 2 ETH on top of the ECIP-1017 rewards.
        let ctx = inner.context();
        let ctx = evm2::block::ethereum::EthBlockExecutionCtx {
            tx_count_hint: ctx.tx_count_hint,
            parent_hash: ctx.parent_hash,
            parent_beacon_block_root: ctx.parent_beacon_block_root,
            ommers: Cow::Borrowed(ctx.ommers),
            withdrawals: ctx.withdrawals.clone(),
        };
        inner.inner.start_block(ctx, EthBlockRules::default(), 0);
        let spec = inner.evm().spec_id();
        inner.set_spec_id(crate::spec::block_system_spec(spec));
        Self { inner, era }
    }
}

impl<'a> BlockExecutor for EtcBlockExecutor<'a> {
    type Transaction = TransactionSigned;
    type Receipt = Receipt;
    type Evm = Evm<'a, BaseEvmTypes>;
    type TransactionResultWithState =
        <EthExecutor<'a> as BlockExecutor>::TransactionResultWithState;
    type BlockAccessList = Bal;

    fn evm(&self) -> &Self::Evm {
        self.inner.evm()
    }

    fn evm_mut(&mut self) -> &mut Self::Evm {
        self.inner.evm_mut()
    }

    fn set_state_hook(&mut self, hook: impl FnMut(StateUpdate) + Send + 'static) -> bool {
        self.inner.set_state_hook(hook)
    }

    fn convert_block_access_list(
        block_access_list: &BlockAccessList,
    ) -> Result<Bal, BlockExecutionError> {
        EthExecutor::<'a>::convert_block_access_list(block_access_list)
    }

    fn set_block_access_list(&mut self, block_access_list: Arc<Bal>) {
        self.inner.set_block_access_list(block_access_list);
    }

    fn set_block_access_index(&mut self, index: BlockAccessIndex) {
        self.inner.set_block_access_index(index);
    }

    fn enable_block_access_list_builder(&mut self) {
        self.inner.enable_block_access_list_builder();
    }

    fn take_block_access_list(&mut self) -> Option<BlockAccessList> {
        self.inner.take_block_access_list()
    }

    fn apply_pre_execution_changes(&mut self) -> Result<(), BlockExecutionError> {
        self.inner.apply_pre_execution_changes()
    }

    fn into_state(self) -> BundleState {
        self.inner.into_state()
    }

    fn execute_transaction_with_commit_condition(
        &mut self,
        transaction: impl ExecutorTx<Self>,
        f: impl FnOnce(&TxResult<BaseEvmTypes>, TxStateChanges<'_>) -> CommitChanges,
    ) -> Result<Option<GasOutput>, BlockExecutionError> {
        self.inner.execute_transaction_with_commit_condition(transaction, f)
    }

    fn validate_transaction_gas_limit(
        &mut self,
        gas_limit: u64,
    ) -> Result<(), BlockExecutionError> {
        self.inner.validate_transaction_gas_limit(gas_limit)
    }

    fn execute_transaction_without_commit(
        &mut self,
        transaction: impl ExecutorTx<Self>,
    ) -> Result<Self::TransactionResultWithState, BlockExecutionError> {
        self.inner.execute_transaction_without_commit(transaction)
    }

    fn commit_transaction(
        &mut self,
        output: Self::TransactionResultWithState,
    ) -> Result<GasOutput, BlockExecutionError> {
        self.inner.commit_transaction(output)
    }

    fn receipts(&self) -> &[Receipt] {
        self.inner.receipts()
    }

    fn finish_with_block_access_list(
        mut self,
    ) -> Result<(BlockExecutionOutput<Receipt>, Option<BlockAccessList>), BlockExecutionError> {
        apply_rewards(&mut self.inner, self.era)?;
        self.inner.finish_with_block_access_list()
    }

    fn finish_with_prepared_block_access_list(
        mut self,
    ) -> Result<(BlockExecutionOutput<Receipt>, Option<Bal>), BlockExecutionError> {
        apply_rewards(&mut self.inner, self.era)?;
        self.inner.finish_with_prepared_block_access_list()
    }
}

/// Creates [`EtcBlockExecutor`]s: Reth's Ethereum executor factory with the [`EtcEvmFactory`].
#[derive(Debug, Clone)]
pub struct EtcBlockExecutorFactory {
    inner: EthBlockExecutorFactory<RethReceiptBuilder, EtcChainSpec, EtcEvmFactory>,
}

impl EtcBlockExecutorFactory {
    /// Creates the factory for `chain_spec`.
    pub const fn new(chain_spec: Arc<EtcChainSpec>) -> Self {
        Self { inner: EthBlockExecutorFactory::new_with_evm_factory(chain_spec, EtcEvmFactory) }
    }

    /// Returns the chain spec.
    pub const fn chain_spec(&self) -> &Arc<EtcChainSpec> {
        self.inner.chain_spec()
    }
}

impl BlockExecutorFactory for EtcBlockExecutorFactory {
    type EvmFactory = EtcEvmFactory;
    type EvmTypes = BaseEvmTypes;
    type Transaction = TransactionSigned;
    type Receipt = Receipt;
    type Evm<'a> = Evm<'a, BaseEvmTypes>;
    type EvmEnv = EthEvmEnv;
    type ExecutionCtx<'a>
        = EthBlockExecutionCtx<'a>
    where
        Self: 'a;
    type Executor<'a>
        = EtcBlockExecutor<'a>
    where
        Self: 'a;

    fn create_executor<'a>(
        &'a self,
        mut evm: Self::Evm<'a>,
        ctx: Self::ExecutionCtx<'a>,
    ) -> Self::Executor<'a>
    where
        Self: 'a,
    {
        let era = reward_era_at(self.inner.chain_spec(), evm.block_env().number.to::<u64>());
        EtcBlockExecutor::new(self.inner.create_executor(evm, ctx), era)
    }

    fn evm_factory(&self) -> &EtcEvmFactory {
        self.inner.evm_factory()
    }

    fn evm_with_env<'a, DB>(&self, db: DB, evm_env: EthEvmEnv) -> Self::Evm<'a>
    where
        DB: DynDatabase + 'a,
    {
        self.inner.evm_with_env(db, evm_env)
    }
}
