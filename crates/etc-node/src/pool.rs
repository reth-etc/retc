//! The ETC transaction pool policy: the pool accepts the types a block may include (type 0
//! always, type 1 once the head is at Magneto, types 2 and 4 once it is at Wasp, never type 3), as
//! blocks do through `etc_evm::etc_tx_registry`. A non-local transaction paying
//! less than the miner's gas price ([`MinerGasPrice`]) or `--txpool.minimal-protocol-fee` is
//! refused as underpriced; a local one may pay zero. The pool re-injects nothing after a reorg
//! whose heads are more than 64 blocks apart, and is reconciled after a backfill run.

use alloy_consensus::{
    constants::{EIP1559_TX_TYPE_ID, EIP2930_TX_TYPE_ID, EIP7702_TX_TYPE_ID},
    BlockHeader, Transaction, Typed2718,
};
use alloy_primitives::{Address, B256};
use etc_mining::MinerGasPrice;
use etc_sync::link::DriverEnd;
use reth_chainspec::{ChainSpecProvider, EthChainSpec, EthereumHardforks};
use reth_primitives_traits::{
    transaction::error::InvalidTransactionError, Account, Block, NodePrimitives, SealedBlock,
};
use reth_provider::{
    BlockNumReader, BlockReader, CanonStateNotification, ChangedAccount, ProviderError,
    ProviderResult, StateProviderFactory, TransactionVariant,
};
use reth_transaction_pool::{
    blobstore::BlobStore, error::InvalidPoolTransactionError,
    validate::EthTransactionValidatorBuilder, CanonicalStateUpdate, EthPooledTransaction,
    EthTransactionValidator, PoolTransaction, PoolUpdateKind, TransactionPoolExt,
};
use std::time::Duration;
use tracing::debug;

/// Builds Reth's Ethereum validator restricted to the types an ETC block can include, refusing
/// what `price` excludes and the non-local transactions paying less than `floor`. Types 1, 2 and
/// 4 are gated in the stateless hook, not by the builder's switches, which are fixed at build
/// time: a node syncing from genesis would refuse them after their fork until restarted. Reth
/// keys type 4 on a timestamp Prague, so the validator is built with Prague on.
pub(crate) fn etc_validator<C, Evm, S>(
    builder: EthTransactionValidatorBuilder<C, Evm>,
    blob_store: S,
    price: MinerGasPrice,
    floor: u64,
) -> EthTransactionValidator<C, EthPooledTransaction, Evm>
where
    C: BlockNumReader
        + ChainSpecProvider<ChainSpec: EthereumHardforks>
        + Clone
        + Send
        + Sync
        + 'static,
    S: BlobStore,
{
    let mut validator = builder.no_eip4844().set_prague(true).build(blob_store);
    let client = validator.client().clone();
    let locals = validator.local_transactions_config().clone();
    validator.set_additional_stateless_validation(move |origin, tx: &EthPooledTransaction| {
        let local = locals.is_local(origin, &tx.sender());
        if price.excludes(tx, local) || (!local && tx.max_fee_per_gas() < u128::from(floor)) {
            return Err(InvalidPoolTransactionError::Underpriced);
        }
        let ty = Typed2718::ty(tx);
        if ![EIP2930_TX_TYPE_ID, EIP1559_TX_TYPE_ID, EIP7702_TX_TYPE_ID].contains(&ty) {
            return Ok(());
        }
        let head = client.best_block_number().unwrap_or_default();
        let spec = client.chain_spec();
        // London is Wasp's alias.
        let (active, disabled) = match ty {
            EIP2930_TX_TYPE_ID => {
                (spec.is_berlin_active_at_block(head), InvalidTransactionError::Eip2930Disabled)
            }
            EIP1559_TX_TYPE_ID => {
                (spec.is_london_active_at_block(head), InvalidTransactionError::Eip1559Disabled)
            }
            _ => (spec.is_london_active_at_block(head), InvalidTransactionError::Eip7702Disabled),
        };
        if active {
            Ok(())
        } else {
            Err(disabled.into())
        }
    });
    validator
}

/// Head distance past which a reorg re-injects nothing into the pool, as the reference behaviour:
/// the old and the new head more than this many blocks apart.
pub(crate) const MAX_REINJECT_DEPTH: u64 = 64;

/// `notification` as the pool's maintenance gets it: a reorg whose heads are more than
/// [`MAX_REINJECT_DEPTH`] apart becomes a commit of the new chain, which Reth's maintenance takes
/// as a drift (every sender reloaded) without re-injecting the old chain's transactions.
pub(crate) fn bound_reinjection<N: NodePrimitives>(
    notification: CanonStateNotification<N>,
) -> CanonStateNotification<N> {
    match notification {
        CanonStateNotification::Reorg { old, new }
            if old.tip().number().abs_diff(new.tip().number()) > MAX_REINJECT_DEPTH =>
        {
            CanonStateNotification::Commit { new }
        }
        notification => notification,
    }
}

/// Reconciles `pool` with the chain at a head it was not told about, the end of a backfill run:
/// the pool and its validator move to the head, and each sender's transactions follow its nonce and
/// balance as after any block. Reth's maintenance hears of no block a backfill writes.
pub(crate) async fn reconcile_unnotified_heads<P, Pool>(provider: P, pool: Pool, link: DriverEnd)
where
    P: StateProviderFactory
        + BlockReader<Block = Pool::Block>
        + ChainSpecProvider<ChainSpec: EthChainSpec<Header = <Pool::Block as Block>::Header>>,
    Pool: TransactionPoolExt,
{
    let mut ticks = tokio::time::interval(Duration::from_secs(1));
    let mut unnotified = Unnotified::default();
    loop {
        ticks.tick().await;
        let head = provider.best_block_number().and_then(|n| provider.block_hash(n));
        let seen = pool.block_info().last_seen_block_hash;
        let head = head.ok().flatten().filter(|hash| *hash != seen && !link.is_active());
        if let Some(head) = unnotified.due(head) {
            let reconciled = provider
                .sealed_block_with_senders(head.into(), TransactionVariant::WithHash)
                .and_then(|block| {
                    let block = block.ok_or(ProviderError::HeaderNotFound(head.into()))?;
                    let state = provider.latest()?;
                    let spec = provider.chain_spec();
                    reconcile(&pool, block.sealed_block(), &*spec, |sender| {
                        state.basic_account(sender)
                    })
                });
            if let Err(err) = reconciled {
                debug!(target: "txpool", %err, "pool reconciliation failed");
            }
        }
    }
}

/// The heads the pool was not told about, one per tick of [`reconcile_unnotified_heads`].
#[derive(Debug, Default)]
struct Unnotified {
    previous: Option<B256>,
}

impl Unnotified {
    /// The head to reconcile now: unnotified on two ticks in a row, since Reth's maintenance takes
    /// a notified head at once. Reconciling makes the pool see the head, which ends its being due.
    fn due(&mut self, head: Option<B256>) -> Option<B256> {
        let due = head.filter(|_| head == self.previous);
        self.previous = head;
        due
    }
}

/// Moves `pool` and its validator to `tip`, with `account` reading the accounts: the transactions
/// below their sender's nonce are dropped, and those it cannot pay are queued.
///
/// The update lists every pool sender as changed, since the blocks of a backfill run leave no
/// changeset to read. The fees are Reth's, which are zero on ETC: its headers have no base fee and
/// its chain spec no blob parameters.
fn reconcile<Pool, S>(
    pool: &Pool,
    tip: &SealedBlock<Pool::Block>,
    spec: &S,
    account: impl Fn(&Address) -> ProviderResult<Option<Account>>,
) -> ProviderResult<()>
where
    Pool: TransactionPoolExt,
    S: EthChainSpec<Header = <Pool::Block as Block>::Header>,
{
    let mut accounts = Vec::new();
    for address in pool.unique_senders() {
        let Account { nonce, balance, .. } = account(&address)?.unwrap_or_default();
        accounts.push(ChangedAccount { address, nonce, balance });
    }
    let header = tip.header();
    pool.on_canonical_state_change(CanonicalStateUpdate {
        new_tip: tip,
        pending_block_base_fee: spec
            .next_block_base_fee(header, header.timestamp())
            .unwrap_or_default(),
        pending_block_blob_fee: header
            .maybe_next_block_blob_fee(spec.blob_params_at_timestamp(header.timestamp())),
        changed_accounts: accounts,
        mined_transactions: Vec::new(),
        update_kind: PoolUpdateKind::Commit,
    });
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_chains::Chain;
    use alloy_consensus::{Header, SignableTransaction, TxEip1559, TxEip2930, TxLegacy};
    use alloy_eips::eip2718::{Decodable2718, Encodable2718};
    use alloy_genesis::Genesis;
    use alloy_network::TxSignerSync;
    use alloy_primitives::{Address, TxKind, B256, U256};
    use etc_chainspec::{EtcChainSpec, EtcForkBlocks, EtcParams};
    use etc_evm::EtcEvmConfig;
    use reth_e2e_test_utils::{transaction::TransactionTestContext, wallet::test_signer};
    use reth_ethereum_primitives::{Block, EthPrimitives, PooledTransactionVariant};
    use reth_primitives_traits::{Block as _, RecoveredBlock, SignedTransaction};
    use reth_provider::test_utils::{ExtendedAccount, MockEthProvider};
    use reth_transaction_pool::{
        blobstore::InMemoryBlobStore,
        error::{InvalidPoolTransactionError, PoolError, PoolErrorKind},
        noop::MockTransactionValidator,
        test_utils::{MockOrdering, MockTransaction},
        CoinbaseTipOrdering, LocalTransactionConfig, Pool, PoolTransaction, TransactionOrigin,
        TransactionPool, TransactionValidationOutcome, ValidPoolTransaction,
    };
    use std::{collections::HashSet, sync::Arc};

    const ONE_GWEI: u128 = 1_000_000_000;
    // Any price above every floor: these tests are about transaction types, not price.
    const PRICE: u128 = 20 * ONE_GWEI;

    const CHAIN_ID: u64 = 61_000;
    const MAGNETO: u64 = 2;
    const WASP: u64 = 4;

    type Provider = MockEthProvider<reth_ethereum_primitives::EthPrimitives, EtcChainSpec>;

    /// A chain with Magneto at block 2, Wasp at block 4 and every earlier fork at genesis.
    fn spec() -> EtcChainSpec {
        spec_with_gas_limit(8_000_000)
    }

    fn spec_with_gas_limit(gas_limit: u64) -> EtcChainSpec {
        let mut genesis = Genesis::default().with_gas_limit(gas_limit);
        genesis.config.chain_id = CHAIN_ID;
        let blocks = EtcForkBlocks {
            homestead: Some(0),
            gas_reprice: Some(0),
            die_hard: Some(0),
            gotham: Some(0),
            defuse: Some(0),
            atlantis: Some(0),
            agharta: Some(0),
            phoenix: Some(0),
            thanos: Some(0),
            magneto: Some(MAGNETO),
            mystique: Some(MAGNETO),
            spiral: Some(MAGNETO),
            wasp: Some(WASP),
        };
        let params = EtcParams { network_id: CHAIN_ID, ..Default::default() };
        EtcChainSpec::new(Chain::from_id(CHAIN_ID), genesis, blocks, params)
    }

    /// A provider at the genesis block with a funded sender, and the validator over it.
    fn setup() -> (Provider, EthTransactionValidator<Provider, EthPooledTransaction, EtcEvmConfig>)
    {
        setup_with(MinerGasPrice::default(), LocalTransactionConfig::default())
    }

    /// Like [`setup`], with the miner's price cell and the pool's local-transaction config; the
    /// minimal fee is 1 wei, Retc's default.
    fn setup_with(
        price: MinerGasPrice,
        locals: LocalTransactionConfig,
    ) -> (Provider, EthTransactionValidator<Provider, EthPooledTransaction, EtcEvmConfig>) {
        let provider = MockEthProvider::default().with_chain_spec(spec()).with_genesis_block();
        let sender = test_signer(0).address();
        provider.add_account(sender, ExtendedAccount::new(0, U256::from(10).pow(U256::from(18))));
        let builder = EthTransactionValidatorBuilder::new(
            provider.clone(),
            EtcEvmConfig::new(Arc::new(spec())),
        )
        .with_local_transactions_config(locals);
        (provider, etc_validator(builder, InMemoryBlobStore::default(), price, 1))
    }

    /// Moves the head of `provider` to `number`.
    fn set_head(provider: &Provider, number: u64) {
        let header = Header { number, gas_limit: 8_000_000, ..Default::default() };
        provider.add_header(B256::repeat_byte(number as u8), header);
    }

    /// The pool form of the 2718 encoding of a signed transaction, as a peer or `eth_send...`
    /// delivers it.
    fn pooled(encoded: &[u8]) -> EthPooledTransaction {
        let tx = PooledTransactionVariant::decode_2718_exact(encoded).unwrap();
        EthPooledTransaction::from_pooled(tx.try_into_recovered().unwrap())
    }

    fn to() -> TxKind {
        TxKind::Call(Address::repeat_byte(0x42))
    }

    fn legacy() -> EthPooledTransaction {
        legacy_at(PRICE)
    }

    fn legacy_at(gas_price: u128) -> EthPooledTransaction {
        let mut tx = TxLegacy {
            chain_id: Some(CHAIN_ID),
            gas_limit: 21_000,
            gas_price,
            to: to(),
            ..Default::default()
        };
        let signature = test_signer(0).sign_transaction_sync(&mut tx).unwrap();
        pooled(&tx.into_signed(signature).encoded_2718())
    }

    fn access_list() -> EthPooledTransaction {
        let mut tx = TxEip2930 {
            chain_id: CHAIN_ID,
            gas_limit: 21_000,
            gas_price: PRICE,
            to: to(),
            ..Default::default()
        };
        let signature = test_signer(0).sign_transaction_sync(&mut tx).unwrap();
        pooled(&tx.into_signed(signature).encoded_2718())
    }

    fn dynamic_fee() -> EthPooledTransaction {
        let mut tx = TxEip1559 {
            chain_id: CHAIN_ID,
            gas_limit: 21_000,
            max_fee_per_gas: PRICE,
            max_priority_fee_per_gas: 1_000_000_000,
            to: to(),
            ..Default::default()
        };
        let signature = test_signer(0).sign_transaction_sync(&mut tx).unwrap();
        pooled(&tx.into_signed(signature).encoded_2718())
    }

    async fn blob() -> EthPooledTransaction {
        let tx = TransactionTestContext::tx_with_blobs(CHAIN_ID, test_signer(0)).await.unwrap();
        pooled(&tx.encoded_2718())
    }

    async fn set_code() -> EthPooledTransaction {
        let tx = TransactionTestContext::set_code_tx(CHAIN_ID, Address::ZERO, test_signer(0)).await;
        pooled(&tx.encoded_2718())
    }

    type Validator = EthTransactionValidator<Provider, EthPooledTransaction, EtcEvmConfig>;

    /// The error the validator refuses `tx` with, or `None` if it is valid.
    fn refusal(
        validator: &Validator,
        tx: EthPooledTransaction,
    ) -> Option<InvalidPoolTransactionError> {
        refusal_from(validator, TransactionOrigin::External, tx)
    }

    fn refusal_from(
        validator: &Validator,
        origin: TransactionOrigin,
        tx: EthPooledTransaction,
    ) -> Option<InvalidPoolTransactionError> {
        match validator.validate_one(origin, tx) {
            TransactionValidationOutcome::Valid { .. } => None,
            TransactionValidationOutcome::Invalid(_, error) => Some(error),
            other => panic!("unexpected outcome: {other:?}"),
        }
    }

    /// The consensus error of a refusal. A refused type is a setting of the node, not a fault of
    /// the sender, so the peer that sent it is not penalised (Reth's `on_bad_import`).
    fn disabled(error: Option<InvalidPoolTransactionError>) -> InvalidTransactionError {
        let error = error.expect("the transaction is refused");
        let InvalidPoolTransactionError::Consensus(consensus) = &error else {
            panic!("unexpected error: {error:?}");
        };
        let consensus = consensus.clone();
        let error = PoolError::new(B256::ZERO, PoolErrorKind::InvalidTransaction(error));
        assert!(!error.is_bad_transaction());
        consensus
    }

    #[tokio::test]
    async fn the_pool_refuses_dynamic_fee_blob_and_set_code_transactions() {
        let (provider, validator) = setup();
        // Magneto is active at the head, so only the type decides.
        set_head(&provider, MAGNETO);
        assert_eq!(
            disabled(refusal(&validator, dynamic_fee())),
            InvalidTransactionError::Eip1559Disabled
        );
        assert_eq!(
            disabled(refusal(&validator, blob().await)),
            InvalidTransactionError::Eip4844Disabled
        );
        assert_eq!(
            disabled(refusal(&validator, set_code().await)),
            InvalidTransactionError::Eip7702Disabled
        );
    }

    #[tokio::test]
    async fn the_pool_accepts_dynamic_fee_and_set_code_transactions_once_the_head_is_at_wasp() {
        let (provider, validator) = setup();
        // The next block is Wasp, but the head is not.
        set_head(&provider, WASP - 1);
        assert_eq!(
            disabled(refusal(&validator, dynamic_fee())),
            InvalidTransactionError::Eip1559Disabled
        );
        set_head(&provider, WASP);
        assert!(refusal(&validator, dynamic_fee()).is_none());
        assert!(refusal(&validator, set_code().await).is_none());
        assert_eq!(
            disabled(refusal(&validator, blob().await)),
            InvalidTransactionError::Eip4844Disabled
        );
    }

    #[tokio::test]
    async fn the_pool_accepts_legacy_transactions_before_and_after_magneto() {
        let (provider, validator) = setup();
        assert!(refusal(&validator, legacy()).is_none());
        set_head(&provider, MAGNETO - 1);
        assert!(refusal(&validator, legacy()).is_none());
    }

    #[tokio::test]
    async fn the_pool_accepts_access_list_transactions_once_the_head_is_at_magneto() {
        let (provider, validator) = setup();
        // Head 1: the next block is Magneto, but the head is not.
        set_head(&provider, MAGNETO - 1);
        assert_eq!(
            disabled(refusal(&validator, access_list())),
            InvalidTransactionError::Eip2930Disabled
        );
        set_head(&provider, MAGNETO);
        assert!(refusal(&validator, access_list()).is_none());
    }

    /// An underpriced refusal is not a bad transaction, so no peer is penalised for relaying it.
    fn underpriced(error: Option<InvalidPoolTransactionError>) {
        let error = error.expect("the transaction is refused");
        assert!(matches!(error, InvalidPoolTransactionError::Underpriced), "{error:?}");
        let error = PoolError::new(B256::ZERO, PoolErrorKind::InvalidTransaction(error));
        assert!(!error.is_bad_transaction());
    }

    #[tokio::test]
    async fn cell_zero_accepts_a_one_wei_remote_transaction() {
        let (_, validator) = setup();
        assert!(refusal(&validator, legacy_at(1)).is_none());
    }

    #[tokio::test]
    async fn the_minimal_fee_refuses_a_remote_transaction_below_it_and_not_a_local_one() {
        let (_, validator) = setup();
        underpriced(refusal(&validator, legacy_at(0)));
        assert!(refusal_from(&validator, TransactionOrigin::Local, legacy_at(0)).is_none());
    }

    #[tokio::test]
    async fn cell_one_gwei_refuses_a_remote_one_wei_transaction_as_underpriced_not_bad() {
        let price = MinerGasPrice::default();
        price.set(ONE_GWEI);
        let (_, validator) = setup_with(price.clone(), LocalTransactionConfig::default());
        underpriced(refusal(&validator, legacy_at(1)));
        assert!(refusal(&validator, legacy_at(ONE_GWEI)).is_none());
        // The cell is read per transaction: lowering it admits what was refused.
        price.set(0);
        assert!(refusal(&validator, legacy_at(1)).is_none());
    }

    #[tokio::test]
    async fn cell_one_gwei_accepts_a_local_origin_transaction() {
        let price = MinerGasPrice::default();
        price.set(ONE_GWEI);
        let (_, validator) = setup_with(price, LocalTransactionConfig::default());
        assert!(refusal_from(&validator, TransactionOrigin::Local, legacy_at(1)).is_none());
    }

    #[tokio::test]
    async fn cell_one_gwei_accepts_a_txpool_locals_sender() {
        let price = MinerGasPrice::default();
        price.set(ONE_GWEI);
        let mut locals = LocalTransactionConfig::default();
        locals.local_addresses.insert(test_signer(0).address());
        let (_, validator) = setup_with(price, locals);
        assert!(refusal(&validator, legacy_at(1)).is_none());
    }

    #[tokio::test]
    async fn nolocals_subjects_rpc_transactions_to_the_price() {
        let price = MinerGasPrice::default();
        price.set(ONE_GWEI);
        let locals = LocalTransactionConfig { no_exemptions: true, ..Default::default() };
        let (_, validator) = setup_with(price, locals);
        underpriced(refusal_from(&validator, TransactionOrigin::Local, legacy_at(1)));
    }

    #[test]
    fn a_reorg_whose_heads_are_more_than_64_apart_reinjects_nothing() {
        let chain = |number| {
            let header = Header { number, ..Default::default() };
            let block = Block { header, ..Default::default() };
            let block = RecoveredBlock::new_unhashed(block, vec![]);
            Arc::new(reth_provider::Chain::<EthPrimitives>::new(
                [block],
                Default::default(),
                Default::default(),
            ))
        };
        let reorg = |old, new| {
            bound_reinjection(CanonStateNotification::Reorg { old: chain(old), new: chain(new) })
        };
        assert!(matches!(reorg(100, 164), CanonStateNotification::Reorg { .. }));
        assert!(matches!(reorg(164, 100), CanonStateNotification::Reorg { .. }));
        let CanonStateNotification::Commit { new } = reorg(100, 165) else {
            panic!("a reorg whose heads are 65 blocks apart is kept");
        };
        assert_eq!(new.tip().number, 165);
        assert!(matches!(reorg(165, 100), CanonStateNotification::Commit { .. }));
    }

    #[tokio::test]
    async fn reconciling_drops_what_is_below_the_nonce_and_queues_what_costs_more_than_the_balance()
    {
        let pool = Pool::new(
            MockTransactionValidator::default(),
            MockOrdering::default(),
            InMemoryBlobStore::default(),
            Default::default(),
        );
        let (a, b) = (Address::repeat_byte(0xa), Address::repeat_byte(0xb));
        let tx = |sender, nonce, value: u64| {
            MockTransaction::legacy()
                .with_sender(sender)
                .with_nonce(nonce)
                .with_gas_limit(21_000)
                .with_gas_price(10)
                .with_value(U256::from(value))
        };
        // On the chain `a` sent two transactions, the first for most of its balance, and `b` holds
        // less than its second one costs.
        let txs = [
            tx(a, 0, 900_000),
            tx(a, 1, 0),
            tx(a, 2, 0),
            tx(b, 0, 0),
            tx(b, 1, 100_000),
            tx(b, 2, 0),
        ];
        for tx in &txs {
            pool.add_transaction(TransactionOrigin::External, tx.clone()).await.unwrap();
        }
        let mut announced = pool.pending_transactions_listener();
        let accounts = |address: &Address| {
            let nonce = if *address == a { 2 } else { 0 };
            Ok(Some(Account { nonce, balance: U256::from(300_000), ..Default::default() }))
        };
        reconcile(&pool, &head(1, 8_000_000), &spec(), accounts).unwrap();
        let hashes = |kept: Vec<Arc<ValidPoolTransaction<_>>>| {
            kept.iter().map(|tx| *tx.hash()).collect::<HashSet<_>>()
        };
        let expected = |kept: &[usize]| kept.iter().map(|i| *txs[*i].get_hash()).collect();
        assert_eq!(hashes(pool.pending_transactions()), expected(&[2, 3]));
        assert_eq!(hashes(pool.queued_transactions()), expected(&[4, 5]));
        assert!(announced.try_recv().is_err(), "what was pending is not announced again");
    }

    /// A sealed block `number` with the given gas limit.
    fn head(number: u64, gas_limit: u64) -> SealedBlock<Block> {
        let header = Header { number, gas_limit, ..Default::default() };
        Block { header, ..Default::default() }.seal_slow()
    }

    #[tokio::test]
    async fn reconciling_moves_the_validator_to_the_head_gas_limit() {
        // The genesis gas limit, 5,000, is under what a transfer costs; the head's is not.
        let provider = MockEthProvider::default()
            .with_chain_spec(spec_with_gas_limit(5_000))
            .with_genesis_block();
        let sender = test_signer(0).address();
        provider.add_account(sender, ExtendedAccount::new(0, U256::from(10).pow(U256::from(18))));
        let builder = EthTransactionValidatorBuilder::new(
            provider,
            EtcEvmConfig::new(Arc::new(spec_with_gas_limit(5_000))),
        );
        let validator = etc_validator(builder, InMemoryBlobStore::default(), Default::default(), 1);
        let pool = Pool::new(
            validator,
            CoinbaseTipOrdering::default(),
            InMemoryBlobStore::default(),
            Default::default(),
        );
        let refused = pool.add_transaction(TransactionOrigin::External, legacy()).await;
        let error = refused.expect_err("the genesis gas limit is below the transaction's");
        assert!(matches!(
            error.kind,
            PoolErrorKind::InvalidTransaction(InvalidPoolTransactionError::ExceedsGasLimit(..))
        ));

        reconcile(&pool, &head(1, 8_000_000), &spec(), |_| Ok(None)).unwrap();
        assert_eq!(pool.block_info().last_seen_block_number, 1);
        pool.add_transaction(TransactionOrigin::External, legacy()).await.unwrap();
    }

    #[test]
    fn an_unnotified_head_is_due_from_its_second_tick() {
        let (a, b) = (Some(B256::repeat_byte(0xa)), Some(B256::repeat_byte(0xb)));
        let mut unnotified = Unnotified::default();
        assert_eq!(unnotified.due(a), None);
        assert_eq!(unnotified.due(a), a);
        // A notified head between two ticks of `b` resets the count.
        assert_eq!(unnotified.due(b), None);
        assert_eq!(unnotified.due(None), None);
        assert_eq!(unnotified.due(b), None);
        assert_eq!(unnotified.due(b), b);
    }
}
