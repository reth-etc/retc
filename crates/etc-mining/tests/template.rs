//! The template build on a private chain: consensus and an independent execution accept what it
//! builds, the gas-limit vote, the timestamp, the miner's price filter and cancellation.

use alloy_chains::Chain;
use alloy_consensus::{
    proofs::calculate_ommers_root, Header, SignableTransaction, TxEip1559, TxLegacy,
    EMPTY_OMMER_ROOT_HASH,
};
use alloy_genesis::{Genesis, GenesisAccount};
use alloy_network::TxSignerSync;
use alloy_primitives::{address, Address, Bytes, TxKind, B256, U256};
use etc_chainspec::{EtcChainSpec, EtcForkBlocks, EtcParams};
use etc_consensus::{AncestorLookup, EtcConsensus, SealCheckPolicy};
use etc_evm::{rewards::block_rewards, EtcEvmConfig};
use etc_mining::{
    template::{
        gas_limit, BuiltTemplate, Interrupt, TemplateBuilder, TemplateError, TemplateParent,
    },
    MinerGasPrice, MiningConfig,
};
use reth_consensus::{Consensus, FullConsensus, HeaderValidator};
use reth_e2e_test_utils::wallet::test_signer;
use reth_ethereum_primitives::{Block, Receipt, TransactionSigned};
use reth_evm::{
    database::StateProviderDatabase,
    execute::{BlockExecutionOutput, Executor},
    ConfigureEvm,
};
use reth_primitives_traits::{Recovered, RecoveredBlock, SealedHeader};
use reth_provider::{
    providers::BlockchainProvider,
    test_utils::{create_test_provider_factory_with_chain_spec, MockNodeTypesWithDB},
    BlockWriter, EvmStateProviderAdapter, ExecutionOutcome, HashedPostStateProvider,
    HeaderProvider, ProviderFactory, StateProvider, StateRootProvider, TrieWriter,
};
use reth_transaction_pool::{
    blobstore::InMemoryBlobStore, noop::MockTransactionValidator, CoinbaseTipOrdering,
    EthPooledTransaction, LocalTransactionConfig, Pool, PoolConfig, TransactionOrigin,
    TransactionPool,
};
use std::{collections::HashMap, sync::Arc};

const MINER: Address = address!("0x00000000000000000000000000000000000000c0");
const UNCLE_A: Address = address!("0x00000000000000000000000000000000000000a1");
const UNCLE_B: Address = address!("0x00000000000000000000000000000000000000b1");
const RECIPIENT: Address = address!("0x00000000000000000000000000000000000000d0");
const CHAIN_ID: u64 = 61_000;
const GWEI: u128 = 1_000_000_000;

type TestPool = Pool<
    MockTransactionValidator<EthPooledTransaction>,
    CoinbaseTipOrdering<EthPooledTransaction>,
    InMemoryBlobStore,
>;
type Factory = ProviderFactory<MockNodeTypesWithDB>;
type Provider = BlockchainProvider<MockNodeTypesWithDB>;

/// The private chain of the node's proof-of-work e2e tests (every fork at genesis, the minimum
/// difficulty), with the first two test signers funded.
fn chain_spec() -> Arc<EtcChainSpec> {
    chain_spec_with_wasp(None)
}

/// [`chain_spec`] with Wasp at `wasp`.
fn chain_spec_with_wasp(wasp: Option<u64>) -> Arc<EtcChainSpec> {
    let funded = GenesisAccount::default().with_balance(U256::from(10u128.pow(21)));
    let mut genesis = Genesis::default()
        .with_difficulty(U256::from(131_072))
        .with_gas_limit(8_000_000)
        .with_timestamp(1_700_000_000)
        .extend_accounts([
            (test_signer(0).address(), funded.clone()),
            (test_signer(1).address(), funded),
        ]);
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
        magneto: Some(0),
        mystique: Some(0),
        spiral: Some(0),
        wasp,
    };
    let params = EtcParams {
        network_id: CHAIN_ID + 1,
        ecip1017_era_rounds: 5_000_000,
        ..Default::default()
    };
    Arc::new(EtcChainSpec::new(Chain::from_id(CHAIN_ID), genesis, blocks, params))
}

struct Setup {
    factory: Factory,
    consensus: Arc<EtcConsensus<EtcChainSpec>>,
    evm_config: EtcEvmConfig,
    pool: TestPool,
    genesis: SealedHeader,
}

impl Setup {
    /// A database at genesis and an empty pool.
    fn new() -> Self {
        Self::with_spec(chain_spec())
    }

    /// Like [`Self::new`], on `spec`.
    fn with_spec(spec: Arc<EtcChainSpec>) -> Self {
        // The database only needs the genesis block and state; the inner spec gives the same.
        let factory = create_test_provider_factory_with_chain_spec(Arc::new(spec.inner.clone()));
        reth_db_common::init::init_genesis(&factory).unwrap();
        let genesis = factory.sealed_header(0).unwrap().unwrap();
        assert_eq!(genesis.hash(), spec.inner.genesis_hash());
        let policy = SealCheckPolicy::Sampled { interval: u64::MAX, full_from: u64::MAX };
        let consensus = Arc::new(EtcConsensus::new(spec.clone()).with_seal_policy(policy));
        let pool = Pool::new(
            MockTransactionValidator::default(),
            CoinbaseTipOrdering::default(),
            InMemoryBlobStore::default(),
            PoolConfig { minimal_protocol_basefee: 1, ..Default::default() },
        );
        let evm_config = EtcEvmConfig::new(spec);
        Self { factory, consensus, evm_config, pool, genesis }
    }

    fn builder(&self, local: LocalTransactionConfig) -> TemplateBuilder<Provider, TestPool> {
        TemplateBuilder::new(
            BlockchainProvider::new(self.factory.clone()).unwrap(),
            self.pool.clone(),
            self.evm_config.clone(),
            self.consensus.clone(),
            local,
        )
    }

    /// A block on `parent` for `etherbase`, the head having arrived at `timestamp`.
    fn build(
        &self,
        parent: &SealedHeader,
        timestamp: u64,
        etherbase: Address,
        extra: &'static [u8],
        uncles: &[Header],
        with_txs: bool,
    ) -> BuiltTemplate {
        let config = config(etherbase, extra, None);
        self.builder(LocalTransactionConfig::default())
            .build(
                &TemplateParent::new(parent.clone(), timestamp),
                uncles,
                &config,
                &MinerGasPrice::default(),
                with_txs,
                &Interrupt::default(),
            )
            .unwrap()
    }

    async fn add(&self, origin: TransactionOrigin, tx: Recovered<TransactionSigned>) {
        let len = alloy_eips::eip2718::Encodable2718::encode_2718_len(tx.inner());
        self.pool.add_transaction(origin, EthPooledTransaction::new(tx, len)).await.unwrap();
    }
}

fn config(etherbase: Address, extra: &'static [u8], gas_limit_target: Option<u64>) -> MiningConfig {
    MiningConfig::new(etherbase, Bytes::from_static(extra), None, gas_limit_target, None, false)
}

fn legacy_tx(signer: u32, nonce: u64, gas_price: u128) -> Recovered<TransactionSigned> {
    let signer = test_signer(signer);
    let mut tx = TxLegacy {
        chain_id: Some(CHAIN_ID),
        nonce,
        gas_price,
        gas_limit: 21_000,
        to: TxKind::Call(RECIPIENT),
        value: U256::from(nonce + 1),
        input: Bytes::new(),
    };
    let signature = signer.sign_transaction_sync(&mut tx).unwrap();
    Recovered::new_unchecked(TransactionSigned::Legacy(tx.into_signed(signature)), signer.address())
}

/// Executes `block` through the ordinary executor on `state`: its output and state root.
fn execute(
    evm_config: &EtcEvmConfig,
    state: &dyn StateProvider,
    block: &RecoveredBlock<Block>,
) -> (BlockExecutionOutput<Receipt>, B256) {
    let adapter = EvmStateProviderAdapter(state);
    let output = evm_config.executor(StateProviderDatabase::new(&adapter)).execute(block).unwrap();
    let root = state.state_root(state.hashed_post_state(&output.state).unwrap()).unwrap();
    (output, root)
}

/// Header, against-parent, pre- and post-execution rules on `block`, with `output` from an
/// independent execution.
fn validate(
    consensus: &EtcConsensus<EtcChainSpec>,
    parent: &SealedHeader,
    block: &RecoveredBlock<Block>,
    output: &BlockExecutionOutput<Receipt>,
) {
    let header = block.sealed_block().sealed_header();
    consensus.validate_header(header).expect("header");
    consensus.validate_header_against_parent(header, parent).expect("header against parent");
    consensus.validate_block_pre_execution(block.sealed_block()).expect("pre-execution");
    consensus
        .validate_block_post_execution(block, &output.result, None, None)
        .expect("post-execution");
}

/// Writes `block` and its execution on top of the database's latest state.
fn persist(
    factory: &Factory,
    block: &RecoveredBlock<Block>,
    output: BlockExecutionOutput<Receipt>,
) {
    let state = factory.latest().unwrap();
    let hashed = state.hashed_post_state(&output.state).unwrap();
    let (_, trie_updates) = state.state_root_with_updates(hashed.clone()).unwrap();
    drop(state);
    let outcome =
        ExecutionOutcome::new(output.state, vec![output.result.receipts], block.number, vec![]);
    let provider = factory.provider_rw().unwrap();
    provider.append_blocks_with_state(vec![block.clone()], &outcome, hashed.into_sorted()).unwrap();
    provider.write_trie_updates(trie_updates).unwrap();
    provider.commit().unwrap();
}

fn senders(template: &BuiltTemplate) -> Vec<(Address, u64)> {
    use alloy_consensus::Transaction as _;
    template.block.transactions_with_sender().map(|(sender, tx)| (*sender, tx.nonce())).collect()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_block_with_transactions_and_two_uncles_passes_etc_consensus_and_matches_execution() {
    let setup = Setup::new();
    let genesis = setup.genesis.clone();
    let t0 = genesis.timestamp;
    for nonce in 0..2 {
        setup.add(TransactionOrigin::External, legacy_tx(0, nonce, GWEI)).await;
    }

    // Block 1 with two transactions, and two siblings of it that become block 2's uncles.
    let b1 = setup.build(&genesis, t0 + 13, MINER, b"b1", &[], true);
    let u1 = setup.build(&genesis, t0 + 14, UNCLE_A, b"ua", &[], false);
    let u2 = setup.build(&genesis, t0 + 15, UNCLE_B, b"ub", &[], false);
    assert_eq!(b1.block.body().transactions.len(), 2);
    assert_eq!(b1.block.extra_data.as_ref(), b"b1");
    let state = setup.factory.latest().unwrap();
    let (output, root) = execute(&setup.evm_config, &*state, &b1.block);
    assert_eq!(root, b1.block.state_root, "block 1: builder root == executor root");
    validate(&setup.consensus, &genesis, &b1.block, &output);
    drop(state);
    persist(&setup.factory, &b1.block, output);

    // The pool's view of the mined transactions does not matter: the state's nonces skip them.
    for nonce in 2..4 {
        setup.add(TransactionOrigin::External, legacy_tx(0, nonce, GWEI)).await;
    }
    let b1_header = b1.block.clone_sealed_header();
    let uncles = vec![u1.block.header().clone(), u2.block.header().clone()];
    let b2 = setup.build(&b1_header, b1_header.timestamp + 13, MINER, b"b2", &uncles, true);
    assert_eq!(b2.block.body().ommers, uncles);
    assert_eq!(b2.block.extra_data.as_ref(), b"b2");
    assert_eq!(b2.block.ommers_hash, calculate_ommers_root(&uncles));
    assert_ne!(b2.block.ommers_hash, EMPTY_OMMER_ROOT_HASH);
    assert_eq!(senders(&b2), vec![(test_signer(0).address(), 2), (test_signer(0).address(), 3)]);
    assert_eq!(
        b2.block.difficulty,
        setup.consensus.next_difficulty(&b1_header, b2.block.timestamp)
    );

    let known: HashMap<B256, (SealedHeader, Vec<Header>)> = [
        (genesis.hash(), (genesis.clone(), vec![])),
        (b1_header.hash(), (b1_header.clone(), vec![])),
    ]
    .into_iter()
    .collect();
    setup.consensus.set_ancestor_lookup(AncestorLookup::new(move |hash| known.get(&hash).cloned()));
    let state = setup.factory.latest().unwrap();
    let (output, root) = execute(&setup.evm_config, &*state, &b2.block);
    assert_eq!(root, b2.block.state_root, "block 2: builder root == executor root");
    validate(&setup.consensus, &b1_header, &b2.block, &output);

    // ECIP-1017 era 0: each uncle one block deep gets 7/8 of 5 ETC; the miner 5 ETC, 1/32 of it
    // per uncle, and the fees.
    let rewards = block_rewards(2, 0, [1, 1]);
    assert_eq!(rewards.uncles[0], U256::from(4_375_000_000_000_000_000u128));
    let balance = |addr: Address| {
        output.state.account(&addr).and_then(|a| a.info.as_ref()).map(|i| i.balance)
    };
    assert_eq!(balance(UNCLE_A), Some(rewards.uncles[0]));
    assert_eq!(balance(UNCLE_B), Some(rewards.uncles[1]));
    let before = state.basic_account(&MINER).unwrap().unwrap().balance;
    let fees = U256::from(GWEI * 21_000 * 2);
    assert_eq!(balance(MINER), Some(before + rewards.miner + fees));
}

fn dynamic_fee_tx(
    signer: u32,
    nonce: u64,
    max_fee_per_gas: u128,
    max_priority_fee_per_gas: u128,
) -> Recovered<TransactionSigned> {
    let signer = test_signer(signer);
    let mut tx = TxEip1559 {
        chain_id: CHAIN_ID,
        nonce,
        gas_limit: 21_000,
        max_fee_per_gas,
        max_priority_fee_per_gas,
        to: TxKind::Call(RECIPIENT),
        value: U256::from(1),
        ..Default::default()
    };
    let signature = signer.sign_transaction_sync(&mut tx).unwrap();
    Recovered::new_unchecked(
        TransactionSigned::Eip1559(tx.into_signed(signature)),
        signer.address(),
    )
}

/// ECIP-1131 test cases 6, 7, 8 and 10 through the template build: a type-2 transaction waits
/// for Wasp, whose first block has a zero base fee and the parent's gas limit, and every fee goes
/// to the miner.
#[tokio::test(flavor = "multi_thread")]
async fn a_wasp_block_pays_the_miner_every_fee_and_burns_nothing() {
    let setup = Setup::with_spec(chain_spec_with_wasp(Some(2)));
    let genesis = setup.genesis.clone();
    let t0 = genesis.timestamp;
    // 10 gwei fee cap, 2 gwei priority fee; and a legacy transaction at 1 gwei.
    setup.add(TransactionOrigin::External, dynamic_fee_tx(0, 0, 10 * GWEI, 2 * GWEI)).await;
    setup.add(TransactionOrigin::External, legacy_tx(1, 0, GWEI)).await;

    // Block 1 is before Wasp: the type-2 transaction is left out.
    let b1 = setup.build(&genesis, t0 + 13, MINER, b"b1", &[], true);
    assert_eq!(b1.block.base_fee_per_gas, None);
    assert_eq!(senders(&b1), vec![(test_signer(1).address(), 0)]);
    let state = setup.factory.latest().unwrap();
    let (output, root) = execute(&setup.evm_config, &*state, &b1.block);
    assert_eq!(root, b1.block.state_root);
    validate(&setup.consensus, &genesis, &b1.block, &output);
    drop(state);
    persist(&setup.factory, &b1.block, output);

    // The pool still holds the type-2 transaction.
    let b1_header = b1.block.clone_sealed_header();
    setup.add(TransactionOrigin::External, legacy_tx(1, 1, GWEI)).await;
    let b2 = setup.build(&b1_header, b1_header.timestamp + 13, MINER, b"b2", &[], true);
    assert_eq!(b2.block.base_fee_per_gas, Some(0));
    // One ordinary step of the vote, not a doubling.
    let step = b1_header.gas_limit / 1024 - 1;
    assert_eq!(b2.block.gas_limit, b1_header.gas_limit + step);
    assert_eq!(b2.block.body().transactions.len(), 2);
    let state = setup.factory.latest().unwrap();
    let (output, root) = execute(&setup.evm_config, &*state, &b2.block);
    assert_eq!(root, b2.block.state_root);
    validate(&setup.consensus, &b1_header, &b2.block, &output);

    let before = |addr: Address| state.basic_account(&addr).unwrap().unwrap_or_default().balance;
    let after = |addr: Address| {
        output.state.account(&addr).and_then(|a| a.info.as_ref()).map(|i| i.balance).unwrap()
    };
    let fees = U256::from(2 * GWEI * 21_000 + GWEI * 21_000);
    let reward = block_rewards(2, 0, []).miner;
    assert_eq!(after(MINER), before(MINER) + reward + fees);
    // The sender pays the priority fee, not the fee cap, and the value.
    let sender = test_signer(0).address();
    assert_eq!(after(sender), before(sender) - U256::from(2 * GWEI * 21_000 + 1));
    let legacy = test_signer(1).address();
    assert_eq!(after(legacy), before(legacy) - U256::from(GWEI * 21_000 + 2));
    // Nothing else is credited: the recipient gets the two values only.
    assert_eq!(after(RECIPIENT), before(RECIPIENT) + U256::from(1 + 2));
    let changed: Vec<Address> = output.state.state.keys().copied().collect();
    assert_eq!(changed.len(), 4, "{changed:?}");
}

#[test]
fn gas_limit_moves_8m_parent_toward_30m_by_parent_over_1024_minus_1() {
    assert_eq!(gas_limit(8_000_000, 30_000_000), 8_000_000 + 8_000_000 / 1024 - 1);
    let setup = Setup::new();
    let template =
        setup.build(&setup.genesis, setup.genesis.timestamp + 13, MINER, b"", &[], false);
    assert_eq!(setup.genesis.gas_limit, 8_000_000);
    assert_eq!(template.block.gas_limit, 8_007_811);
}

#[test]
fn gas_limit_target_8m_keeps_an_8m_parent() {
    assert_eq!(gas_limit(8_000_000, 8_000_000), 8_000_000);
    let setup = Setup::new();
    let template = setup
        .builder(LocalTransactionConfig::default())
        .build(
            &TemplateParent::new(setup.genesis, 0),
            &[],
            &config(MINER, b"", Some(8_000_000)),
            &MinerGasPrice::default(),
            false,
            &Interrupt::default(),
        )
        .unwrap();
    assert_eq!(template.block.gas_limit, 8_000_000);
}

#[test]
fn gas_limit_parent_above_target_moves_down() {
    assert_eq!(gas_limit(40_000_000, 30_000_000), 40_000_000 - (40_000_000 / 1024 - 1));
    let setup = Setup::new();
    let template = setup
        .builder(LocalTransactionConfig::default())
        .build(
            &TemplateParent::new(setup.genesis, 0),
            &[],
            &config(MINER, b"", Some(5_000_000)),
            &MinerGasPrice::default(),
            false,
            &Interrupt::default(),
        )
        .unwrap();
    assert_eq!(template.block.gas_limit, 8_000_000 - (8_000_000 / 1024 - 1));
}

#[test]
fn gas_limit_targets_at_least_5000_one_step_at_a_time() {
    assert_eq!(gas_limit(5000, 0), 5000);
    assert_eq!(gas_limit(5003, 0), 5000);
    assert_eq!(gas_limit(5003, 10_000), 5006);
    // A parent below the minimum climbs by its own step, not straight to it.
    assert_eq!(gas_limit(4000, 0), 4002);
    // Below 1024 the step wraps, as in the reference arithmetic.
    assert_eq!(gas_limit(1000, 0), 999);
}

#[test]
fn timestamp_is_parent_plus_one_when_the_head_time_is_not_later() {
    let setup = Setup::new();
    let t0 = setup.genesis.timestamp;
    assert_eq!(TemplateParent::new(setup.genesis.clone(), t0).timestamp(), t0 + 1);
    assert_eq!(TemplateParent::new(setup.genesis.clone(), t0 - 5).timestamp(), t0 + 1);
    assert_eq!(TemplateParent::new(setup.genesis.clone(), t0 + 9).timestamp(), t0 + 9);
    let template = setup.build(&setup.genesis, t0, MINER, b"", &[], false);
    assert_eq!(template.block.timestamp, t0 + 1);
}

/// Builds with transactions at a miner price of 2 gwei and the given locality configuration.
fn build_at_two_gwei(setup: &Setup, local: LocalTransactionConfig) -> BuiltTemplate {
    let price = MinerGasPrice::default();
    price.set(2 * GWEI);
    setup
        .builder(local)
        .build(
            &TemplateParent::new(setup.genesis.clone(), setup.genesis.timestamp + 13),
            &[],
            &config(MINER, b"", None),
            &price,
            true,
            &Interrupt::default(),
        )
        .unwrap()
}

#[tokio::test(flavor = "multi_thread")]
async fn a_remote_transaction_below_the_price_is_skipped_with_its_senders_later_ones() {
    let setup = Setup::new();
    // Signer 0: 1 gwei, then 3 gwei; the second cannot run without the first.
    setup.add(TransactionOrigin::External, legacy_tx(0, 0, GWEI)).await;
    setup.add(TransactionOrigin::External, legacy_tx(0, 1, 3 * GWEI)).await;
    // Signer 1 pays the price.
    setup.add(TransactionOrigin::External, legacy_tx(1, 0, 2 * GWEI)).await;

    let template = build_at_two_gwei(&setup, LocalTransactionConfig::default());
    assert_eq!(senders(&template), vec![(test_signer(1).address(), 0)]);
    // Only the template skips them: the pool keeps all three.
    assert_eq!(setup.pool.pool_size().total, 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_local_transaction_below_the_price_is_included() {
    let setup = Setup::new();
    // Local by origin (this node's RPC) and local by address (`--txpool.locals`).
    setup.add(TransactionOrigin::Local, legacy_tx(0, 0, GWEI)).await;
    setup.add(TransactionOrigin::External, legacy_tx(1, 0, GWEI)).await;
    let mut local = LocalTransactionConfig::default();
    local.local_addresses.insert(test_signer(1).address());

    let template = build_at_two_gwei(&setup, local);
    let mut included = senders(&template);
    included.sort();
    let mut expected = vec![(test_signer(0).address(), 0), (test_signer(1).address(), 0)];
    expected.sort();
    assert_eq!(included, expected);

    // With `--txpool.nolocals` nothing is local, so neither pays enough.
    let nolocals = LocalTransactionConfig { no_exemptions: true, ..Default::default() };
    assert!(build_at_two_gwei(&setup, nolocals).block.body().transactions.is_empty());
}

fn interrupt(stop: bool) -> Interrupt {
    let interrupt = Interrupt::default();
    if stop {
        interrupt.stop();
    }
    interrupt
}

#[tokio::test(flavor = "multi_thread")]
async fn local_transactions_come_before_better_paying_remote_ones() {
    let setup = Setup::new();
    setup.add(TransactionOrigin::External, legacy_tx(1, 0, 3 * GWEI)).await;
    setup.add(TransactionOrigin::Local, legacy_tx(0, 0, GWEI)).await;
    let template = setup.build(&setup.genesis, setup.genesis.timestamp + 13, MINER, b"", &[], true);
    assert_eq!(
        senders(&template),
        vec![(test_signer(0).address(), 0), (test_signer(1).address(), 0)]
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_discarded_build_is_not_finished() {
    let setup = Setup::new();
    setup.add(TransactionOrigin::External, legacy_tx(0, 0, GWEI)).await;
    let interrupt = Interrupt::default();
    interrupt.discard();
    let result = setup.builder(LocalTransactionConfig::default()).build(
        &TemplateParent::new(setup.genesis.clone(), setup.genesis.timestamp + 13),
        &[],
        &config(MINER, b"", None),
        &MinerGasPrice::default(),
        true,
        &interrupt,
    );
    assert!(matches!(result, Err(TemplateError::Discarded)));
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_stops_the_transaction_loop() {
    let setup = Setup::new();
    setup.add(TransactionOrigin::External, legacy_tx(0, 0, GWEI)).await;
    let parent = TemplateParent::new(setup.genesis.clone(), setup.genesis.timestamp + 13);
    let build = |cancel: bool| {
        setup
            .builder(LocalTransactionConfig::default())
            .build(
                &parent,
                &[],
                &config(MINER, b"", None),
                &MinerGasPrice::default(),
                true,
                &interrupt(cancel),
            )
            .unwrap()
    };

    let cancelled = build(true);
    assert!(cancelled.interrupted);
    assert!(cancelled.block.body().transactions.is_empty());
    // The block is still a complete, executable template.
    let state = setup.factory.latest().unwrap();
    let (_, root) = execute(&setup.evm_config, &*state, &cancelled.block);
    assert_eq!(root, cancelled.block.state_root);

    let full = build(false);
    assert!(!full.interrupted);
    assert_eq!(full.block.body().transactions.len(), 1);
}
