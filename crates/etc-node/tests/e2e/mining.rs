//! Mining over JSON-RPC: a miner node and a peer on a private chain whose genesis sets
//! `minimumDifficulty` to 16, both verifying every seal. The test solves each work with the light
//! hash from `eth_getWork` alone, so a solution costs about sixteen hashes.

use alloy_consensus::{SignableTransaction, TxLegacy};
use alloy_eips::eip2718::Encodable2718;
use alloy_genesis::Genesis;
use alloy_network::TxSignerSync;
use alloy_primitives::{address, Address, Bytes, TxKind, B256, B64, U256, U64};
use alloy_provider::Provider;
use clap::Parser;
use etc_chainspec::{
    difficulty::{calculate_difficulty, DifficultyParams},
    EtcChainSpec, EtcHardforks,
};
use etc_consensus::RequiredBlocks;
use etc_engine::engine_tree_config;
use etc_etchash::{
    dataset::{file_name, MAGIC},
    dataset_size, hashimoto_full, hashimoto_light, make_cache, seal_hash,
    seed_hash,
    store::DatasetStore,
    CacheEpoch, EpochSchedule,
};
use etc_evm::rewards::{uncle_inclusion_bonus, uncle_reward, winner_reward_by_era};
use etc_mining::work::Template;
use etc_node::{compose, create_tables, EtcArgs, EtcLaunch, EtcNode, Wiring};
use eyre::{ensure, eyre};
use futures::StreamExt;
use reth_engine_primitives::ConsensusEngineEvent;
use reth_e2e_test_utils::{
    wait::poll_until, wallet::test_signer, E2ETestSetupBuilder, NodeHelperType,
};
use reth_node_core::args::RpcServerArgs;
use reth_provider::HeaderProvider;
use reth_transaction_pool::TransactionPool;
use serde_json::{json, Map, Value};
use std::{
    collections::HashMap,
    io::Write as _,
    path::Path,
    sync::{Arc, LazyLock, Mutex},
    time::Duration,
};
use tempfile::NamedTempFile;

use crate::teardown::Teardown;

type TestNode = NodeHelperType<EtcNode>;

const CHAIN_ID: u64 = 61_000;
const GWEI: u128 = 1_000_000_000;
const MINIMUM_DIFFICULTY: u64 = 16;
/// Era 0 rewards: 5 ETC per block, 5/32 ETC per included uncle, 35/8 ETC to an uncle one block deep.
const BLOCK_REWARD: U256 = U256::from_limbs([5_000_000_000_000_000_000, 0, 0, 0]);
const INCLUSION_BONUS: U256 = U256::from_limbs([156_250_000_000_000_000, 0, 0, 0]);
const UNCLE_REWARD_DEPTH_1: U256 = U256::from_limbs([4_375_000_000_000_000_000, 0, 0, 0]);
/// The miner node's `--miner.etherbase`.
const ETHERBASE: Address = address!("0x00000000000000000000000000000000000000e7");
/// Test signers funded at genesis.
const FUNDED: u32 = 4;

static CHAIN: LazyLock<Arc<EtcChainSpec>> = LazyLock::new(chain);

/// Every ETC fork at genesis, read by `EtcChainSpec::from_genesis`: `--chain` would read these
/// keys in the Ethereum Classic genesis format, which ignores `minimumDifficulty`.
fn chain() -> Arc<EtcChainSpec> {
    let alloc: Map<String, Value> = (0..FUNDED)
        .map(|i| {
            (test_signer(i).address().to_string(), json!({ "balance": "0x3635c9adc5dea00000" }))
        })
        .collect();
    let genesis: Genesis = serde_json::from_value(json!({
        "config": {
            "chainId": CHAIN_ID,
            "networkId": CHAIN_ID + 1,
            "homesteadBlock": 0,
            "ecip1015Block": 0,
            "dieHardBlock": 0,
            "gothamBlock": 0,
            "ecip1041Block": 0,
            "atlantisBlock": 0,
            "aghartaBlock": 0,
            "phoenixBlock": 0,
            "thanosBlock": 0,
            "magnetoBlock": 0,
            "mystiqueBlock": 0,
            "spiralBlock": 0,
            "ecip1017EraRounds": 5_000_000,
            "minimumDifficulty": MINIMUM_DIFFICULTY,
            "ethash": {}
        },
        "nonce": "0x0",
        "timestamp": "0x6553f100",
        "extraData": "0x",
        "gasLimit": "0x7a1200",
        "difficulty": U256::from(MINIMUM_DIFFICULTY),
        "alloc": alloc,
    }))
    .expect("a valid genesis");
    let spec = EtcChainSpec::from_genesis(genesis).expect("a valid ETC genesis");
    assert_eq!(spec.minimum_difficulty(), MINIMUM_DIFFICULTY);
    Arc::new(spec)
}

#[derive(Debug, Parser)]
struct Cmd {
    #[command(flatten)]
    etc: EtcArgs,
}

/// Launches a node from the `retc node` flags `flags`, composed as `retc node` composes it.
/// Returns the node and its node type, which holds the mining handle.
async fn launch(flags: &[&str]) -> eyre::Result<(TestNode, EtcNode)> {
    let args = Cmd::try_parse_from(std::iter::once("retc").chain(flags.iter().copied()))?.etc;
    args.validate()?;
    ensure!(args.seal_check_interval == 1, "every seal is verified");
    let mining = args.mining_config(None, reth_chainspec::EthChainSpec::chain_id(&**CHAIN))?;
    let EtcLaunch { node, driver, backfill } =
        compose(
            args,
            mining,
            RequiredBlocks::none(),
            Wiring::Alone { trusted: RequiredBlocks::none() },
        );
    let (driver, backfill) = (Mutex::new(Some(driver)), Mutex::new(Some(backfill)));
    let etc_node = node.clone();
    let (test_node, _wallet) = E2ETestSetupBuilder::<EtcNode>::new(1, CHAIN.clone())
        .with_node(move |_| node.clone())
        .with_backfill(move |config| {
            let etl_dir = config.datadir().data_dir().join("etl-tmp");
            backfill.lock().unwrap().take().expect("one node").build(etl_dir)
        })
        .with_tree_config_modifier(engine_tree_config)
        .with_rpc_modifier(|rpc| RpcServerArgs { disable_auth_server: true, ..rpc })
        // `retc node`'s pool floor and boot sync state; the harness does not read its defaults.
        .with_node_config_modifier(|mut config| {
            config.txpool.minimal_protocol_basefee = 1;
            config.debug.startup_sync_state_idle = false;
            config
        })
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

/// Launches a node that mines to [`ETHERBASE`] with its datasets in `dagdir`.
async fn launch_miner(dagdir: &Path) -> eyre::Result<(TestNode, EtcNode)> {
    let etherbase = ETHERBASE.to_string();
    let dagdir = dagdir.to_str().ok_or_else(|| eyre!("a UTF-8 path"))?;
    launch(&["--mine", "--miner.etherbase", &etherbase, "--ethash.dagdir", dagdir]).await
}

/// A node that mines to [`ETHERBASE`] and a peer that does not, connected.
struct Pair {
    /// Stops both nodes first, as the test ends.
    _teardown: Teardown,
    miner: TestNode,
    miner_type: EtcNode,
    peer: TestNode,
    /// Holds the miner's dataset directory under a regular file, so a submission's dataset
    /// generation fails at once instead of writing 1 GiB.
    _dagdir: NamedTempFile,
}

impl Pair {
    async fn launch() -> eyre::Result<Self> {
        reth_tracing::init_test_tracing();
        let dagdir = NamedTempFile::new()?;
        let (mut miner, miner_type) = launch_miner(&dagdir.path().join("dags")).await?;
        let (mut peer, _) = launch(&[]).await?;
        peer.connect(&mut miner).await;
        let _teardown = Teardown::of([&miner, &peer]);
        Ok(Self { _teardown, miner, miner_type, peer, _dagdir: dagdir })
    }

    /// The template the miner serves as work once `ready` holds for it, and that work as
    /// `eth_getWork` answers it.
    async fn work_when(&self, ready: impl Fn(&Template) -> bool) -> eyre::Result<(Template, Work)> {
        let handle = self.miner_type.mining_handle().ok_or_else(|| eyre!("no mining service"))?;
        let templates = handle.current_template();
        poll_until("a template served as work", || async {
            let Some(template) = templates.borrow().clone().filter(|t| ready(t)) else {
                return Ok(None);
            };
            let work = get_work(&self.miner).await?;
            Ok(work
                .filter(|work| work.pow_hash == seal_hash(template.header()))
                .map(|w| (template, w)))
        })
        .await
    }

    /// Solves the work of block `number`, submits it and returns the block once it is the head.
    async fn mine(&self, number: u64) -> eyre::Result<Value> {
        let work = work_for(&self.miner, number).await?;
        let (nonce, mix) = solve(work, 0).await?;
        ensure!(submit(&self.miner, work, nonce, mix).await?, "block {number} refused");
        block(&self.miner, number).await
    }
}

/// The answer to `method`, or the error's code and message.
async fn try_call(
    node: &TestNode,
    method: &'static str,
    params: Value,
) -> eyre::Result<Result<Value, (i64, String)>> {
    match node.rpc_provider().raw_request::<_, Value>(method.into(), params).await {
        Ok(value) => Ok(Ok(value)),
        Err(err) => match err.as_error_resp() {
            Some(resp) => Ok(Err((resp.code, resp.message.to_string()))),
            None => Err(eyre!("{method}: {err}")),
        },
    }
}

/// The answer to `method`; an error answer fails.
async fn call(node: &TestNode, method: &'static str, params: Value) -> eyre::Result<Value> {
    try_call(node, method, params)
        .await?
        .map_err(|(code, message)| eyre!("{method}: {code} {message}"))
}

/// An `eth_getWork` answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Work {
    pow_hash: B256,
    seed_hash: B256,
    target: U256,
    number: u64,
}

/// The current work, `None` while there is none.
async fn get_work(node: &TestNode) -> eyre::Result<Option<Work>> {
    let Ok(answer) = try_call(node, "eth_getWork", json!([])).await? else { return Ok(None) };
    let field =
        |i: usize| answer.get(i).cloned().ok_or_else(|| eyre!("getWork has 4 fields: {answer}"));
    Ok(Some(Work {
        pow_hash: serde_json::from_value(field(0)?)?,
        seed_hash: serde_json::from_value(field(1)?)?,
        target: U256::from_be_bytes(serde_json::from_value::<B256>(field(2)?)?.0),
        number: serde_json::from_value::<U64>(field(3)?)?.to(),
    }))
}

/// Waits for work on block `number`.
async fn work_for(node: &TestNode, number: u64) -> eyre::Result<Work> {
    poll_until(format!("work for block {number}"), || async {
        Ok(get_work(node).await?.filter(|work| work.number == number))
    })
    .await
}

async fn submit(node: &TestNode, work: Work, nonce: u64, mix: B256) -> eyre::Result<bool> {
    let params = json!([B64::from(nonce.to_be_bytes()), work.pow_hash, mix]);
    let answer = call(node, "eth_submitWork", params).await?;
    answer.as_bool().ok_or_else(|| eyre!("submitWork answered {answer}"))
}

/// Epoch caches, built once per process.
static CACHES: LazyLock<Mutex<HashMap<CacheEpoch, Arc<Vec<u8>>>>> = LazyLock::new(Default::default);

/// The light hash of `nonce` for `work`: `(mix_hash, whether it meets the target)`.
fn light_hash(work: Work, nonce: u64) -> (B256, bool) {
    let schedule = EpochSchedule::new(CHAIN.ecip1099_block());
    let key = schedule.cache_epoch(work.number);
    let cache =
        CACHES.lock().unwrap().entry(key).or_insert_with(|| Arc::new(make_cache(key))).clone();
    let (mix, result) =
        hashimoto_light(work.pow_hash, nonce, dataset_size(schedule.epoch(work.number)), &cache);
    (mix, U256::from_be_bytes(result.0) <= work.target)
}

/// The first nonce from `from` that solves `work`, and its mix hash.
async fn solve(work: Work, from: u64) -> eyre::Result<(u64, B256)> {
    Ok(tokio::task::spawn_blocking(move || {
        (from..)
            .find_map(|nonce| match light_hash(work, nonce) {
                (mix, true) => Some((nonce, mix)),
                _ => None,
            })
            .expect("a solution")
    })
    .await?)
}

/// Waits for `node`'s canonical block `number`.
async fn block(node: &TestNode, number: u64) -> eyre::Result<Value> {
    poll_until(format!("block {number}"), || async {
        let block = call(node, "eth_getBlockByNumber", json!([U64::from(number), false])).await?;
        Ok((!block.is_null()).then_some(block))
    })
    .await
}

async fn balance(node: &TestNode, address: Address, number: u64) -> eyre::Result<U256> {
    Ok(serde_json::from_value(
        call(node, "eth_getBalance", json!([address, U64::from(number)])).await?,
    )?)
}

/// A signed legacy transfer from test signer `signer` and its hash.
fn transfer(signer: u32, gas_price: u128) -> (Bytes, B256) {
    let mut tx = TxLegacy {
        chain_id: Some(CHAIN_ID),
        nonce: 0,
        gas_limit: 21_000,
        gas_price,
        to: TxKind::Call(Address::repeat_byte(0x42)),
        value: U256::from(1),
        ..Default::default()
    };
    let signature = test_signer(signer).sign_transaction_sync(&mut tx).expect("signed");
    let signed = tx.into_signed(signature);
    (signed.encoded_2718().into(), *signed.hash())
}

/// Sends `tx` to `node`'s RPC, which makes it local there.
async fn send(node: &TestNode, (raw, hash): &(Bytes, B256)) -> eyre::Result<B256> {
    let sent: B256 =
        serde_json::from_value(call(node, "eth_sendRawTransaction", json!([raw])).await?)?;
    ensure!(sent == *hash);
    Ok(sent)
}

fn hashes(block: &Value, field: &str) -> eyre::Result<Vec<B256>> {
    Ok(serde_json::from_value(block[field].clone())?)
}

fn hash_of(block: &Value) -> eyre::Result<B256> {
    Ok(serde_json::from_value(block["hash"].clone())?)
}

#[tokio::test(flavor = "multi_thread")]
async fn get_work_solve_and_submit_work_is_true() -> eyre::Result<()> {
    let pair = Pair::launch().await?;
    let work = work_for(&pair.miner, 1).await?;
    assert_eq!(work.seed_hash, B256::ZERO, "epoch 0");
    assert_eq!(work.target, U256::from(1) << 252, "2^256 / 16");
    let (nonce, mix) = solve(work, 0).await?;
    assert!(submit(&pair.miner, work, nonce, mix).await?);
    Ok(())
}

/// A node without CPU threads checks an RPC solution over the dataset once it exists.
#[tokio::test(flavor = "multi_thread")]
async fn submit_work_without_cpu_threads_is_checked_over_the_dataset() -> eyre::Result<()> {
    reth_tracing::init_test_tracing();
    // An all-zero epoch-0 dataset, sparse so nothing near 1 GiB is written: only a seal found
    // over its items passes, so the light solution must be refused. Epoch 1 is there too, so
    // the next-epoch pregeneration a submission triggers loads it instead of generating 1 GiB.
    let dagdir = tempfile::tempdir()?;
    let epoch = EpochSchedule::new(CHAIN.ecip1099_block()).cache_epoch(1);
    for n in [epoch.epoch, epoch.epoch + 1] {
        let name = file_name(n, seed_hash(n, epoch.epoch_length));
        let file = std::fs::File::create(dagdir.path().join(name))?;
        (&file).write_all(&MAGIC)?;
        file.set_len((MAGIC.len() + dataset_size(n)) as u64)?;
    }
    let store = DatasetStore::new(dagdir.path(), 1, 1, EpochSchedule::new(CHAIN.ecip1099_block()));
    let dataset = store.get(epoch).ok_or_else(|| eyre!("the zero dataset loads"))?;

    let (miner, miner_type) = launch_miner(dagdir.path()).await?;
    let _teardown = Teardown::of([&miner]);
    let mut engine_events = miner.inner.add_ons_handle.engine_events.new_listener();
    assert!(!miner_type.cpu_miner_running());
    let work = work_for(&miner, 1).await?;
    let full = |nonce| hashimoto_full(work.pow_hash, nonce, dataset.full_size(), &*dataset);
    let nonce = (0u64..)
        .find(|&nonce| U256::from_be_bytes(full(nonce).1 .0) <= work.target)
        .ok_or_else(|| eyre!("a solution"))?;
    let (light_nonce, light_mix) = solve(work, 0).await?;
    assert!(!submit(&miner, work, light_nonce, light_mix).await?);
    assert!(submit(&miner, work, nonce, full(nonce).0).await?);
    // The engine checks the seal over the real cache and refuses the block, with the expected
    // ERROR lines "Failed to validate header" (the engine) and "the node's own block is invalid"
    // (the driver, which the teardown may stop first), both for "invalid mix hash".
    let refused = tokio::time::timeout(Duration::from_secs(60), async {
        while let Some(event) = engine_events.next().await {
            if let ConsensusEngineEvent::InvalidBlock { block, error } = event
                && block.number == 1
            {
                return Some(error);
            }
        }
        None
    })
    .await?;
    let error = refused.ok_or_else(|| eyre!("the engine's events ended"))?;
    assert!(error.contains("invalid mix hash"), "{error}");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_mined_block_pays_the_etherbase_and_reaches_the_peer() -> eyre::Result<()> {
    let pair = Pair::launch().await?;
    let mined = pair.mine(1).await?;
    assert_eq!(mined["miner"], json!(ETHERBASE));
    assert_eq!(mined["difficulty"], json!(U256::from(MINIMUM_DIFFICULTY)));
    assert_eq!(balance(&pair.miner, ETHERBASE, 0).await?, U256::ZERO);
    assert_eq!(winner_reward_by_era(0), BLOCK_REWARD);
    assert_eq!(balance(&pair.miner, ETHERBASE, 1).await?, BLOCK_REWARD);

    // The peer imports it over devp2p, seal checked.
    let followed = block(&pair.peer, 1).await?;
    assert_eq!(hash_of(&followed)?, hash_of(&mined)?);
    assert_eq!(balance(&pair.peer, ETHERBASE, 1).await?, BLOCK_REWARD);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_transaction_is_pending_with_the_real_difficulty_then_mined() -> eyre::Result<()> {
    let pair = Pair::launch().await?;
    // The cheaper ones first: with no base fee the block orders by gas price. A 1 wei price is
    // mined only if the pool's pending base fee is 0.
    let tiny = send(&pair.miner, &transfer(2, 1)).await?;
    let cheap = send(&pair.miner, &transfer(1, 2 * GWEI)).await?;
    let dear = send(&pair.miner, &transfer(0, 3 * GWEI)).await?;

    // Until the first full template lands, "pending" is forwarded to Reth's own block.
    let pending = poll_until("three transactions pending in the template", || async {
        let pending = call(&pair.miner, "eth_getBlockByNumber", json!(["pending", false])).await?;
        let ready = pending["hash"].is_null() && hashes(&pending, "transactions")?.len() == 3;
        Ok(ready.then_some(pending))
    })
    .await?;
    assert_eq!(hashes(&pending, "transactions")?, vec![dear, cheap, tiny]);
    assert_eq!(pending["number"], "0x1");
    assert_eq!(pending["hash"], Value::Null);
    let genesis = pair.miner.inner.provider.sealed_header(0)?.ok_or_else(|| eyre!("genesis"))?;
    let timestamp: U64 = serde_json::from_value(pending["timestamp"].clone())?;
    let expected = calculate_difficulty(
        &DifficultyParams::from_chain_spec(&**CHAIN),
        &genesis,
        timestamp.to(),
    );
    // At the floor the next difficulty equals the parent's, so this cannot tell a copied one.
    assert_eq!(expected, U256::from(MINIMUM_DIFFICULTY));
    assert_eq!(pending["difficulty"], json!(expected));

    let (_, work) = pair.work_when(|t| t.body().transactions.len() == 3).await?;
    let (nonce, mix) = solve(work, 0).await?;
    assert!(submit(&pair.miner, work, nonce, mix).await?);
    let mined = block(&pair.miner, 1).await?;
    assert_eq!(hashes(&mined, "transactions")?, vec![dear, cheap, tiny]);
    assert_eq!(mined["difficulty"], json!(expected));
    for tx in [dear, cheap, tiny] {
        let receipt = call(&pair.miner, "eth_getTransactionReceipt", json!([tx])).await?;
        assert_eq!(receipt["status"], "0x1", "{tx}");
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn two_solutions_for_one_work_give_a_side_block_the_next_block_includes_as_uncle(
) -> eyre::Result<()> {
    let pair = Pair::launch().await?;
    let work = work_for(&pair.miner, 1).await?;
    let first = solve(work, 0).await?;
    let second = solve(work, first.0 + 1).await?;
    assert!(submit(&pair.miner, work, first.0, first.1).await?);
    assert!(submit(&pair.miner, work, second.0, second.1).await?);
    let head = block(&pair.miner, 1).await?;
    let head_nonce: B64 = serde_json::from_value(head["nonce"].clone())?;
    let side_nonce = if u64::from_be_bytes(head_nonce.0) == first.0 { second.0 } else { first.0 };

    // The side block reaches the template once the driver records it as a candidate.
    let (_, work) =
        pair.work_when(|t| t.header().number == 2 && t.body().ommers.len() == 1).await?;
    let (nonce, mix) = solve(work, 0).await?;
    assert!(submit(&pair.miner, work, nonce, mix).await?);
    let mined = block(&pair.miner, 2).await?;
    let uncles = hashes(&mined, "uncles")?;
    assert_eq!(uncles.len(), 1);
    assert_ne!(uncles[0], hash_of(&head)?);
    let uncle =
        call(&pair.miner, "eth_getUncleByBlockNumberAndIndex", json!(["0x2", "0x0"])).await?;
    assert_eq!(uncle["number"], "0x1");
    assert_eq!(uncle["nonce"], json!(B64::from(side_nonce.to_be_bytes())));

    // Two winner rewards, the inclusion bonus and the uncle's own reward, all to the etherbase.
    assert_eq!(uncle_inclusion_bonus(0), INCLUSION_BONUS);
    assert_eq!(uncle_reward(0, 2, 1), UNCLE_REWARD_DEPTH_1);
    let expected = BLOCK_REWARD * U256::from(2) + INCLUSION_BONUS + UNCLE_REWARD_DEPTH_1;
    assert_eq!(balance(&pair.miner, ETHERBASE, 2).await?, expected);
    // The peer checks the uncle rules and follows.
    assert_eq!(hash_of(&block(&pair.peer, 2).await?)?, hash_of(&mined)?);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn a_wrong_nonce_is_false() -> eyre::Result<()> {
    let pair = Pair::launch().await?;
    let work = work_for(&pair.miner, 1).await?;
    let (nonce, mix) = solve(work, 0).await?;
    let wrong = (nonce + 1..).find(|n| !light_hash(work, *n).1).expect("a failing nonce");
    assert!(!submit(&pair.miner, work, wrong, mix).await?);
    assert!(!submit(&pair.miner, work, wrong, light_hash(work, wrong).0).await?);
    // The work was live all along.
    assert!(submit(&pair.miner, work, nonce, mix).await?);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn eth_hashrate_eth_mining_and_eth_coinbase_answer() -> eyre::Result<()> {
    let pair = Pair::launch().await?;
    work_for(&pair.miner, 1).await?;
    assert_eq!(call(&pair.miner, "eth_mining", json!([])).await?, json!(true));
    assert_eq!(call(&pair.miner, "eth_coinbase", json!([])).await?, json!(ETHERBASE));
    let id = B256::repeat_byte(7);
    assert_eq!(call(&pair.miner, "eth_submitHashrate", json!(["0x100", id])).await?, json!(true));
    assert_eq!(call(&pair.miner, "eth_hashrate", json!([])).await?, "0x100");
    assert_eq!(call(&pair.peer, "eth_mining", json!([])).await?, json!(false));
    Ok(())
}

/// Mines blocks 1 to `head` on top of genesis, then waits until the miner serves work on `head`,
/// so its own head number has moved too.
async fn mine_to(pair: &Pair, head: u64) -> eyre::Result<()> {
    for number in 1..=head {
        pair.mine(number).await?;
    }
    work_for(&pair.miner, head + 1).await?;
    Ok(())
}

/// Two solutions of block 1's work, far from the nonces `mine` finds so each stays a block of
/// its own.
async fn two_old_solutions(pair: &Pair) -> eyre::Result<(Work, (u64, B256), (u64, B256))> {
    let old = work_for(&pair.miner, 1).await?;
    let first = solve(old, 1 << 40).await?;
    let second = solve(old, first.0 + 1).await?;
    Ok((old, first, second))
}

#[tokio::test(flavor = "multi_thread")]
async fn work_older_than_seven_blocks_is_false() -> eyre::Result<()> {
    let pair = Pair::launch().await?;
    let (old, first, second) = two_old_solutions(&pair).await?;
    // Six blocks behind the work served on head 6: still taken, as a side block.
    mine_to(&pair, 6).await?;
    assert!(submit(&pair.miner, old, first.0, first.1).await?);
    pair.mine(7).await?;
    pair.mine(8).await?;
    work_for(&pair.miner, 9).await?;
    assert!(!submit(&pair.miner, old, second.0, second.1).await?);
    Ok(())
}

/// Work on block N is refused once N + 6 is the head, when the served work is seven blocks ahead.
#[tokio::test(flavor = "multi_thread")]
async fn work_seven_blocks_behind_the_served_work_is_false() -> eyre::Result<()> {
    let pair = Pair::launch().await?;
    let (old, first, _) = two_old_solutions(&pair).await?;
    mine_to(&pair, 7).await?;
    assert!(!submit(&pair.miner, old, first.0, first.1).await?);
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn miner_set_gas_price_holds_back_a_peers_cheap_transaction_but_not_a_local_one(
) -> eyre::Result<()> {
    let pair = Pair::launch().await?;
    // At the default price the peer's 2 gwei transaction enters the pool before the raise.
    let peer_early = send(&pair.peer, &transfer(1, 2 * GWEI)).await?;
    poll_until("the peer's early transaction at the miner", || async {
        Ok(pair.miner.inner.pool.contains(&peer_early).then_some(()))
    })
    .await?;
    let price = U256::from(5 * GWEI);
    assert_eq!(call(&pair.miner, "miner_setGasPrice", json!([price])).await?, json!(true));

    // Both from the peer: the cheap one first, then one at the price that shows gossip works.
    let peer_late = send(&pair.peer, &transfer(3, 2 * GWEI)).await?;
    let peer_paying = send(&pair.peer, &transfer(2, 6 * GWEI)).await?;
    poll_until("the peer's paying transaction at the miner", || async {
        Ok(pair.miner.inner.pool.contains(&peer_paying).then_some(()))
    })
    .await?;
    assert!(!pair.miner.inner.pool.contains(&peer_late));
    let local_cheap = send(&pair.miner, &transfer(0, 2 * GWEI)).await?;

    let (_, work) = pair.work_when(|t| t.body().transactions.len() >= 2).await?;
    let (nonce, mix) = solve(work, 0).await?;
    assert!(submit(&pair.miner, work, nonce, mix).await?);
    let mined = hashes(&block(&pair.miner, 1).await?, "transactions")?;
    // Local transactions go first, whatever they pay.
    assert_eq!(mined, vec![local_cheap, peer_paying]);
    Ok(())
}

/// Blocks mined faster than one a second run ahead of the clock, each dated its parent's plus
/// one: the node keeps its own block past the allowed drift, as the reference client does.
#[tokio::test(flavor = "multi_thread")]
async fn a_block_mined_past_the_clock_drift_becomes_the_head() -> eyre::Result<()> {
    use alloy_eips::merge::ALLOWED_FUTURE_BLOCK_TIME_SECONDS;
    use std::time::{SystemTime, UNIX_EPOCH};
    reth_tracing::init_test_tracing();
    let dagdir = NamedTempFile::new()?;
    let (miner, _) = launch_miner(&dagdir.path().join("dags")).await?;
    let _teardown = Teardown::of([&miner]);
    for number in 1..=200 {
        let work = work_for(&miner, number).await?;
        let (nonce, mix) = solve(work, 0).await?;
        ensure!(submit(&miner, work, nonce, mix).await?, "block {number} refused");
        let mined = block(&miner, number).await?;
        let timestamp: U64 = serde_json::from_value(mined["timestamp"].clone())?;
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        if timestamp.to::<u64>() > now + ALLOWED_FUTURE_BLOCK_TIME_SECONDS {
            return Ok(());
        }
    }
    Err(eyre!("no block got past the clock drift"))
}
