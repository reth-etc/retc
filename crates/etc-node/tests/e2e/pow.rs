//! Two `retc` nodes on a private proof-of-work chain: catch-up through the staged pipeline over a
//! chunk handed over in memory, tip following over `NewBlock` announcements, a heaviest-chain
//! reorg and a reorg into the persisted chain from an announced tip whose ancestors the driver
//! fetches, all with zero safe and finalized hashes.
//!
//! The nodes skip seal verification, so the test builds blocks without mining them: an empty block
//! on the parent's state, executed with the node's own EVM configuration so the state root carries
//! the ECIP-1017 reward, with the difficulty the ETC formula requires.

use crate::teardown::Teardown;
use alloy_chains::Chain;
use alloy_consensus::{
    Header, SignableTransaction, TxEip1559, TxEip2930, TxLegacy, EMPTY_OMMER_ROOT_HASH,
    EMPTY_ROOT_HASH,
};
use alloy_eips::{eip2718::Encodable2718, BlockNumberOrTag};
use alloy_genesis::Genesis;
use alloy_network::TxSignerSync;
use alloy_primitives::{address, Address, Bytes, TxKind, B256, B512 as PeerId, U128, U256};
use alloy_provider::Provider;
use etc_chainspec::{EtcChainSpec, EtcForkBlocks, EtcHardforks, EtcParams};
use etc_consensus::{
    difficulty::{calculate_difficulty, DifficultyParams, DEFAULT_MINIMUM_DIFFICULTY},
    EtcConsensus, RequiredBlocks, SealCheckPolicy,
};
use etc_engine::{
    engine_tree_config, td::TdStore, BACKFILL_THRESHOLD, MEMORY_BLOCK_BUFFER_TARGET,
    PERSISTENCE_BATCH,
};
use etc_network::{EtcBlockAnnouncement, PowNetworks};
use etc_node::{compose, create_tables, import_checked, EtcArgs, EtcNode, Wiring};
use etc_sync::{
    backfill::{BackfillProbe, ForkHold, BACKFILL_STALL},
    driver::{forkchoice_state, DriverConfig},
    fork_mark,
    link::{LinkRegistry, Verdict, VerdictKind},
};
use eyre::{ensure, eyre};
use reth_chainspec::EthChainSpec;
use reth_cli_commands::import_core::{ImportConfig, ImportResult};
use reth_db::{mdbx::DatabaseArguments, open_db, DatabaseEnv};
use reth_e2e_test_utils::{
    transaction::TransactionTestContext, wait::poll_until, wallet::test_signer,
    E2ETestSetupBuilder, NodeHelperType,
};
use reth_ethereum_primitives::{Block, BlockBody};
use reth_evm::{database::StateProviderDatabase, execute::Executor, ConfigureEvm};
use reth_network::{
    types::{NewBlock, PeerKind},
    NetworkSyncUpdater, Peers, PeersInfo, SyncState,
};
use reth_node_api::NodeTypesWithDBAdapter;
use reth_node_core::{
    args::{PruningArgs, RpcServerArgs},
    dirs::{ChainPath, DataDirPath},
};
use reth_primitives_traits::{RecoveredBlock, SealedBlock, SealedHeader};
use reth_provider::{
    providers::{ProviderFactoryBuilder, ReadOnlyConfig, RocksDBProvider, StaticFileProvider},
    test_utils::create_test_provider_factory_with_node_types,
    BlockIdReader, BlockNumReader, BlockReaderIdExt, DBProvider, DatabaseProviderFactory,
    EvmStateProviderAdapter, HeaderProvider, MetadataProvider, MetadataWriter, ProviderFactory,
    StageCheckpointReader, StateProvider, StateProviderFactory, StaticFileProviderFactory,
    StaticFileSegment, StorageSettingsCache,
};
use reth_stages_types::StageId;
use reth_transaction_pool::TransactionPool;
use reth_trie::verify::Output as TrieOutput;
use reth_trie_db::DatabaseVerifier;
use std::{
    collections::HashMap,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, LazyLock, Mutex},
    time::Duration,
};

/// The network handles of every node of the tests, which share one process: the node's network
/// component leaves them here and the driver reads them, keyed by the node's data directory.
static NETWORKS: LazyLock<PowNetworks> = LazyLock::new(PowNetworks::default);

/// A peer a node relaunched on its data directory dials as it starts, and the head it waits for
/// before Reth's harness restates its forkchoice, which a backfill run would answer SYNCING.
struct Resume {
    peer: PeerId,
    addr: SocketAddr,
    head: B256,
}

/// The [`Resume`] of the next launch on a data directory, keyed by it.
static RESUMES: LazyLock<Mutex<HashMap<PathBuf, Resume>>> = LazyLock::new(Default::default);

/// A launched test node.
type Node = NodeHelperType<EtcNode>;

/// The miner of every test block, and of the prefix of the fork scenario.
const MINER: Address = address!("0x00000000000000000000000000000000000000c0");

/// The miners of the two sides of the fork scenario.
const MINER_A: Address = address!("0x00000000000000000000000000000000000000a0");
const MINER_B: Address = address!("0x00000000000000000000000000000000000000b0");

/// Blocks the source node builds before the follower connects: more than the engine's backfill
/// run threshold (which Retc sets to [`BACKFILL_THRESHOLD`]) above the follower's tip, so the
/// follower syncs them through the backfill, which persists them.
const BACKFILL_BLOCKS: u64 = BACKFILL_THRESHOLD + 12;

/// How far below its head the engine has persisted a chain it executes live: the in-memory window
/// and up to one batch. Persisting A's blocks (it forks at 100, so this is past the fork point)
/// is what makes the reorgs below unwind the database.
const PERSISTED_BEHIND: u64 = MEMORY_BLOCK_BUFFER_TARGET + PERSISTENCE_BATCH;

/// Headers the follower's backfill writes and runs through the pipeline at a time: the sync of
/// [`BACKFILL_BLOCKS`] blocks takes three chunks, with real execution in each.
const BACKFILL_CHUNK: u64 = 400;

/// How far below the backfilled head the deep side chain forks: inside the persisted blocks, so
/// that the reorg makes Reth unwind its database.
const DEEP_FORK_DEPTH: u64 = 8;

/// A private chain with every ETC fork active at genesis and the minimum difficulty.
fn chain_spec() -> Arc<EtcChainSpec> {
    chain_spec_with(EtcForkBlocks {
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
        wasp: None,
    })
}

/// [`chain_spec`] with the fork schedule `blocks`.
fn chain_spec_with(blocks: EtcForkBlocks) -> Arc<EtcChainSpec> {
    let chain_id = 61_000;
    let mut genesis = Genesis::default()
        .with_difficulty(U256::from(DEFAULT_MINIMUM_DIFFICULTY))
        .with_gas_limit(8_000_000)
        .with_timestamp(1_700_000_000);
    genesis.config.chain_id = chain_id;
    let params = EtcParams {
        network_id: chain_id + 1,
        ecip1017_era_rounds: 5_000_000,
        ..Default::default()
    };
    Arc::new(EtcChainSpec::new(Chain::from_id(chain_id), genesis, blocks, params))
}

/// [`build_block_for`] with the miner [`MINER`].
fn build_block(
    node: &Node,
    parent: &SealedHeader,
    timestamp: u64,
    extra_data: &'static [u8],
) -> eyre::Result<SealedBlock<Block>> {
    build_block_for(node, parent, timestamp, extra_data, MINER)
}

/// Builds the empty block after `parent` at `timestamp` on `node`'s state of `parent`, with
/// `extra_data` telling competing blocks of the same parent and timestamp apart and
/// `beneficiary` the one that gets the reward.
fn build_block_for(
    node: &Node,
    parent: &SealedHeader,
    timestamp: u64,
    extra_data: &'static [u8],
    beneficiary: Address,
) -> eyre::Result<SealedBlock<Block>> {
    let spec = &node.inner.config.chain;
    let header = Header {
        parent_hash: parent.hash(),
        ommers_hash: EMPTY_OMMER_ROOT_HASH,
        beneficiary,
        transactions_root: EMPTY_ROOT_HASH,
        receipts_root: EMPTY_ROOT_HASH,
        difficulty: calculate_difficulty(
            &DifficultyParams::from_chain_spec(&**spec),
            parent,
            timestamp,
        ),
        number: parent.number + 1,
        gas_limit: parent.gas_limit,
        timestamp,
        extra_data: Bytes::from_static(extra_data),
        ..Default::default()
    };
    let block = RecoveredBlock::new_unhashed(Block { header, body: BlockBody::default() }, vec![]);
    let state = EvmStateProviderAdapter(node.inner.provider.state_by_block_hash(parent.hash())?);
    let output =
        node.inner.evm_config.executor(StateProviderDatabase::new(&state)).execute(&block)?;
    ensure!(output.result.receipts.is_empty(), "an empty block has no receipts");
    let state_root = state.state_root(state.hashed_post_state(&output.state)?)?;
    let mut block = block.into_block();
    block.header.state_root = state_root;
    Ok(SealedBlock::seal_slow(block))
}

fn build_block_with_ommers(
    node: &Node,
    parent: &SealedHeader,
    timestamp: u64,
    extra_data: &'static [u8],
    ommers: Vec<Header>,
) -> eyre::Result<SealedBlock<Block>> {
    let spec = &node.inner.config.chain;
    let header = Header {
        parent_hash: parent.hash(),
        ommers_hash: alloy_consensus::proofs::calculate_ommers_root(&ommers),
        beneficiary: MINER,
        transactions_root: EMPTY_ROOT_HASH,
        receipts_root: EMPTY_ROOT_HASH,
        difficulty: calculate_difficulty(
            &DifficultyParams::from_chain_spec(&**spec),
            parent,
            timestamp,
        ),
        number: parent.number + 1,
        gas_limit: parent.gas_limit,
        timestamp,
        extra_data: Bytes::from_static(extra_data),
        ..Default::default()
    };
    let body = BlockBody { ommers, ..Default::default() };
    let block = RecoveredBlock::new_unhashed(Block { header, body }, vec![]);
    let state = EvmStateProviderAdapter(node.inner.provider.state_by_block_hash(parent.hash())?);
    let output =
        node.inner.evm_config.executor(StateProviderDatabase::new(&state)).execute(&block)?;
    ensure!(output.result.receipts.is_empty(), "an empty block has no receipts");
    let state_root = state.state_root(state.hashed_post_state(&output.state)?)?;
    let mut block = block.into_block();
    block.header.state_root = state_root;
    Ok(SealedBlock::seal_slow(block))
}

/// Inserts `block` into `node`'s engine and makes it the head, as the driver does: zero safe and
/// finalized hashes.
async fn import(node: &Node, block: &SealedBlock<Block>) -> eyre::Result<()> {
    let status = node.engine.new_payload_from_block(block.clone(), None).await?;
    ensure!(status.is_valid(), "block {} was not accepted: {status:?}", block.number);
    let updated = node.engine.forkchoice_updated(forkchoice_state(block.hash())).await?;
    ensure!(updated.is_valid(), "block {} did not become the head: {updated:?}", block.number);
    Ok(())
}

/// Waits until `node` has stored the total difficulty of `hash`, so the driver's fork choice sees
/// the real value. The `Status` does not show the head yet: the indexer stores the total
/// difficulty first and updates the `Status` afterwards (see [`wait_for_advertised_head`]).
async fn wait_for_total_difficulty(node: &Node, hash: B256) -> eyre::Result<U256> {
    let td = TdStore::new(node.inner.provider.clone());
    poll_until(format!("total difficulty of {hash}"), || async {
        Ok::<_, eyre::Report>(td.header_td(hash)?)
    })
    .await
}

/// Waits until `node`'s network advertises `hash` as its head: the `Status` a peer that connects
/// now receives. A stored total difficulty does not mean the head is advertised yet (the indexer
/// stores it first); conversely `EtcNetwork` forwards no head whose total difficulty is unknown,
/// so the comparison is on the hash alone.
async fn wait_for_advertised_head(node: &Node, hash: B256) -> eyre::Result<()> {
    use reth_network::NetworkInfo;
    poll_until(format!("the network to advertise the head {hash}"), || async {
        let status = node.inner.network.network_status().await?;
        Ok::<_, eyre::Report>((status.eth_protocol_info.head == hash).then_some(()))
    })
    .await
}

/// Asserts that `node`'s safe and finalized blocks are still the genesis block, in the provider
/// and over RPC. The harness makes genesis safe and finalized at launch and Reth keeps a
/// finalized block until an update names a later one; the driver's zero hashes never do, so
/// finality must not move for a backfill, a new head or a reorg.
async fn assert_finality_stays_at_genesis(node: &Node, genesis: &SealedHeader) -> eyre::Result<()> {
    let provider = &node.inner.provider;
    assert_eq!(provider.finalized_block_number()?, Some(genesis.number));
    assert_eq!(provider.safe_block_number()?, Some(genesis.number));
    for tag in [BlockNumberOrTag::Finalized, BlockNumberOrTag::Safe] {
        let header = provider
            .sealed_header_by_number_or_tag(tag)?
            .ok_or_else(|| eyre!("{tag}: no header"))?;
        assert_eq!(header.hash(), genesis.hash(), "{tag}");
        let block = node
            .rpc_provider()
            .get_block_by_number(tag)
            .await?
            .ok_or_else(|| eyre!("{tag}: no block"))?;
        assert_eq!(block.header.hash, genesis.hash(), "{tag}");
    }
    Ok(())
}

/// Two connected-later nodes, `retc`'s way: the driver and the backfill of each find each other
/// through the registry, the backfill writes chunks of `BACKFILL_CHUNK` headers, and the engine's
/// backfill run threshold is the one `retc`'s main sets.
async fn launch_pair(probe: &BackfillProbe, links: &LinkRegistry) -> eyre::Result<(Node, Node)> {
    launch_pair_with(probe, links, DriverConfig::default()).await
}

/// Like [`launch_pair`], with the drivers configured by `config` (the chunk a far sync moves at
/// a time).
async fn launch_pair_with(
    probe: &BackfillProbe,
    links: &LinkRegistry,
    config: DriverConfig,
) -> eyre::Result<(Node, Node)> {
    launch_nodes(probe, Arc::new(Mutex::new(links.clone())), config, BACKFILL_CHUNK, false).await
}

/// The registry a launch uses, behind a lock so that a test that restarts a node can give the
/// next launch a registry of its own: one that outlived the node would hand the new process the
/// old link, which holds the old database open.
type Registry = Arc<Mutex<LinkRegistry>>;

/// [`launch_pair_with`] over a [`Registry`], with backfills that write `sub_chunk` headers at a
/// time, optionally with nodes that can be stopped and launched again on their data directories.
async fn launch_nodes(
    probe: &BackfillProbe,
    registry: Registry,
    config: DriverConfig,
    sub_chunk: u64,
    restartable: bool,
) -> eyre::Result<(Node, Node)> {
    launch_nodes_holding(probe, registry, config, sub_chunk, restartable, ForkHold::default()).await
}

/// [`launch_nodes`] whose backfills pass `hold`, which a test arms to stop a fork run before its
/// fork mark. A node launched again on its data directory gets the same, disarmed, hold.
async fn launch_nodes_holding(
    probe: &BackfillProbe,
    registry: Registry,
    config: DriverConfig,
    sub_chunk: u64,
    restartable: bool,
    hold: ForkHold,
) -> eyre::Result<(Node, Node)> {
    let chain = chain_spec();
    launch_nodes_on(chain, probe, registry, config, sub_chunk, restartable, hold).await
}

/// [`launch_nodes_holding`] on the chain `chain`.
async fn launch_nodes_on(
    chain: Arc<EtcChainSpec>,
    probe: &BackfillProbe,
    registry: Registry,
    config: DriverConfig,
    sub_chunk: u64,
    restartable: bool,
    hold: ForkHold,
) -> eyre::Result<(Node, Node)> {
    let stall = BACKFILL_STALL;
    launch_nodes_stalling(chain, probe, registry, config, sub_chunk, restartable, hold, stall).await
}

/// [`launch_nodes_on`] with backfills that give a pipeline run up after `stall` without any stage
/// checkpoint moving (`EtcBackfill::with_stall`).
#[expect(clippy::too_many_arguments)]
async fn launch_nodes_stalling(
    chain: Arc<EtcChainSpec>,
    probe: &BackfillProbe,
    registry: Registry,
    config: DriverConfig,
    sub_chunk: u64,
    restartable: bool,
    hold: ForkHold,
    stall: Duration,
) -> eyre::Result<(Node, Node)> {
    let mut nodes =
        launch_many(2, chain, probe, registry, config, sub_chunk, restartable, hold, stall).await?;
    let follower = nodes.pop().unwrap();
    let source = nodes.pop().unwrap();
    Ok((source, follower))
}

/// [`launch_nodes_stalling`] for `count` nodes, in launch order, each with its own identity.
#[expect(clippy::too_many_arguments)]
async fn launch_many(
    count: usize,
    chain: Arc<EtcChainSpec>,
    probe: &BackfillProbe,
    registry: Registry,
    config: DriverConfig,
    sub_chunk: u64,
    restartable: bool,
    hold: ForkHold,
    stall: Duration,
) -> eyre::Result<Vec<Node>> {
    let (lax, chunk, tail) = (&[], sub_chunk, None);
    launch_lax(count, lax, chain, probe, registry, config, chunk, restartable, hold, stall, tail)
        .await
}

/// [`launch_many`] where the nodes at the indices `lax` skip the rules of a block's own content
/// (`EtcNode::without_content_rules`): they hold and serve blocks the others refuse. The backfills
/// run a chunk's last `tail` blocks and a fork's window one block at a time (none for `None`: on
/// a debug build each such block costs about a quarter of a second).
#[expect(clippy::too_many_arguments)]
async fn launch_lax(
    count: usize,
    lax: &[usize],
    chain: Arc<EtcChainSpec>,
    probe: &BackfillProbe,
    registry: Registry,
    config: DriverConfig,
    sub_chunk: u64,
    restartable: bool,
    hold: ForkHold,
    stall: Duration,
    tail: Option<u64>,
) -> eyre::Result<Vec<Node>> {
    let pruning = PruningArgs::default();
    launch_pruned(
        count,
        lax,
        chain,
        probe,
        registry,
        config,
        sub_chunk,
        restartable,
        hold,
        stall,
        tail,
        pruning,
    )
    .await
}

/// [`launch_lax`] with the pruning flags `pruning` (`--full`, `--minimal`, ...).
#[expect(clippy::too_many_arguments)]
async fn launch_pruned(
    count: usize,
    lax: &[usize],
    chain: Arc<EtcChainSpec>,
    probe: &BackfillProbe,
    registry: Registry,
    config: DriverConfig,
    sub_chunk: u64,
    restartable: bool,
    hold: ForkHold,
    stall: Duration,
    tail: Option<u64>,
    pruning: PruningArgs,
) -> eyre::Result<Vec<Node>> {
    let lax = lax.to_vec();
    let args = EtcArgs {
        seal_check_interval: u64::MAX,
        seal_check_full_from: Some(u64::MAX),
        ..Default::default()
    };
    args.validate()?;
    let mining = args.mining_config(None, reth_chainspec::EthChainSpec::chain_id(&*chain))?;
    // Each closure below takes its part of `etc_node::compose`'s result, as the CLI does; only
    // the wiring differs (the link by data directory, the network slot shared by the process).
    let parts = move |config: &DriverConfig| {
        compose(
            args.clone(),
            mining.clone(),
            RequiredBlocks::none(),
            Wiring::Shared {
                links: registry.lock().expect("the registry lock").clone(),
                networks: NETWORKS.clone(),
                driver: config.clone(),
            },
        )
    };
    let (node_parts, backfill_parts, driver_parts) = (parts.clone(), parts.clone(), parts);
    let backfill_probe = probe.clone();
    let mut setup = E2ETestSetupBuilder::<EtcNode>::new(count, chain)
        .with_node(move |index| {
            let node = node_parts(&DriverConfig::default()).node;
            if lax.contains(&index) {
                node.without_content_rules()
            } else {
                node
            }
        })
        .with_backfill(move |node_config| {
            let etl_dir = node_config.datadir().data_dir().join("etl-tmp");
            backfill_parts(&DriverConfig::default())
                .backfill
                .build(etl_dir)
                .with_chunk_size(sub_chunk)
                .with_verified_tail(tail)
                .with_stall(stall)
                .with_probe(backfill_probe.clone())
                .with_fork_hold(hold.clone())
        })
        .with_tree_config_modifier(engine_tree_config)
        // As `retc node` does by default: Retc has no consensus layer, so no auth server runs.
        .with_rpc_modifier(|rpc| RpcServerArgs { disable_auth_server: true, ..rpc })
        .with_node_config_modifier(move |config| config.with_pruning(pruning.clone()))
        // No invalid-block witness hook: the tests send invalid blocks on purpose, and the hook
        // fails with an ERROR on one whose parent is a side block (it reads canonical state only).
        .with_node_config_modifier(|mut config| {
            config.debug.invalid_block_hook = None;
            config
        })
        .with_node_builder_modifier(move |builder| {
            // The harness opened the database itself, so the tables are created through a clone
            // of its environment; `create_and_track_tables_for` tracks the handles in the clone
            // only, so the node's transactions open the tables by name (the fallback of
            // `Tx::get_table_dbi`).
            create_tables(&mut builder.adapter.database.db().clone())
                .expect("the ETC tables are created");
            let driver = driver_parts(&config).driver.hook();
            builder.on_node_started(move |node| {
                let mut resumes = RESUMES.lock().expect("the resumes lock");
                let resume = resumes.remove(node.data_dir.data_dir());
                drop(resumes);
                let (network, provider) = (node.network.clone(), node.provider.clone());
                driver(node)?;
                let Some(Resume { peer, addr, head }) = resume else { return Ok(()) };
                network.add_peer(peer, addr);
                tokio::task::block_in_place(|| {
                    let deadline = std::time::Instant::now() + Duration::from_secs(120);
                    loop {
                        let latest = BlockNumberOrTag::Latest;
                        let latest = provider.sealed_header_by_number_or_tag(latest)?;
                        if latest.is_some_and(|header| header.hash() == head) {
                            return Ok(());
                        }
                        let late = std::time::Instant::now() >= deadline;
                        ensure!(!late, "the relaunched node did not reach {head}");
                        std::thread::sleep(Duration::from_millis(50));
                    }
                })
            })
        })
        .with_connect_nodes(false);
    if restartable {
        setup = setup.with_restartable_nodes();
    }
    let (nodes, _wallet) = setup.build().await?;
    Ok(nodes)
}

/// Builds `count` blocks on `source`, from the genesis block, and returns the last header and its
/// total difficulty.
async fn build_chain(source: &Node, count: u64) -> eyre::Result<(SealedHeader, U256)> {
    let mut parent = source.inner.provider.sealed_header(0)?.unwrap();
    let mut total_difficulty = parent.difficulty;
    for _ in 0..count {
        let block = build_block(source, &parent, parent.timestamp + 13, b"retc")?;
        import(source, &block).await?;
        total_difficulty += block.difficulty;
        parent = block.clone_sealed_header();
    }
    Ok((parent, total_difficulty))
}

/// A claim farther than a chunk is synced a chunk at a time, each through a backfill of its own:
/// the driver names the tip of a chunk anchored to the local head, the engine backfills to it,
/// and the same claim is resolved again for the next chunk. With chunks of 1,100 blocks and a
/// chain of 3,400 the tips are 1,100, 2,200 and 3,300 and the last 100 blocks are followed live:
/// three backfills, no more.
#[tokio::test(flavor = "multi_thread")]
async fn a_far_chain_is_synced_one_chunk_per_backfill() -> eyre::Result<()> {
    reth_tracing::init_test_tracing();
    const CHUNK: u64 = 1_100;
    const BLOCKS: u64 = 3_400;
    let probe = BackfillProbe::default();
    let links = LinkRegistry::default();
    let (mut source, mut follower) =
        launch_pair_with(&probe, &links, DriverConfig { chunk: CHUNK, ..Default::default() })
            .await?;
    let _teardown = Teardown::of([&source, &follower]);
    let (head, total_difficulty) = build_chain(&source, BLOCKS).await?;
    assert_eq!(wait_for_total_difficulty(&source, head.hash()).await?, total_difficulty);
    wait_for_advertised_head(&source, head.hash()).await?;

    follower.connect(&mut source).await;
    follower.wait_for_head(head.hash()).await?;
    assert_eq!(wait_for_total_difficulty(&follower, head.hash()).await?, total_difficulty);

    // Three chunks, three backfills, each over a chunk handed over in memory and taken.
    assert_eq!((probe.starts(), probe.finishes()), (3, 3), "{probe:?}");
    let link = links.driver_end(&follower.inner.data_dir.static_files());
    assert!(link.chunk_tip().is_none(), "a chunk was left in the link");
    // The chunk tips are canonical blocks of the follower's chain.
    for tip in [CHUNK, 2 * CHUNK, 3 * CHUNK] {
        assert_eq!(follower.block_hash(tip), source.block_hash(tip));
    }
    Ok(())
}

/// The last blocks of a chunk are run one at a time, so that the state root of each is checked:
/// with sub-chunks of 400 and a tail of 16, the backfill runs a chunk of 1,100 blocks from 1 to
/// 1,084 in three sub-chunks and from 1,085 to 1,100 in sixteen.
#[tokio::test(flavor = "multi_thread")]
async fn the_tail_of_a_chunk_is_run_one_block_at_a_time() -> eyre::Result<()> {
    reth_tracing::init_test_tracing();
    const CHUNK: u64 = 1_100;
    let probe = BackfillProbe::default();
    let registry: Registry = Arc::new(Mutex::new(LinkRegistry::default()));
    let config = DriverConfig { chunk: CHUNK, ..Default::default() };
    let (hold, stall, tail) = (ForkHold::default(), BACKFILL_STALL, Some(16));
    let (chain, links) = (chain_spec(), registry.clone());
    let mut nodes =
        launch_lax(2, &[], chain, &probe, links, config, 400, false, hold, stall, tail).await?;
    let (mut follower, mut source) = (nodes.pop().unwrap(), nodes.pop().unwrap());
    let _teardown = Teardown::of([&source, &follower]);
    let (head, total_difficulty) = build_chain(&source, CHUNK).await?;
    wait_for_advertised_head(&source, head.hash()).await?;
    let links = registry.lock().expect("the registry lock").clone();
    let link = links.driver_end(&follower.inner.data_dir.static_files());
    let (mut verdicts, progress) = (link.subscribe(), link.progress());

    follower.connect(&mut source).await;
    follower.wait_for_head(head.hash()).await?;

    assert_eq!(wait_for_total_difficulty(&follower, head.hash()).await?, total_difficulty);
    assert_eq!((probe.starts(), probe.finishes()), (1, 1), "{probe:?}");
    // A write, a pipeline run and an index for each of the 19 sub-chunks.
    assert_eq!(link.progress() - progress, (3 + 16) * 3, "the chunk took another route");
    assert_reached(&drain_verdicts(&mut verdicts), head.hash());
    Ok(())
}

/// A head reached through a backfill is advertised in the `Status`: the engine announces no head
/// after a run, and the indexer finds the run's total difficulties already stored.
#[tokio::test(flavor = "multi_thread")]
async fn a_head_reached_through_a_backfill_is_advertised() -> eyre::Result<()> {
    reth_tracing::init_test_tracing();
    const CHUNK: u64 = 1_100;
    let probe = BackfillProbe::default();
    let links = LinkRegistry::default();
    let (mut source, mut follower) =
        launch_pair_with(&probe, &links, DriverConfig { chunk: CHUNK, ..Default::default() })
            .await?;
    let _teardown = Teardown::of([&source, &follower]);
    let (head, _) = build_chain(&source, CHUNK).await?;
    wait_for_advertised_head(&source, head.hash()).await?;

    follower.connect(&mut source).await;
    follower.wait_for_head(head.hash()).await?;
    assert_eq!((probe.starts(), probe.finishes()), (1, 1), "{probe:?}");
    wait_for_advertised_head(&follower, head.hash()).await
}

/// A head a node reached through a catch-up is announced by hash to its peers: a third node,
/// connected to the follower alone and a few blocks behind, reaches it with no block mined
/// after the sync. (Far hashes are not fetched, so the lag stays inside the fetch window.)
#[tokio::test(flavor = "multi_thread")]
async fn a_head_reached_through_a_catch_up_is_announced_to_a_lagging_peer() -> eyre::Result<()> {
    reth_tracing::init_test_tracing();
    let probe = BackfillProbe::default();
    let registry: Registry = Arc::new(Mutex::new(LinkRegistry::default()));
    let (chain, hold) = (chain_spec(), ForkHold::default());
    let config = DriverConfig::default();
    let mut nodes = launch_many(
        3,
        chain,
        &probe,
        registry,
        config,
        BACKFILL_CHUNK,
        false,
        hold,
        BACKFILL_STALL,
    )
    .await?;
    let (mut lagging, mut follower, mut source) =
        (nodes.pop().unwrap(), nodes.pop().unwrap(), nodes.pop().unwrap());
    let _teardown = Teardown::of([&lagging, &follower, &source]);
    let (head, _) = build_chain(&source, 10).await?;
    wait_for_advertised_head(&source, head.hash()).await?;

    // The lagging node knows the follower only, while both are still at the genesis block.
    lagging.connect(&mut follower).await;
    follower.connect(&mut source).await;
    follower.wait_for_head(head.hash()).await?;
    lagging.wait_for_head(head.hash()).await
}

/// A peer asks a node for a block of the engine that is not canonical (a lighter sibling, held
/// only by the engine tree) by hash, and gets its header and body, as from the reference client.
#[tokio::test(flavor = "multi_thread")]
async fn a_side_block_the_engine_holds_is_served_to_a_peer_by_hash() -> eyre::Result<()> {
    use reth_network::types::HeadersDirection;
    use reth_network_api::BlockDownloaderProvider;
    use reth_network_p2p::{
        bodies::client::BodiesClient,
        headers::client::{HeadersClient, HeadersRequest},
    };
    reth_tracing::init_test_tracing();
    let links = LinkRegistry::default();
    let (mut source, mut follower) = launch_pair(&BackfillProbe::default(), &links).await?;
    let _teardown = Teardown::of([&source, &follower]);
    let genesis = source.inner.provider.sealed_header(0)?.unwrap();
    let chain = extend(&source, None, &genesis, 3, b"retc", MINER).await?;
    let parent = chain[0].clone_sealed_header();
    let sibling = build_block(&source, &parent, parent.timestamp + 13, b"side")?;
    // The engine takes it and no forkchoice follows: it stays a side block.
    let status = source.engine.new_payload_from_block(sibling.clone(), None).await?;
    ensure!(status.is_valid(), "the sibling was not accepted: {status:?}");
    let stored = source.inner.provider.sealed_header(sibling.number)?.map(|h| h.hash());
    ensure!(stored != Some(sibling.hash()), "the sibling is canonical");
    wait_for_advertised_head(&source, chain[2].hash()).await?;

    follower.connect(&mut source).await;
    let client = follower.inner.network.fetch_client().await?;
    let request = HeadersRequest {
        start: sibling.hash().into(),
        limit: 1,
        direction: HeadersDirection::Rising,
    };
    let headers = client.get_headers(request).await?.into_data();
    assert_eq!(headers.len(), 1, "no header for the side block");
    assert_eq!(headers[0].hash_slow(), sibling.hash());
    let bodies = client.get_block_bodies(vec![sibling.hash()]).await?.into_data();
    assert_eq!(bodies.len(), 1, "no body for the side block");
    Ok(())
}

/// A node that is stopped after its first chunk and started again on the same data directory
/// syncs the rest. Nothing of a far sync but the fork mark is persistent, so the restart loses at
/// most the chunk in flight; resume-first finishes any interrupted sub-chunk and the claim is
/// resolved again from the persisted head. Where the stop falls is up to timing; the outcome is
/// the same.
#[tokio::test(flavor = "multi_thread")]
async fn a_far_chain_survives_a_restart_between_chunks() -> eyre::Result<()> {
    retry_while_restate_is_syncing(far_chain_survives_a_restart_between_chunks_once).await
}

/// Runs `scenario` again while it fails because the engine answered SYNCING to the forkchoice
/// update Reth's e2e harness restates after a restart, each attempt on nodes of its own.
async fn retry_while_restate_is_syncing<F, Fut>(mut scenario: F) -> eyre::Result<()>
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = eyre::Result<()>>,
{
    // UPSTREAM SHIM (docs/UPSTREAM_SHIMS.md, item 9): Reth's e2e harness restates the forkchoice
    // once after a restart and fails if the engine answers SYNCING.
    // Remove when: Reth's e2e harness retries the restated forkchoice update while the engine
    // answers SYNCING. To remove: call the scenario directly.
    const ATTEMPTS: usize = 5;
    for attempt in 1..=ATTEMPTS {
        // Boxed: a scenario's future is too big for the test thread's stack in a debug build.
        match Box::pin(scenario()).await {
            Err(err) => {
                let text = format!("{err:#}");
                if attempt < ATTEMPTS &&
                    text.contains("loaded from disk is not valid") &&
                    text.contains("SYNCING")
                {
                    eprintln!("retry {attempt}/{ATTEMPTS} of the restart scenario: {text}");
                    continue;
                }
                return Err(err);
            }
            Ok(()) => return Ok(()),
        }
    }
    unreachable!("the last attempt returns")
}

/// One run of the scenario of [`a_far_chain_survives_a_restart_between_chunks`], on nodes, data
/// directories and a link registry of its own.
async fn far_chain_survives_a_restart_between_chunks_once() -> eyre::Result<()> {
    reth_tracing::init_test_tracing();
    const CHUNK: u64 = 1_100;
    const BLOCKS: u64 = 3_400;
    let probe = BackfillProbe::default();
    let registry: Registry = Arc::new(Mutex::new(LinkRegistry::default()));
    let (mut source, follower) = launch_nodes(
        &probe,
        registry.clone(),
        DriverConfig { chunk: CHUNK, ..Default::default() },
        BACKFILL_CHUNK,
        true,
    )
    .await?;
    let mut teardown = Teardown::of([&source, &follower]);
    let (head, total_difficulty) = build_chain(&source, BLOCKS).await?;
    assert_eq!(wait_for_total_difficulty(&source, head.hash()).await?, total_difficulty);
    wait_for_advertised_head(&source, head.hash()).await?;

    let mut follower = follower;
    follower.connect(&mut source).await;
    // The first chunk is through: its backfill finished.
    poll_until("the first chunk's backfill", || async {
        Ok::<_, eyre::Report>((probe.finishes() >= 1).then_some(()))
    })
    .await?;
    let before = probe.finishes();

    // The process ends and a new one starts: a registry of its own, so a link of its own.
    *registry.lock().expect("the registry lock") = LinkRegistry::default();
    let mut follower = follower.restart().await?;
    teardown.add(&follower);
    let persisted = follower.inner.provider.best_block_number()?;
    assert!(persisted >= CHUNK, "the first chunk was lost by the restart: {persisted}");

    follower.connect(&mut source).await;
    follower.wait_for_head(head.hash()).await?;
    assert_eq!(wait_for_total_difficulty(&follower, head.hash()).await?, total_difficulty);
    for number in [CHUNK, 2 * CHUNK, 3 * CHUNK, BLOCKS] {
        assert_eq!(follower.block_hash(number), source.block_hash(number), "block {number}");
    }
    // The chunks after the restart went through the backfill of the new process, each over a
    // chunk handed over in its own link.
    assert!(probe.finishes() > before, "{probe:?}");
    let links = registry.lock().expect("the registry lock").clone();
    let link = links.driver_end(&follower.inner.data_dir.static_files());
    assert!(link.chunk_tip().is_none(), "a chunk was left in the link");
    assert!(!link.is_active(), "a backfill is still running");
    Ok(())
}

/// A head far inside the engine's live-sync threshold is followed live, not through the
/// backfill: the driver connects the blocks itself (and weighs them), and the backfill, which
/// Retc's threshold keeps for what is beyond 1,024 blocks, never starts.
#[tokio::test(flavor = "multi_thread")]
async fn a_head_within_the_backfill_threshold_is_followed_live_without_a_backfill(
) -> eyre::Result<()> {
    reth_tracing::init_test_tracing();
    let probe = BackfillProbe::default();
    let links = LinkRegistry::default();
    let (mut source, mut follower) = launch_pair(&probe, &links).await?;
    let _teardown = Teardown::of([&source, &follower]);
    // More than Reth's default threshold of 32, far less than Retc's.
    let (head, total_difficulty) = build_chain(&source, 100).await?;
    assert_eq!(wait_for_total_difficulty(&source, head.hash()).await?, total_difficulty);
    wait_for_advertised_head(&source, head.hash()).await?;

    follower.connect(&mut source).await;
    follower.wait_for_head(head.hash()).await?;
    assert_eq!(wait_for_total_difficulty(&follower, head.hash()).await?, total_difficulty);
    assert_eq!(probe.starts(), 0, "a backfill started for a head inside the threshold");
    Ok(())
}

/// `net_version` answers the network id, where Reth answers the chain id; `eth_chainId` and
/// the other `net` methods are Reth's. The nodes run without an auth server, as `retc node`
/// does by default.
#[tokio::test(flavor = "multi_thread")]
async fn net_version_answers_the_network_id_and_the_node_runs_without_an_auth_server(
) -> eyre::Result<()> {
    reth_tracing::init_test_tracing();
    let (source, follower) =
        launch_pair(&BackfillProbe::default(), &LinkRegistry::default()).await?;
    let _teardown = Teardown::of([&source, &follower]);
    let chain = chain_spec();
    let rpc = source.rpc_provider();
    let version: String = rpc.raw_request("net_version".into(), ()).await?;
    assert_eq!(version, (chain.chain().id() + 1).to_string());
    assert_eq!(version, chain.network_id().to_string());
    assert_eq!(rpc.get_chain_id().await?, chain.chain().id());
    let listening: bool = rpc.raw_request("net_listening".into(), ()).await?;
    assert!(listening);
    let peers: U128 = rpc.raw_request("net_peerCount".into(), ()).await?;
    assert_eq!(peers, U128::ZERO);
    assert!(source.inner.config.rpc.disable_auth_server);
    Ok(())
}

/// Over empty blocks the oracle keeps answering its first suggestion, 1 gwei, where Reth's own
/// oracle would answer 0: at genesis both agree, so the head must be past it.
#[tokio::test(flavor = "multi_thread")]
async fn eth_gas_price_stays_at_the_default_over_empty_blocks() -> eyre::Result<()> {
    reth_tracing::init_test_tracing();
    let (source, follower) =
        launch_pair(&BackfillProbe::default(), &LinkRegistry::default()).await?;
    let _teardown = Teardown::of([&source, &follower]);
    let (head, _) = build_chain(&source, 3).await?;
    assert_eq!(head.number, 3);
    let rpc = source.rpc_provider();
    assert_eq!(rpc.get_block_number().await?, 3);
    for method in ["eth_gasPrice", "eth_maxPriorityFeePerGas"] {
        let price: U256 = rpc.raw_request(method.into(), ()).await?;
        assert_eq!(price, U256::from(1_000_000_000u64), "{method}");
    }
    Ok(())
}

/// `debug_chainConfig` and `admin_nodeInfo` report `eip155Block` at Die Hard and `eip158Block` at
/// Atlantis: Reth reports both from the one fork Retc registers at Die Hard. The schedule is
/// classic's (3,000,000 and 8,772,000) on a private chain.
#[tokio::test(flavor = "multi_thread")]
async fn the_rpc_chain_config_reports_eip158_at_atlantis_and_eip155_at_die_hard() -> eyre::Result<()>
{
    reth_tracing::init_test_tracing();
    let blocks = EtcForkBlocks::classic();
    let (die_hard, atlantis) = (blocks.die_hard.unwrap(), blocks.atlantis.unwrap());
    assert_eq!((die_hard, atlantis), (3_000_000, 8_772_000));
    let (source, follower) = launch_nodes_on(
        chain_spec_with(blocks),
        &BackfillProbe::default(),
        Arc::new(Mutex::new(LinkRegistry::default())),
        DriverConfig::default(),
        BACKFILL_CHUNK,
        false,
        ForkHold::default(),
    )
    .await?;
    let _teardown = Teardown::of([&source, &follower]);
    let rpc = source.rpc_provider();
    let config: serde_json::Value = rpc.raw_request("debug_chainConfig".into(), ()).await?;
    let info: serde_json::Value = rpc.raw_request("admin_nodeInfo".into(), ()).await?;
    for config in [&config, &info["protocols"]["eth"]["config"]] {
        assert_eq!(config["chainId"], 61_000, "{config}");
        assert_eq!(config["eip155Block"], die_hard, "{config}");
        assert_eq!(config["eip158Block"], atlantis, "{config}");
        assert_eq!(config["byzantiumBlock"], atlantis, "{config}");
    }
    Ok(())
}

/// The pool takes the transaction types an ETC block can include and no others: types 2, 3 and 4
/// are refused at `eth_sendRawTransaction`, and types 0 and 1 (Magneto is active at genesis)
/// pass the type check and stop at the balance check. Nothing enters the pool.
#[tokio::test(flavor = "multi_thread")]
async fn the_pool_refuses_the_transaction_types_etc_never_includes() -> eyre::Result<()> {
    reth_tracing::init_test_tracing();
    let (source, follower) =
        launch_pair(&BackfillProbe::default(), &LinkRegistry::default()).await?;
    let _teardown = Teardown::of([&source, &follower]);
    let signer = test_signer(0);
    let chain_id = 61_000;
    let to = TxKind::Call(MINER);
    let gas_price = 20_000_000_000;

    let mut legacy = TxLegacy {
        chain_id: Some(chain_id),
        gas_limit: 21_000,
        gas_price,
        to,
        ..Default::default()
    };
    let signature = signer.sign_transaction_sync(&mut legacy)?;
    let legacy = legacy.into_signed(signature).encoded_2718();
    let mut access_list =
        TxEip2930 { chain_id, gas_limit: 21_000, gas_price, to, ..Default::default() };
    let signature = signer.sign_transaction_sync(&mut access_list)?;
    let access_list = access_list.into_signed(signature).encoded_2718();
    let mut dynamic_fee = TxEip1559 {
        chain_id,
        gas_limit: 21_000,
        max_fee_per_gas: gas_price,
        max_priority_fee_per_gas: 1_000_000_000,
        to,
        ..Default::default()
    };
    let signature = signer.sign_transaction_sync(&mut dynamic_fee)?;
    let dynamic_fee = dynamic_fee.into_signed(signature).encoded_2718();
    let blob = TransactionTestContext::tx_with_blobs_bytes(chain_id, signer.clone()).await?;
    let set_code = TransactionTestContext::set_code_tx_bytes(chain_id, MINER, signer).await;

    let rpc = source.rpc_provider();
    let refused = "transaction type not supported";
    let unfunded = "insufficient funds";
    for (name, raw, expected) in [
        ("type 2", dynamic_fee.as_slice(), refused),
        ("type 3", &blob, refused),
        ("type 4", &set_code, refused),
        ("type 0", legacy.as_slice(), unfunded),
        ("type 1", access_list.as_slice(), unfunded),
    ] {
        let error = rpc.send_raw_transaction(raw).await.expect_err(name).to_string();
        assert!(error.contains(expected), "{name}: {error}");
    }
    assert_eq!(source.inner.pool.pool_size().total, 0);
    Ok(())
}

/// A block dated 20 seconds ahead is held by the follower and imported on a tick once its time is
/// within 15 seconds, announced once, without a penalty.
#[tokio::test(flavor = "multi_thread")]
async fn a_block_dated_twenty_seconds_ahead_is_imported_once_valid() -> eyre::Result<()> {
    reth_tracing::init_test_tracing();
    let probe = BackfillProbe::default();
    let links = LinkRegistry::default();
    let (mut source, mut follower) = launch_pair(&probe, &links).await?;
    let _teardown = Teardown::of([&source, &follower]);
    let genesis = source.inner.provider.sealed_header(0)?.unwrap();
    follower.connect(&mut source).await;

    let now = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH)?.as_secs();
    // Not imported on the source: its engine would refuse it for its clock.
    let next = build_block(&source, &genesis, now + 20, b"future")?;
    let genesis_td = wait_for_total_difficulty(&source, genesis.hash()).await?;
    source.inner.network.handle().announce_block(
        NewBlock {
            block: next.clone().into_block(),
            td: (genesis_td + next.difficulty).to::<U128>(),
        },
        next.hash(),
    );

    // Held while it is more than 15 seconds ahead.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(follower.inner.provider.best_block_number()?, 0, "the block was imported early");
    tokio::time::timeout(Duration::from_secs(20), follower.wait_for_head(next.hash()))
        .await
        .map_err(|_| eyre!("the follower never imported the held block"))??;
    assert_eq!(follower.inner.network.num_connected_peers(), 1, "the follower dropped the source");
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn two_nodes_sync_and_follow_the_pow_head() -> eyre::Result<()> {
    reth_tracing::init_test_tracing();
    let probe = BackfillProbe::default();
    let links = LinkRegistry::default();
    let (mut source, mut follower) = launch_pair(&probe, &links).await?;
    let _teardown = Teardown::of([&source, &follower]);
    let genesis = source.inner.provider.sealed_header(0)?.unwrap();

    // The source builds a chain the follower does not know yet.
    let (parent, total_difficulty) = build_chain(&source, BACKFILL_BLOCKS).await?;
    assert_eq!(wait_for_total_difficulty(&source, parent.hash()).await?, total_difficulty);
    wait_for_advertised_head(&source, parent.hash()).await?;
    assert_finality_stays_at_genesis(&source, &genesis).await?;

    // Catch-up: the handshake tells the follower's driver that the source has more
    // total difficulty; it forkchoice-updates to the source's head and the engine tree backfills
    // the gap through the staged pipeline, with a zero finalized hash.
    follower.connect(&mut source).await;
    follower.wait_for_head(parent.hash()).await?;
    assert_eq!(wait_for_total_difficulty(&follower, parent.hash()).await?, total_difficulty);
    assert_finality_stays_at_genesis(&follower, &genesis).await?;
    // The catch-up went through the backfill, not around it: it ran, in chunks (the counter
    // counts a write, a pipeline run and an index of total difficulties for each of the three),
    // and took the chunk the driver had walked, sealed and handed over in memory.
    assert!(probe.starts() >= 1 && probe.finishes() >= 1, "{probe:?}");
    let link = links.driver_end(&follower.inner.data_dir.static_files());
    assert!(
        link.progress() >= 3 * 3,
        "the backfill ran fewer than three chunks: {}",
        link.progress()
    );
    assert!(link.chunk_tip().is_none(), "the chunk was not taken");
    let rpc = follower.rpc_provider();

    // Tip following: the source announces a new block like a miner would; the
    // follower's block import validates it, the driver inserts it and makes it the head.
    let announce = |node: &Node, block: &SealedBlock<Block>, td: U256| {
        node.inner.network.handle().announce_block(
            NewBlock { block: block.clone().into_block(), td: td.to::<U128>() },
            block.hash(),
        );
    };
    let next = build_block(&source, &parent, parent.timestamp + 13, b"retc")?;
    import(&source, &next).await?;
    let next_td = total_difficulty + next.difficulty;
    announce(&source, &next, next_td);
    follower.wait_for_head(next.hash()).await?;
    assert_eq!(wait_for_total_difficulty(&follower, next.hash()).await?, next_td);
    // A block filter starts after the head: Reth's first poll delivers the head too.
    let blocks_filter: serde_json::Value = rpc.raw_request("eth_newBlockFilter".into(), ()).await?;
    let delivered: Vec<B256> =
        rpc.raw_request("eth_getFilterChanges".into(), [&blocks_filter]).await?;
    assert!(delivered.is_empty(), "{delivered:?}");

    // Reorg: a competing block ties the head (same total difficulty and number, other authors),
    // so a coin picks the head; its child is heavier and the follower reorgs to it.
    let competing = build_block(&source, &parent, parent.timestamp + 13, b"competing")?;
    assert_ne!(competing.hash(), next.hash());
    assert_eq!(competing.difficulty, next.difficulty);
    // The source has the state of a block only once it has imported it.
    import(&source, &competing).await?;
    let heavier = build_block(
        &source,
        &competing.clone_sealed_header(),
        competing.timestamp + 13,
        b"competing",
    )?;
    import(&source, &heavier).await?;
    announce(&source, &competing, next_td);
    assert_eq!(wait_for_total_difficulty(&follower, competing.hash()).await?, next_td);
    let head = follower.inner.provider.sealed_header_by_number_or_tag(BlockNumberOrTag::Latest)?;
    let head = head.map(|h| h.hash());
    ensure!(
        head == Some(next.hash()) || head == Some(competing.hash()),
        "the head is one of the tied blocks: {head:?}"
    );

    // Uncle ancestry on a side parent, checked by both real engines: a valid uncle is accepted
    // and one that breaks the header rules against its parent is rejected.
    let good_uncle_child = build_block_with_ommers(
        &source,
        &competing.clone_sealed_header(),
        competing.timestamp + 13,
        b"good-uncle",
        vec![next.header().clone()],
    )?;
    let good_source = source.engine.new_payload_from_block(good_uncle_child.clone(), None).await?;
    let good_follower = follower.engine.new_payload_from_block(good_uncle_child, None).await?;
    ensure!(
        good_source.is_valid() && good_follower.is_valid(),
        "valid uncle rejected: source={good_source:?}, follower={good_follower:?}"
    );
    let mut invalid_uncle = next.header().clone();
    invalid_uncle.gas_limit *= 2;
    let bad_uncle_child = build_block_with_ommers(
        &source,
        &competing.clone_sealed_header(),
        competing.timestamp + 13,
        b"bad-uncle",
        vec![invalid_uncle],
    )?;
    let bad_source = source.engine.new_payload_from_block(bad_uncle_child.clone(), None).await?;
    let bad_follower = follower.engine.new_payload_from_block(bad_uncle_child, None).await?;
    ensure!(
        !bad_source.is_valid() && !bad_follower.is_valid(),
        "invalid uncle accepted: source={bad_source:?}, follower={bad_follower:?}"
    );

    let heavier_td = next_td + heavier.difficulty;
    announce(&source, &heavier, heavier_td);
    follower.wait_for_head(heavier.hash()).await?;
    assert_eq!(follower.block_hash(competing.number), competing.hash());
    assert_eq!(wait_for_total_difficulty(&follower, heavier.hash()).await?, heavier_td);
    assert_eq!(wait_for_total_difficulty(&follower, competing.hash()).await?, next_td);
    assert_finality_stays_at_genesis(&follower, &genesis).await?;
    // The filter polled on `next` delivers the new chain, `competing` included: Reth's would
    // deliver the blocks above `next` only.
    let delivered: Vec<B256> =
        rpc.raw_request("eth_getFilterChanges".into(), [&blocks_filter]).await?;
    assert_eq!(delivered, [competing.hash(), heavier.hash()]);

    // An adulterated delivery must not poison the hash of a valid block. The follower keeps a side
    // block (the uncle) its canonical provider does not find. The source then announces a block on
    // it under its genuine header with the uncle removed from the body, which no longer matches
    // the header's `ommers_hash`.
    let fork_base = follower.inner.provider.sealed_header(BACKFILL_BLOCKS - 7)?.unwrap();
    let canon_uncle = follower.inner.provider.sealed_header(BACKFILL_BLOCKS - 6)?.unwrap();
    let side_parent = build_block(&source, &fork_base, fork_base.timestamp + 13, b"stripped")?;
    import(&source, &side_parent).await?;
    let parent_td =
        wait_for_total_difficulty(&follower, fork_base.hash()).await? + side_parent.difficulty;
    announce(&source, &side_parent, parent_td);
    assert_eq!(wait_for_total_difficulty(&follower, side_parent.hash()).await?, parent_td);
    ensure!(
        follower.inner.provider.sealed_header_by_hash(side_parent.hash())?.is_none(),
        "precondition: the side parent is visible through the canonical provider"
    );
    // RPC serves it from the blocks the engine executed.
    let served: serde_json::Value =
        rpc.raw_request("eth_getBlockByHash".into(), (side_parent.hash(), false)).await?;
    assert_eq!(served["hash"], serde_json::json!(side_parent.hash()));
    assert_eq!(served["totalDifficulty"], serde_json::json!(parent_td));
    let child = build_block_with_ommers(
        &source,
        &side_parent.clone_sealed_header(),
        side_parent.timestamp + 13,
        b"stripped",
        vec![canon_uncle.unseal()],
    )?;
    let original_status = source.engine.new_payload_from_block(child.clone(), None).await?;
    ensure!(original_status.is_valid(), "the unmodified block must be valid: {original_status:?}");
    let mut malformed = child.clone().into_block();
    malformed.body.ommers.clear();
    let malformed = SealedBlock::seal_slow(malformed);
    assert_eq!(child.hash(), malformed.hash());
    let mut observed = NETWORKS
        .for_node(follower.inner.data_dir.data_dir())
        .expect("the follower's network component registered its handles")
        .subscribe_announcements();
    announce(&source, &malformed, parent_td + child.difficulty);
    // The block import drops the delivery at the network edge: it is never forwarded to the
    // driver (and the source is penalised), so the wait ends by timing out.
    let forwarded = tokio::time::timeout(std::time::Duration::from_secs(1), async {
        loop {
            if let Ok(EtcBlockAnnouncement::Block { hash, .. }) = observed.recv().await &&
                hash == child.hash()
            {
                break;
            }
        }
    })
    .await;
    ensure!(forwarded.is_err(), "a block with a body that does not match was forwarded");
    let retry = follower.engine.new_payload_from_block(child.clone(), None).await?;
    ensure!(
        retry.is_valid(),
        "genuine block poisoned by a message with an altered body: number={}, hash={}, \
         status={retry:?}",
        child.number,
        child.hash()
    );

    // Deep reorg: a side chain forking inside the persisted blocks overtakes the head. Only its tip
    // is announced: the driver fetches the ancestors from the source, inserts them oldest first
    // and, its verified total difficulty being ahead, hands Reth a fork choice that unwinds the
    // persisted chain.
    follower.wait_for_persisted_block(BACKFILL_BLOCKS).await?;
    let mut side_parent =
        follower.inner.provider.sealed_header(BACKFILL_BLOCKS - DEEP_FORK_DEPTH)?.unwrap();
    let mut side_td = wait_for_total_difficulty(&follower, side_parent.hash()).await?;
    let mut side = Vec::new();
    while side_td <= heavier_td {
        let block = build_block(&source, &side_parent, side_parent.timestamp + 13, b"deep")?;
        import(&source, &block).await?;
        side_td += block.difficulty;
        side_parent = block.clone_sealed_header();
        side.push(block);
    }
    let tip = side.last().unwrap();
    assert!(tip.number > heavier.number);
    announce(&source, tip, side_td);
    follower.wait_for_head(tip.hash()).await?;
    for block in &side {
        assert_eq!(follower.block_hash(block.number), block.hash());
    }
    assert_eq!(wait_for_total_difficulty(&follower, tip.hash()).await?, side_td);
    assert_finality_stays_at_genesis(&follower, &genesis).await?;
    Ok(())
}

/// Builds `count` blocks on `builder` after `parent`, each imported into `builder` (the next
/// block's state needs it) and, if given, into `mirror`.
async fn extend(
    builder: &Node,
    mirror: Option<&Node>,
    parent: &SealedHeader,
    count: u64,
    extra_data: &'static [u8],
    beneficiary: Address,
) -> eyre::Result<Vec<SealedBlock<Block>>> {
    let mut parent = parent.clone();
    let mut blocks = Vec::new();
    for _ in 0..count {
        let timestamp = parent.timestamp + 13;
        let block = build_block_for(builder, &parent, timestamp, extra_data, beneficiary)?;
        import(builder, &block).await?;
        if let Some(mirror) = mirror {
            import(mirror, &block).await?;
        }
        parent = block.clone_sealed_header();
        blocks.push(block);
    }
    Ok(blocks)
}

/// The balances of `MINER_A`, `MINER_B` and `MINER` in `state`.
fn miner_balances(state: &dyn StateProvider) -> eyre::Result<[U256; 3]> {
    let balance = |who: Address| -> eyre::Result<U256> {
        Ok(state.account_balance(&who)?.unwrap_or_default())
    };
    Ok([balance(MINER_A)?, balance(MINER_B)?, balance(MINER)?])
}

/// The same balances over RPC, at the latest block.
async fn rpc_miner_balances(node: &Node) -> eyre::Result<[U256; 3]> {
    let rpc = node.rpc_provider();
    Ok([
        rpc.get_balance(MINER_A).await?,
        rpc.get_balance(MINER_B).await?,
        rpc.get_balance(MINER).await?,
    ])
}

/// The fork mark's bytes in `node`'s database, if there is one.
fn fork_mark_bytes(node: &Node) -> eyre::Result<Option<Vec<u8>>> {
    Ok(node.inner.provider.database_provider_ro()?.get_metadata(fork_mark::KEY)?)
}

/// The verdicts a link has published since `verdicts` subscribed.
fn drain_verdicts(verdicts: &mut tokio::sync::broadcast::Receiver<Verdict>) -> Vec<Verdict> {
    std::iter::from_fn(|| verdicts.try_recv().ok()).collect()
}

/// Asserts that `verdicts` hold `Reached` for `tip` and no `Unwound`.
fn assert_reached(verdicts: &[Verdict], tip: B256) {
    let reached = Verdict { target: tip, kind: VerdictKind::Reached };
    assert!(verdicts.contains(&reached), "{verdicts:?}");
    let unwound = |v: &Verdict| matches!(v.kind, VerdictKind::Unwound { .. });
    assert!(!verdicts.iter().any(unwound), "{verdicts:?}");
}

/// What the follower's chain must look like once side B has replaced side A, from the provider,
/// RPC and history: the latest state holds `b_blocks` rewards of `MINER_B` and none of
/// `MINER_A`, no block of A is known, and the canonical chain is B's at `b_samples`.
async fn assert_b_replaced_a(
    node: &Node,
    a_blocks: &[SealedBlock<Block>],
    b_samples: &[(u64, B256)],
    b_blocks: u64,
    reward: U256,
) -> eyre::Result<()> {
    let latest = [U256::ZERO, reward * U256::from(b_blocks), reward * U256::from(100)];
    let at_300 = [U256::ZERO, reward * U256::from(200), reward * U256::from(100)];
    assert_b_replaced_a_with(node, a_blocks, b_samples, latest, at_300).await
}

/// [`assert_b_replaced_a`] for a B whose balances are not plain rewards: the latest state and the
/// state at block 300 are given.
async fn assert_b_replaced_a_with(
    node: &Node,
    a_blocks: &[SealedBlock<Block>],
    b_samples: &[(u64, B256)],
    latest: [U256; 3],
    at_300: [U256; 3],
) -> eyre::Result<()> {
    let provider = &node.inner.provider;
    assert_eq!(miner_balances(&*provider.latest()?)?, latest, "latest state");
    assert_eq!(rpc_miner_balances(node).await?, latest, "latest state over RPC");
    assert_eq!(
        miner_balances(&*provider.history_by_block_number(300)?)?,
        at_300,
        "the state at block 300"
    );
    for block in a_blocks {
        assert_eq!(provider.block_number(block.hash())?, None, "A block {}", block.number);
        let header = provider.sealed_header_by_hash(block.hash())?;
        assert!(header.is_none(), "A block {} is still known", block.number);
    }
    for (number, hash) in b_samples {
        assert_eq!(node.block_hash(*number), *hash, "block {number}");
    }
    Ok(())
}

/// A heavier fork, synced through the backfill, replaces state the node really executed. The
/// follower holds side A (101 to 300) when the source, on side B (101 to 1,400), connects. B ties
/// A at block 300 and is heavier from 301 on, so the backfill takes the fork branch: a real
/// unwind over A, a first sub-chunk stretched to the block that beats A, and no fork mark left.
/// The follower then restarts on B and a far plain extension of B follows.
#[tokio::test(flavor = "multi_thread")]
async fn a_heavier_fork_replaces_executed_state_through_the_backfill_and_is_kept_across_a_restart(
) -> eyre::Result<()> {
    retry_while_restate_is_syncing(heavier_fork_scenario_once).await
}

/// One run of the scenario of
/// [`a_heavier_fork_replaces_executed_state_through_the_backfill_and_is_kept_across_a_restart`], on
/// nodes, data directories and a link registry of its own.
async fn heavier_fork_scenario_once() -> eyre::Result<()> {
    reth_tracing::init_test_tracing();
    const PREFIX: u64 = 100;
    const A_TIP: u64 = 300;
    const B_TIP: u64 = 1_400;
    const B_TIP_LATER: u64 = 2_500;
    // The driver's chunk reaches B_TIP from A_TIP (B_TIP <= A_TIP + CHUNK); the backfill writes
    // 100 headers at a time.
    const CHUNK: u64 = 1_100;
    const SUB_CHUNK: u64 = 100;
    let work = |tip: u64| U256::from(DEFAULT_MINIMUM_DIFFICULTY) * U256::from(tip + 1);
    let probe = BackfillProbe::default();
    let registry: Registry = Arc::new(Mutex::new(LinkRegistry::default()));
    let link_of = |node: &Node| {
        let links = registry.lock().expect("the registry lock").clone();
        links.driver_end(&node.inner.data_dir.static_files())
    };
    let config = DriverConfig { chunk: CHUNK, ..Default::default() };
    let (mut source, mut follower) =
        launch_nodes(&probe, registry.clone(), config, SUB_CHUNK, true).await?;
    let mut teardown = Teardown::of([&source, &follower]);
    let genesis = source.inner.provider.sealed_header(0)?.unwrap();

    // The prefix, on the source and then in the follower; side A on the follower alone, so that
    // its own engine executes and persists it.
    let prefix = extend(&source, Some(&follower), &genesis, PREFIX, b"retc", MINER).await?;
    let fork_point = prefix.last().unwrap().clone_sealed_header();
    let a_blocks = extend(&follower, None, &fork_point, A_TIP - PREFIX, b"A", MINER_A).await?;
    let a_tip = a_blocks.last().unwrap();
    assert_eq!(wait_for_total_difficulty(&follower, a_tip.hash()).await?, work(A_TIP));
    follower.wait_for_persisted_block(A_TIP - PERSISTED_BEHIND).await?;
    let reward = miner_balances(&*source.inner.provider.latest()?)?[2] / U256::from(PREFIX);
    assert!(reward > U256::ZERO, "the blocks carry no reward");
    assert_eq!(
        miner_balances(&*follower.inner.provider.latest()?)?,
        [reward * U256::from(A_TIP - PREFIX), U256::ZERO, reward * U256::from(PREFIX)],
        "precondition: A is the follower's executed state"
    );
    assert_eq!(fork_mark_bytes(&follower)?, None, "precondition: no fork mark");

    // Side B on the source, which never saw A.
    let b_blocks = extend(&source, None, &fork_point, B_TIP - PREFIX, b"B", MINER_B).await?;
    let b_tip = b_blocks.last().unwrap();
    assert_eq!(wait_for_total_difficulty(&source, b_tip.hash()).await?, work(B_TIP));
    wait_for_advertised_head(&source, b_tip.hash()).await?;
    let b_samples: Vec<_> = [101, A_TIP, A_TIP + 1, B_TIP]
        .into_iter()
        .map(|number| (number, b_blocks[(number - PREFIX - 1) as usize].hash()))
        .collect();

    let link = link_of(&follower);
    let mut verdicts = link.subscribe();
    let (progress, starts, finishes) = (link.progress(), probe.starts(), probe.finishes());
    follower.connect(&mut source).await;
    follower.wait_for_head(b_tip.hash()).await?;

    // The unwind (1) and 12 sub-chunks, a write, a pipeline run and an index each (3). Without
    // the first sub-chunk stretched to block 301 there would be 13 sub-chunks (40); without the
    // unwind, 36.
    assert_eq!(link.progress() - progress, 1 + 12 * 3, "the run's steps are not the fork's");
    assert_eq!((probe.starts() - starts, probe.finishes() - finishes), (1, 1), "{probe:?}");
    assert_reached(&drain_verdicts(&mut verdicts), b_tip.hash());
    assert!(link.chunk_tip().is_none(), "a chunk was left in the link");
    assert!(!link.is_active(), "a backfill is still running");
    assert_eq!(fork_mark_bytes(&follower)?, None, "the fork mark outlived the first sub-chunk");
    let b_rewards = B_TIP - PREFIX;
    assert_b_replaced_a(&follower, &a_blocks, &b_samples, b_rewards, reward).await?;
    // Nothing is left to sync. Reth's sync flag, which only a block followed live lowers, may
    // still be up after a backfill: raised here, it does not make eth_syncing a stages object.
    follower.inner.network.update_sync_state(SyncState::Syncing);
    let syncing: serde_json::Value =
        follower.rpc_provider().raw_request("eth_syncing".into(), ()).await?;
    assert_eq!(syncing, false);
    let source_balance = miner_balances(&*source.inner.provider.latest()?)?[1];
    assert_eq!(source_balance, reward * U256::from(b_rewards));
    assert_eq!(wait_for_total_difficulty(&follower, b_tip.hash()).await?, work(B_TIP));
    assert_finality_stays_at_genesis(&follower, &genesis).await?;
    // The link of this process holds its database open.
    drop((link, verdicts));

    // The follower is idle on B: the restart is at a chunk boundary, with nothing pending.
    *registry.lock().expect("the registry lock") = LinkRegistry::default();
    let mut follower = follower.restart().await?;
    teardown.add(&follower);
    assert_eq!(follower.inner.provider.best_block_number()?, B_TIP);
    assert_eq!(fork_mark_bytes(&follower)?, None, "the restart made a fork mark");
    assert_b_replaced_a(&follower, &a_blocks, &b_samples, b_rewards, reward).await?;

    // B grows while the follower is down: a far plain extension of the follower's head.
    let tail =
        extend(&source, None, &b_tip.clone_sealed_header(), B_TIP_LATER - B_TIP, b"B", MINER_B)
            .await?;
    let new_tip = tail.last().unwrap();
    assert_eq!(wait_for_total_difficulty(&source, new_tip.hash()).await?, work(B_TIP_LATER));
    wait_for_advertised_head(&source, new_tip.hash()).await?;
    let link = link_of(&follower);
    let mut verdicts = link.subscribe();
    follower.connect(&mut source).await;
    follower.wait_for_head(new_tip.hash()).await?;

    // 11 sub-chunks of 3, no unwind, no mark.
    assert_eq!(link.progress(), 11 * 3, "the extension took another route");
    assert_reached(&drain_verdicts(&mut verdicts), new_tip.hash());
    assert!(link.chunk_tip().is_none(), "a chunk was left in the link");
    assert!(!link.is_active(), "a backfill is still running");
    assert_eq!(fork_mark_bytes(&follower)?, None, "the extension made a fork mark");
    assert_eq!(wait_for_total_difficulty(&follower, new_tip.hash()).await?, work(B_TIP_LATER));
    let mut samples = b_samples.clone();
    samples.extend(
        tail.iter()
            .filter(|block| [B_TIP + 1, B_TIP_LATER].contains(&block.number))
            .map(|block| (block.number, block.hash())),
    );
    let b_rewards = B_TIP_LATER - PREFIX;
    assert_b_replaced_a(&follower, &a_blocks, &samples, b_rewards, reward).await?;
    for number in [B_TIP, B_TIP + 1, B_TIP_LATER] {
        assert_eq!(follower.block_hash(number), source.block_hash(number), "block {number}");
    }
    let balances = |node: &Node| miner_balances(&*node.inner.provider.latest()?);
    assert_eq!(balances(&follower)?, balances(&source)?);
    Ok(())
}

/// The crash the fork mark exists for, entered from a state the test builds: the follower holds
/// side A (101 to 300) and a lighter prefix of side B (101 to 250), with the mark a backfill
/// writes before its unwind. The restart rolls the node back to the base with the real unwind
/// (`EtcBackfill::recover`) and keeps the mark; the source's head then makes the run that
/// resumes under the mark, which ends with B replacing A and the mark deleted.
#[tokio::test(flavor = "multi_thread")]
async fn a_crash_between_the_unwind_and_the_fork_beating_the_old_head_is_recovered(
) -> eyre::Result<()> {
    retry_while_restate_is_syncing(crash_window_scenario_once).await
}

/// One run of [`a_crash_between_the_unwind_and_the_fork_beating_the_old_head_is_recovered`].
async fn crash_window_scenario_once() -> eyre::Result<()> {
    reth_tracing::init_test_tracing();
    const PREFIX: u64 = 100;
    const A_TIP: u64 = 300;
    const B_TIP: u64 = 1_400;
    const B_CRASH: u64 = 250;
    const CHUNK: u64 = 1_100;
    const SUB_CHUNK: u64 = 100;
    let work = |tip: u64| U256::from(DEFAULT_MINIMUM_DIFFICULTY) * U256::from(tip + 1);
    let registry: Registry = Arc::new(Mutex::new(LinkRegistry::default()));
    let link_of = |node: &Node| {
        let links = registry.lock().expect("the registry lock").clone();
        links.driver_end(&node.inner.data_dir.static_files())
    };
    let config = DriverConfig { chunk: CHUNK, ..Default::default() };
    let (mut source, follower) =
        launch_nodes(&BackfillProbe::default(), registry.clone(), config, SUB_CHUNK, true).await?;
    let mut teardown = Teardown::of([&source, &follower]);
    let genesis = source.inner.provider.sealed_header(0)?.unwrap();

    let prefix = extend(&source, Some(&follower), &genesis, PREFIX, b"retc", MINER).await?;
    let fork_point = prefix.last().unwrap().clone_sealed_header();
    let a_blocks = extend(&follower, None, &fork_point, A_TIP - PREFIX, b"A", MINER_A).await?;
    assert_eq!(wait_for_total_difficulty(&follower, a_blocks[199].hash()).await?, work(A_TIP));
    let b_blocks = extend(&source, None, &fork_point, B_TIP - PREFIX, b"B", MINER_B).await?;
    let b_tip = b_blocks.last().unwrap();
    wait_for_advertised_head(&source, b_tip.hash()).await?;
    let reward = miner_balances(&*source.inner.provider.latest()?)?[2] / U256::from(PREFIX);
    assert!(reward > U256::ZERO, "the blocks carry no reward");

    // The state a crash leaves: the engine executes a prefix of B and switches to it (lighter
    // than A), and the mark the backfill wrote before its unwind is in the database
    // (`fork_mark::ForkMark` version 1: base, the fork's first hash, the block that beats A).
    let crash_at = B_CRASH - PREFIX;
    for block in &b_blocks[..crash_at as usize] {
        import(&follower, block).await?;
    }
    let crash_tip = b_blocks[crash_at as usize - 1].hash();
    assert_eq!(wait_for_total_difficulty(&follower, crash_tip).await?, work(B_CRASH));
    let mut mark = vec![1u8];
    mark.extend_from_slice(&PREFIX.to_be_bytes());
    mark.extend_from_slice(b_blocks[0].hash().as_slice());
    mark.extend_from_slice(&(A_TIP + 1).to_be_bytes());
    let rw = follower.inner.provider.database_provider_rw()?;
    rw.write_metadata(fork_mark::KEY, mark.clone())?;
    rw.commit()?;

    // The link of this process holds the database open.
    *registry.lock().expect("the registry lock") = LinkRegistry::default();
    let mut follower = follower.restart().await?;
    teardown.add(&follower);
    // The startup unwound the executed prefix to the base, before anything read the head, and
    // kept the mark for the fork to resume under. No run took part.
    assert_eq!(follower.inner.provider.best_block_number()?, PREFIX);
    let old_head = follower.inner.provider.sealed_header(B_CRASH)?;
    assert!(old_head.is_none(), "the old head is still there");
    assert_eq!(fork_mark_bytes(&follower)?.as_deref(), Some(&mark[..]), "the startup dropped it");
    let link = link_of(&follower);
    assert_eq!(link.progress(), 0, "a run did something before the first head");
    assert!(!link.is_active());
    let mut verdicts = link.subscribe();

    // The source's head resumes the fork at once: the chunk is anchored at the base (block 100),
    // its first sub-chunk stretched to block 301 (10 sub-chunks of 3, no unwind), and it ends at
    // block 100 + CHUNK; the engine follows the last blocks live.
    follower.connect(&mut source).await;
    follower.wait_for_head(b_tip.hash()).await?;
    let resumed_tip = b_blocks[(CHUNK - 1) as usize].hash();
    assert_eq!(
        drain_verdicts(&mut verdicts),
        [Verdict { target: resumed_tip, kind: VerdictKind::Reached }]
    );
    assert_eq!(link.progress(), 10 * 3, "the resumed fork took another route");
    assert!(link.chunk_tip().is_none(), "a chunk was left in the link");
    assert!(!link.is_active(), "a backfill is still running");
    assert_eq!(fork_mark_bytes(&follower)?, None, "the fork mark outlived the fork");
    assert_eq!(wait_for_total_difficulty(&follower, b_tip.hash()).await?, work(B_TIP));
    let b_samples: Vec<_> = [101, A_TIP, A_TIP + 1, B_TIP]
        .into_iter()
        .map(|number| (number, b_blocks[(number - PREFIX - 1) as usize].hash()))
        .collect();
    assert_b_replaced_a(&follower, &a_blocks, &b_samples, B_TIP - PREFIX, reward).await?;
    assert_finality_stays_at_genesis(&follower, &genesis).await?;
    Ok(())
}

/// What `node`'s database holds for the header at `number`, read through a provider that is
/// dropped at once (not through the node's, which includes the engine's blocks in memory).
fn database_header(node: &Node, number: u64) -> eyre::Result<Option<B256>> {
    let provider = node.inner.provider.database_provider_ro()?;
    Ok(provider.sealed_header(number)?.map(|header| header.hash()))
}

/// The block number the database knows `hash` at, if any (see [`database_header`]).
fn database_block_number(node: &Node, hash: B256) -> eyre::Result<Option<u64>> {
    Ok(node.inner.provider.database_provider_ro()?.block_number(hash)?)
}

/// The checkpoints of the stages a sync runs, in the database: `Headers`, `Bodies`,
/// `SenderRecovery`, `Execution`, `MerkleExecute` and `Finish`.
fn stage_checkpoints(node: &Node) -> eyre::Result<[u64; 6]> {
    checkpoints_of(&node.inner.provider.database_provider_ro()?)
}

/// [`stage_checkpoints`] through `provider`.
fn checkpoints_of(provider: &impl StageCheckpointReader) -> eyre::Result<[u64; 6]> {
    let mut blocks = [0; 6];
    let stages = [
        StageId::Headers,
        StageId::Bodies,
        StageId::SenderRecovery,
        StageId::Execution,
        StageId::MerkleExecute,
        StageId::Finish,
    ];
    for (block, stage) in blocks.iter_mut().zip(stages) {
        *block = provider.get_stage_checkpoint(stage)?.map_or(0, |c| c.block_number);
    }
    Ok(blocks)
}

/// A stop of Reth in the middle of the fork window, on the same data directory. The follower holds
/// side A (101 to 300); the source, on the heavier side B, connects and its fork run is held
/// ([`ForkHold`], `test-utils` only) before its fork mark. The source then leaves, so nobody can
/// serve the bodies, and the run waits in the Bodies stage with uneven checkpoints (Headers 301,
/// the others 100). The test stops the node as a signal does, dropping the run at its pending
/// await. The restart must unwind the committed headers above Finish with
/// `EtcBackfill::recover` (else Reth's launch starts a backfill that needs a peer), keep the mark,
/// and sync the fork to its tip over a chunk anchored at the base.
///
/// This models a graceful stop at an await, the only place a shutdown drops a run; a kill inside
/// a commit and a stop on an executed prefix of the fork are covered by the hand-built
/// crash-window test and the unit tests.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_stopped_inside_the_first_sub_chunk_of_a_fork_recovers_on_the_same_datadir(
) -> eyre::Result<()> {
    retry_while_restate_is_syncing(stopped_in_fork_window_once).await
}

/// One run of
/// [`a_node_stopped_inside_the_first_sub_chunk_of_a_fork_recovers_on_the_same_datadir`].
async fn stopped_in_fork_window_once() -> eyre::Result<()> {
    reth_tracing::init_test_tracing();
    const PREFIX: u64 = 100;
    const A_TIP: u64 = 300;
    const B_TIP: u64 = 1_400;
    const CHUNK: u64 = 1_100;
    const SUB_CHUNK: u64 = 100;
    let work = |tip: u64| U256::from(DEFAULT_MINIMUM_DIFFICULTY) * U256::from(tip + 1);
    let probe = BackfillProbe::default();
    let hold = ForkHold::default();
    hold.arm();
    let registry: Registry = Arc::new(Mutex::new(LinkRegistry::default()));
    let link_of = |node: &Node| {
        let links = registry.lock().expect("the registry lock").clone();
        links.driver_end(&node.inner.data_dir.static_files())
    };
    let config = DriverConfig { chunk: CHUNK, ..Default::default() };
    let (mut source, mut follower) =
        launch_nodes_holding(&probe, registry.clone(), config, SUB_CHUNK, true, hold.clone())
            .await?;
    let mut teardown = Teardown::of([&source, &follower]);
    let genesis = source.inner.provider.sealed_header(0)?.unwrap();

    // The chains, as in the heavier-fork test: the prefix on both, A on the follower alone (its
    // engine executes and persists it), B on the source alone.
    let prefix = extend(&source, Some(&follower), &genesis, PREFIX, b"retc", MINER).await?;
    let fork_point = prefix.last().unwrap().clone_sealed_header();
    let a_blocks = extend(&follower, None, &fork_point, A_TIP - PREFIX, b"A", MINER_A).await?;
    let a_tip = a_blocks.last().unwrap();
    assert_eq!(wait_for_total_difficulty(&follower, a_tip.hash()).await?, work(A_TIP));
    follower.wait_for_persisted_block(A_TIP - PERSISTED_BEHIND).await?;
    let reward = miner_balances(&*source.inner.provider.latest()?)?[2] / U256::from(PREFIX);
    assert!(reward > U256::ZERO, "the blocks carry no reward");
    assert_eq!(fork_mark_bytes(&follower)?, None, "precondition: no fork mark");
    // Block 301 of B is the only one of its first sub-chunk with a body to download: it includes
    // an uncle. The bodies of empty blocks are built locally by Reth's downloader, so without it
    // the Bodies stage would not wait for a peer. The checkpoints asserted below also need the
    // first sub-chunk (201 blocks) to be under the downloader's `stream_batch_size` (1,000), or
    // Bodies would commit before block 301's body arrives.
    let mut b_blocks = extend(&source, None, &fork_point, A_TIP - PREFIX, b"B", MINER_B).await?;
    let b_parent = b_blocks[b_blocks.len() - 2].clone_sealed_header();
    let uncle = build_block_for(&source, &b_parent, b_parent.timestamp + 13, b"U", MINER_B)?;
    let uncle_status = source.engine.new_payload_from_block(uncle.clone(), None).await?;
    ensure!(uncle_status.is_valid(), "the uncle was not accepted: {uncle_status:?}");
    let b_300 = b_blocks.last().unwrap().clone_sealed_header();
    let nephew = build_block_with_ommers(
        &source,
        &b_300,
        b_300.timestamp + 13,
        b"B",
        vec![uncle.header().clone()],
    )?;
    import(&source, &nephew).await?;
    let nephew_header = nephew.clone_sealed_header();
    b_blocks.push(nephew);
    b_blocks.extend(extend(&source, None, &nephew_header, B_TIP - A_TIP - 1, b"B", MINER_B).await?);
    let b_tip = b_blocks.last().unwrap();
    assert_eq!(b_tip.number, B_TIP);
    // The blocks after the nephew are 64 harder each (the difficulty rule counts the uncles of the
    // parent), so B weighs more than `work(B_TIP)`.
    let b_td = b_blocks[(A_TIP - PREFIX) as usize..]
        .iter()
        .fold(work(A_TIP), |td, block| td + block.difficulty);
    assert_eq!(wait_for_total_difficulty(&source, b_tip.hash()).await?, b_td);
    wait_for_advertised_head(&source, b_tip.hash()).await?;

    // The source connects: the run takes the chunk and waits at the hold, with nothing written.
    let link = link_of(&follower);
    let (before, starts) = (link.progress(), probe.starts());
    follower.connect(&mut source).await;
    poll_until("the fork run to reach the hold", || async {
        Ok::<_, eyre::Report>(hold.is_held().then_some(()))
    })
    .await?;
    assert_eq!(fork_mark_bytes(&follower)?, None, "the run wrote the mark before the hold");
    assert!(link.chunk_tip().is_none(), "the run did not take the chunk");
    assert!(link.is_active(), "no run is active");
    assert_eq!(link.progress(), before, "the run did something before the hold");
    assert_eq!((probe.starts() - starts, probe.finishes()), (1, 0), "{probe:?}");

    // The source goes away, for good (the node is a static peer of the other and the reverse):
    // nobody can serve the bodies the run is about to ask for.
    let (source_id, follower_id) = (source.network.record().id, follower.network.record().id);
    follower.inner.network.remove_peer(source_id, PeerKind::Static);
    source.inner.network.remove_peer(follower_id, PeerKind::Static);
    poll_until("the peers to disconnect", || async {
        let peers = follower.inner.network.num_connected_peers() +
            source.inner.network.num_connected_peers();
        Ok::<_, eyre::Report>((peers == 0).then_some(()))
    })
    .await?;
    hold.release();

    // The crash point, waited for on observable state: the unwind and the headers write are
    // done (two steps of progress) and the run is in the pipeline, at the Bodies stage.
    poll_until("the first sub-chunk's headers", || async {
        Ok::<_, eyre::Report>((link.progress() >= before + 2).then_some(()))
    })
    .await?;
    assert_eq!(link.progress(), before + 2, "the run went past the headers");
    let mut mark = vec![1u8];
    mark.extend_from_slice(&PREFIX.to_be_bytes());
    mark.extend_from_slice(b_blocks[0].hash().as_slice());
    mark.extend_from_slice(&(A_TIP + 1).to_be_bytes());
    assert_eq!(fork_mark_bytes(&follower)?.as_deref(), Some(&mark[..]), "the mark is not set");
    // The stages are uneven: the headers of B up to 301 are committed, everything else is at the
    // base (A is unwound), and the engine's own A blocks are not in the database.
    assert_eq!(stage_checkpoints(&follower)?, [A_TIP + 1, 100, 100, 100, 100, 100]);
    assert_eq!(database_header(&follower, A_TIP + 1)?, Some(b_blocks[200].hash()));
    assert_eq!(database_block_number(&follower, a_tip.hash())?, None, "A is not unwound");
    assert_eq!(probe.finishes(), 0, "the run ended");
    assert_eq!(follower.inner.network.num_connected_peers(), 0, "the source came back");

    // The stop, as on SIGTERM. Reth's engine tries to persist its in-memory A blocks over the
    // unwound database; its frontier check refuses the write: the expected "Persistence service
    // failed" and "Termination failed" ERROR lines (docs/UPSTREAM_SHIMS.md, item 8).
    // The link of this process holds the database open.
    drop(link);
    *registry.lock().expect("the registry lock") = LinkRegistry::default();
    let mut follower = follower.restart().await?;
    teardown.add(&follower);

    // The startup unwound the committed headers above Finish (the best block was the base all
    // along) before anything read the head, and kept the mark for the fork to resume under.
    assert_eq!(follower.inner.provider.best_block_number()?, PREFIX);
    assert_eq!(stage_checkpoints(&follower)?, [PREFIX; 6], "the stages are not at the base");
    assert_eq!(database_header(&follower, PREFIX + 1)?, None, "headers of the fork are left");
    assert_eq!(database_block_number(&follower, a_tip.hash())?, None, "A is back");
    assert_eq!(fork_mark_bytes(&follower)?.as_deref(), Some(&mark[..]), "the mark was lost");
    let link = link_of(&follower);
    assert_eq!(link.progress(), 0, "a run did something before the first head");
    assert!(!link.is_active());
    let mut verdicts = link.subscribe();

    // The fork resumes at once: a chunk anchored at the base, its first sub-chunk stretched to
    // block 301 (10 sub-chunks of 3, no unwind), so the node never rests on 101 to 300 (I1).
    follower.connect(&mut source).await;
    follower.wait_for_head(b_tip.hash()).await?;
    let resumed_tip = b_blocks[(CHUNK - 1) as usize].hash();
    assert_eq!(
        drain_verdicts(&mut verdicts),
        [Verdict { target: resumed_tip, kind: VerdictKind::Reached }]
    );
    assert_eq!(link.progress(), 10 * 3, "the resumed fork took another route");
    assert!(link.chunk_tip().is_none(), "a chunk was left in the link");
    assert!(!link.is_active(), "a backfill is still running");
    assert_eq!(fork_mark_bytes(&follower)?, None, "the fork mark outlived the fork");
    assert_eq!(wait_for_total_difficulty(&follower, b_tip.hash()).await?, b_td);
    let b_samples: Vec<_> = [101, A_TIP, A_TIP + 1, B_TIP]
        .into_iter()
        .map(|number| (number, b_blocks[(number - PREFIX - 1) as usize].hash()))
        .collect();
    // B's state: the source executed it, and the closed form is checked too. Block 301 (by MINER)
    // pays its miner the uncle bonus, and the uncle's miner (MINER_B) the era-0 uncle reward; at
    // block 300 the plain rewards.
    let pay = etc_evm::rewards::block_rewards(A_TIP + 1, 0, [A_TIP]);
    let closed_form = [
        U256::ZERO,
        reward * U256::from(B_TIP - PREFIX - 1) + pay.uncles[0],
        reward * U256::from(PREFIX) + pay.miner,
    ];
    let latest = miner_balances(&*source.inner.provider.latest()?)?;
    assert_eq!(latest, closed_form, "the source's state is not the closed form");
    let at_300 = [U256::ZERO, reward * U256::from(A_TIP - PREFIX), reward * U256::from(PREFIX)];
    assert_b_replaced_a_with(&follower, &a_blocks, &b_samples, latest, at_300).await?;
    assert_finality_stays_at_genesis(&follower, &genesis).await?;
    Ok(())
}

/// What Reth's startup and `reth db repair-trie --dry-run` find in the datadir of a stopped node,
/// opened read-only: the heads of the static files, the unwinds the consistency check asks for,
/// and the trie nodes that do not match the hashed state.
#[derive(Debug)]
struct StorageCheck {
    checkpoints: [u64; 6],
    static_file_heads: [Option<u64>; 6],
    /// `Err` when a static file holds rows its header does not count, which a writable startup
    /// truncates; else the `RocksDB` and static file unwind targets.
    consistency: Result<Unwinds, String>,
    pipeline_unwind: bool,
    trie_inconsistencies: Vec<String>,
}

/// The unwind targets Reth's consistency check asks of `RocksDB` and of the static files.
type Unwinds = (Option<u64>, Option<u64>);

/// The static file segments, in the order of [`StorageCheck::static_file_heads`].
const SEGMENTS: [StaticFileSegment; 6] = [
    StaticFileSegment::Headers,
    StaticFileSegment::Transactions,
    StaticFileSegment::TransactionSenders,
    StaticFileSegment::Receipts,
    StaticFileSegment::AccountChangeSets,
    StaticFileSegment::StorageChangeSets,
];

impl StorageCheck {
    fn of(data_dir: &ChainPath<DataDirPath>) -> eyre::Result<Self> {
        let factory = ProviderFactoryBuilder::<EtcNode>::default().open_read_only(
            chain_spec(),
            ReadOnlyConfig::from_datadir(data_dir.data_dir()).no_watch(),
            reth_tasks::Runtime::test(),
        )?;
        let provider = factory.provider()?;
        let checkpoints = checkpoints_of(&provider)?;
        let pipeline_unwind = provider.pipeline_unwind()?.is_some();
        drop(provider);
        let static_files = factory.static_file_provider();
        let static_file_heads =
            SEGMENTS.map(|segment| static_files.get_highest_static_file_block(segment));
        let consistency = factory.check_consistency().map_err(|err| err.to_string());
        let mut trie_inconsistencies = Vec::new();
        reth_trie_db::with_adapter!(factory, |A| {
            for output in DatabaseVerifier::<_, A>::new(factory.db_ref(), 1, 16)? {
                match output? {
                    TrieOutput::Progress(_) => {}
                    other => trie_inconsistencies.push(format!("{other:?}")),
                }
            }
        });
        Ok(Self {
            checkpoints,
            static_file_heads,
            consistency,
            pipeline_unwind,
            trie_inconsistencies,
        })
    }

    /// Asserts what a clean stop leaves: no unwind to resume or ask for, and a trie that matches.
    fn assert_consistent(&self) {
        assert!(!self.pipeline_unwind, "an unwind was left half done: {self:#?}");
        assert_eq!(self.consistency, Ok((None, None)), "{self:#?}");
        assert!(self.trie_inconsistencies.is_empty(), "{self:#?}");
    }
}

/// Runs the consistency check of Reth's startup, writable, on the datadir of a stopped node: it
/// truncates rows a static file holds past its header and returns the unwinds it asks for, with
/// the files it shortened.
fn heal_as_startup(data_dir: &ChainPath<DataDirPath>) -> eyre::Result<(Unwinds, Vec<String>)> {
    let sizes = || -> eyre::Result<Vec<(String, u64)>> {
        let mut sizes = Vec::new();
        for entry in std::fs::read_dir(data_dir.static_files())? {
            let entry = entry?;
            sizes.push((entry.file_name().to_string_lossy().into_owned(), entry.metadata()?.len()));
        }
        sizes.sort();
        Ok(sizes)
    };
    let before = sizes()?;
    let factory = ProviderFactory::<NodeTypesWithDBAdapter<EtcNode, DatabaseEnv>>::new(
        open_db(data_dir.db(), DatabaseArguments::test())?,
        chain_spec(),
        StaticFileProvider::read_write(data_dir.static_files())?,
        RocksDBProvider::builder(data_dir.rocksdb()).with_default_tables().build()?,
        reth_storage_overlay::OverlayManager::default(),
        reth_tasks::Runtime::test(),
    )?;
    let unwinds = factory.check_consistency()?;
    drop(factory);
    let after = sizes()?;
    let shortened = before
        .into_iter()
        .filter(|(name, len)| after.iter().any(|(n, l)| n == name && l < len))
        .map(|(name, _)| name)
        .collect();
    Ok((unwinds, shortened))
}

/// A stop of Reth inside a forward backfill run, on the same data directory. The follower executed
/// blocks 1 to 300 live, so its engine holds the newest ones in memory above the database tip
/// (`base`); the source, 1,100 blocks ahead, connects and the run, held ([`ForkHold::arm_any`]),
/// waits before writing. The source leaves, the run writes the headers of its first sub-chunk
/// (`base + 1` to `base + 100`) and waits in the Bodies stage for block 200's body, which holds
/// an uncle. The node then stops as on SIGTERM.
///
/// Reth's engine then saves its in-memory blocks without checking the active run: Finish is still
/// at `base`, so the save passes the frontier check, and the headers the run committed make the
/// static file append fail (two ERROR lines). The save writes the other static file segments in
/// parallel and never commits them. The test asserts that Reth's startup check only truncates
/// those rows and asks for no unwind, that what was committed agrees (checkpoints, static file
/// heads, trie), that the node restarts on the datadir, resumes the interrupted sub-chunk, syncs to
/// the source's tip and follows it, and that its storage is consistent again once stopped.
#[tokio::test(flavor = "multi_thread")]
async fn a_node_stopped_inside_a_forward_run_restarts_on_consistent_storage() -> eyre::Result<()> {
    retry_while_restate_is_syncing(stopped_in_forward_run_once).await
}

/// One run of [`a_node_stopped_inside_a_forward_run_restarts_on_consistent_storage`].
async fn stopped_in_forward_run_once() -> eyre::Result<()> {
    reth_tracing::init_test_tracing();
    const HEAD: u64 = 300;
    const NEPHEW: u64 = 200;
    const TIP: u64 = 1_400;
    const CHUNK: u64 = 1_100;
    const SUB_CHUNK: u64 = 100;
    let probe = BackfillProbe::default();
    let hold = ForkHold::default();
    hold.arm_any();
    let registry: Registry = Arc::new(Mutex::new(LinkRegistry::default()));
    let link_of = |node: &Node| {
        let links = registry.lock().expect("the registry lock").clone();
        links.driver_end(&node.inner.data_dir.static_files())
    };
    let config = DriverConfig { chunk: CHUNK, ..Default::default() };
    let (mut source, mut follower) =
        launch_nodes_holding(&probe, registry.clone(), config, SUB_CHUNK, true, hold.clone())
            .await?;
    let mut teardown = Teardown::of([&source, &follower]);
    let genesis = source.inner.provider.sealed_header(0)?.unwrap();

    // The shared chain, executed by both engines: block 200 includes an uncle (a sibling of 199),
    // so its body is the one of the first sub-chunk the Bodies stage has to download.
    let mut blocks = extend(&source, Some(&follower), &genesis, NEPHEW - 1, b"retc", MINER).await?;
    let grandparent = blocks[blocks.len() - 2].clone_sealed_header();
    let uncle = build_block_for(&source, &grandparent, grandparent.timestamp + 13, b"U", MINER_B)?;
    for node in [&source, &follower] {
        let status = node.engine.new_payload_from_block(uncle.clone(), None).await?;
        ensure!(status.is_valid(), "the uncle was not accepted: {status:?}");
    }
    let parent = blocks.last().unwrap().clone_sealed_header();
    let nephew = build_block_with_ommers(
        &source,
        &parent,
        parent.timestamp + 13,
        b"retc",
        vec![uncle.header().clone()],
    )?;
    import(&source, &nephew).await?;
    import(&follower, &nephew).await?;
    let nephew_header = nephew.clone_sealed_header();
    blocks.push(nephew);
    let rest = extend(&source, Some(&follower), &nephew_header, HEAD - NEPHEW, b"retc", MINER);
    blocks.extend(rest.await?);
    let head = blocks.last().unwrap().clone_sealed_header();
    wait_for_total_difficulty(&follower, head.hash()).await?;
    follower.wait_for_persisted_block(HEAD - PERSISTED_BEHIND).await?;

    // The source alone goes on, farther than the backfill threshold.
    blocks.extend(extend(&source, None, &head, TIP - HEAD, b"retc", MINER).await?);
    let tip = blocks.last().unwrap();
    assert_eq!(tip.number, TIP);
    let tip_td = wait_for_total_difficulty(&source, tip.hash()).await?;
    wait_for_advertised_head(&source, tip.hash()).await?;

    // The source connects: the run takes the chunk and waits at the hold, with nothing written.
    // Its first sub-chunk starts at the database tip and covers the engine's in-memory blocks.
    let link = link_of(&follower);
    let before = link.progress();
    follower.connect(&mut source).await;
    poll_until("the run to reach the hold", || async {
        Ok::<_, eyre::Report>(hold.is_held().then_some(()))
    })
    .await?;
    assert!(link.is_active(), "no run is active");
    let base = stage_checkpoints(&follower)?[5];
    assert_eq!(stage_checkpoints(&follower)?, [base; 6]);
    assert!(base < NEPHEW && NEPHEW <= base + SUB_CHUNK, "block 200 is not in the first sub-chunk");
    assert_eq!(follower.inner.provider.best_block_number()?, HEAD, "the in-memory blocks are gone");

    // The source goes away: nobody serves block 200's body.
    let (source_id, follower_id) = (source.network.record().id, follower.network.record().id);
    follower.inner.network.remove_peer(source_id, PeerKind::Static);
    source.inner.network.remove_peer(follower_id, PeerKind::Static);
    poll_until("the peers to disconnect", || async {
        let peers = follower.inner.network.num_connected_peers() +
            source.inner.network.num_connected_peers();
        Ok::<_, eyre::Report>((peers == 0).then_some(()))
    })
    .await?;
    hold.release();

    // The stop point: the headers of the first sub-chunk are committed, the run waits for a body.
    poll_until("the first sub-chunk's headers", || async {
        Ok::<_, eyre::Report>((link.progress() > before).then_some(()))
    })
    .await?;
    let headers_tip = base + SUB_CHUNK;
    assert_eq!(stage_checkpoints(&follower)?, [headers_tip, base, base, base, base, base]);
    let headers_tip_hash = blocks[headers_tip as usize - 1].hash();
    assert_eq!(database_header(&follower, headers_tip)?, Some(headers_tip_hash));
    assert_eq!(probe.finishes(), 0, "the run ended");

    // The stop, as on SIGTERM. Reth's engine saves its in-memory blocks over the run's headers: the
    // expected "Persistence service failed" and "Termination failed" ERROR lines (see the doc).
    drop(link);
    *registry.lock().expect("the registry lock") = LinkRegistry::default();
    let stopped = follower.stop().await?;
    // The failed save left rows past the headers of some static files: Reth's startup check
    // truncates them and asks for no unwind. (Checked read-only first, it would fail on them.)
    let (unwinds, shortened) = heal_as_startup(stopped.data_dir())?;
    eprintln!("the startup check shortened {shortened:?}");
    assert_eq!(unwinds, (None, None), "the startup asks for an unwind");
    // What was committed agrees: the run's headers, and everything else at the base.
    let check = StorageCheck::of(stopped.data_dir())?;
    check.assert_consistent();
    assert_eq!(check.checkpoints, [headers_tip, base, base, base, base, base]);
    let heads = [headers_tip, base, base, base, base, base].map(Some);
    assert_eq!(check.static_file_heads, heads, "{check:#?}");

    // The restart resumes the interrupted sub-chunk once the source, dialled at startup, serves the
    // body, and syncs on to the tip.
    let addr = source.network.record().tcp_addr();
    let resume = Resume { peer: source_id, addr, head: tip.hash() };
    RESUMES.lock().expect("the resumes lock").insert(stopped.data_dir().data_dir().into(), resume);
    let follower = stopped.start().await?;
    teardown.add(&follower);
    follower.wait_for_head(tip.hash()).await?;
    assert_eq!(wait_for_total_difficulty(&follower, tip.hash()).await?, tip_td);
    for number in [base, base + 1, NEPHEW, HEAD, headers_tip + 1, CHUNK, TIP] {
        assert_eq!(follower.block_hash(number), source.block_hash(number), "block {number}");
    }
    let balances = |node: &Node| miner_balances(&*node.inner.provider.latest()?);
    assert_eq!(balances(&follower)?, balances(&source)?);

    // And it follows the source's next block.
    let next = build_block(&source, &tip.clone_sealed_header(), tip.timestamp + 13, b"retc")?;
    import(&source, &next).await?;
    source.inner.network.handle().announce_block(
        NewBlock { block: next.clone().into_block(), td: (tip_td + next.difficulty).to::<U128>() },
        next.hash(),
    );
    follower.wait_for_head(next.hash()).await?;
    let link = link_of(&follower);
    assert!(!link.is_active(), "a backfill is still running");
    assert!(link.chunk_tip().is_none(), "a chunk was left in the link");
    drop(link);
    *registry.lock().expect("the registry lock") = LinkRegistry::default();

    // The storage of the synced node is consistent too.
    follower.wait_for_persisted_block(TIP - PERSISTED_BEHIND).await?;
    let stopped = follower.stop().await?;
    let check = StorageCheck::of(stopped.data_dir())?;
    check.assert_consistent();
    assert!(check.checkpoints[5] > CHUNK, "{check:#?}");
    assert_finality_stays_at_genesis(&source, &genesis).await?;
    Ok(())
}

/// A body nobody serves ends the backfill run instead of holding it, and the engine, for ever.
/// The setup is that of
/// [`a_node_stopped_inside_the_first_sub_chunk_of_a_fork_recovers_on_the_same_datadir`], with the
/// source leaving after serving the headers. After `STALL` with no checkpoint moving the backfill
/// gives the run up: B's headers are unwound, the node rests on the fork's base (block 100), the
/// mark is gone, nothing is marked invalid, and the run ends with `Stalled`.
///
/// The driver still cools the claim, head and peer for `STALLED_COOLDOWN`, so the source, back,
/// is not used and the follower stays on the base. An honest peer (another node holding B and a
/// few blocks more) then syncs B to its tip through the reset bodies downloader.
#[tokio::test(flavor = "multi_thread")]
async fn a_body_nobody_serves_ends_the_run_and_the_node_syncs_from_an_honest_peer(
) -> eyre::Result<()> {
    reth_tracing::init_test_tracing();
    const PREFIX: u64 = 100;
    const A_TIP: u64 = 300;
    const B_TIP: u64 = 1_400;
    const CHUNK: u64 = 1_100;
    const SUB_CHUNK: u64 = 100;
    const STALL: Duration = Duration::from_secs(5);
    let work = |tip: u64| U256::from(DEFAULT_MINIMUM_DIFFICULTY) * U256::from(tip + 1);
    let probe = BackfillProbe::default();
    let hold = ForkHold::default();
    hold.arm();
    let registry: Registry = Arc::new(Mutex::new(LinkRegistry::default()));
    let config = DriverConfig { chunk: CHUNK, ..Default::default() };
    let chain = chain_spec();
    let mut nodes = launch_many(
        3,
        chain,
        &probe,
        registry.clone(),
        config,
        SUB_CHUNK,
        false,
        hold.clone(),
        STALL,
    )
    .await?;
    let (honest, mut follower, mut source) =
        (nodes.pop().unwrap(), nodes.pop().unwrap(), nodes.pop().unwrap());
    let _teardown = Teardown::of([&honest, &follower, &source]);
    let genesis = source.inner.provider.sealed_header(0)?.unwrap();

    // The chains: the prefix on all three, A on the follower alone, B on the source and the honest
    // peer, with an uncle in block 301 (see the test this one shares its setup with), and a few
    // blocks of the honest peer's on top of B, so that its head is not the one the source claims.
    let prefix = extend(&source, Some(&follower), &genesis, PREFIX, b"retc", MINER).await?;
    for block in &prefix {
        import(&honest, block).await?;
    }
    let fork_point = prefix.last().unwrap().clone_sealed_header();
    let a_blocks = extend(&follower, None, &fork_point, A_TIP - PREFIX, b"A", MINER_A).await?;
    let a_tip = a_blocks.last().unwrap();
    assert_eq!(wait_for_total_difficulty(&follower, a_tip.hash()).await?, work(A_TIP));
    follower.wait_for_persisted_block(A_TIP - PERSISTED_BEHIND).await?;
    let mut b_blocks =
        extend(&source, Some(&honest), &fork_point, A_TIP - PREFIX, b"B", MINER_B).await?;
    let b_parent = b_blocks[b_blocks.len() - 2].clone_sealed_header();
    let uncle = build_block_for(&source, &b_parent, b_parent.timestamp + 13, b"U", MINER_B)?;
    for node in [&source, &honest] {
        let uncle_status = node.engine.new_payload_from_block(uncle.clone(), None).await?;
        ensure!(uncle_status.is_valid(), "the uncle was not accepted: {uncle_status:?}");
    }
    let b_300 = b_blocks.last().unwrap().clone_sealed_header();
    let nephew = build_block_with_ommers(
        &source,
        &b_300,
        b_300.timestamp + 13,
        b"B",
        vec![uncle.header().clone()],
    )?;
    import(&source, &nephew).await?;
    import(&honest, &nephew).await?;
    let nephew_header = nephew.clone_sealed_header();
    b_blocks.push(nephew);
    b_blocks.extend(
        extend(&source, Some(&honest), &nephew_header, B_TIP - A_TIP - 1, b"B", MINER_B).await?,
    );
    let b_tip = b_blocks.last().unwrap();
    let b_td = b_blocks[(A_TIP - PREFIX) as usize..]
        .iter()
        .fold(work(A_TIP), |td, block| td + block.difficulty);
    assert_eq!(wait_for_total_difficulty(&source, b_tip.hash()).await?, b_td);
    wait_for_advertised_head(&source, b_tip.hash()).await?;
    let b_tip_header = b_tip.clone_sealed_header();
    let more = extend(&honest, None, &b_tip_header, 3, b"B", MINER_B).await?;
    let honest_tip = more.last().unwrap();
    let honest_td = more.iter().fold(b_td, |td, block| td + block.difficulty);
    assert_eq!(wait_for_total_difficulty(&honest, honest_tip.hash()).await?, honest_td);
    wait_for_advertised_head(&honest, honest_tip.hash()).await?;

    // The source connects, the run takes the chunk and waits at the hold; the source leaves.
    let links = registry.lock().expect("the registry lock").clone();
    let link = links.driver_end(&follower.inner.data_dir.static_files());
    let mut verdicts = link.subscribe();
    let before = link.progress();
    follower.connect(&mut source).await;
    poll_until("the fork run to reach the hold", || async {
        Ok::<_, eyre::Report>(hold.is_held().then_some(()))
    })
    .await?;
    let (source_id, follower_id) = (source.network.record().id, follower.network.record().id);
    follower.inner.network.remove_peer(source_id, PeerKind::Static);
    source.inner.network.remove_peer(follower_id, PeerKind::Static);
    poll_until("the peers to disconnect", || async {
        let peers = follower.inner.network.num_connected_peers() +
            source.inner.network.num_connected_peers();
        Ok::<_, eyre::Report>((peers == 0).then_some(()))
    })
    .await?;
    hold.release();

    // The run writes the mark, unwinds A and writes B's headers to 301 (two steps of progress),
    // then waits for block 301's body.
    poll_until("the first sub-chunk's headers", || async {
        Ok::<_, eyre::Report>((link.progress() >= before + 2).then_some(()))
    })
    .await?;
    assert!(fork_mark_bytes(&follower)?.is_some(), "the mark is not set");
    assert_eq!(probe.finishes(), 0, "the run ended before its stall");

    // The stall: the run ends by itself, the node on the base with nothing of B or A.
    poll_until("the stalled run to end", || async {
        Ok::<_, eyre::Report>((probe.finishes() >= 1).then_some(()))
    })
    .await?;
    assert_eq!(link.progress(), before + 3, "the run did not unwind once more and stop");
    // The chunk reached B's tip from A's (A_TIP + CHUNK); Bodies had stored nothing above the
    // base, since the empty bodies before 301 come in one batch with it.
    let stalled = VerdictKind::Stalled { block: PREFIX + 1 };
    assert_eq!(drain_verdicts(&mut verdicts), [Verdict { target: b_tip.hash(), kind: stalled }]);
    assert!(!link.is_active(), "a backfill is still running");
    assert!(link.chunk_tip().is_none(), "a chunk was left in the link");
    assert_eq!(fork_mark_bytes(&follower)?, None, "the mark outlived the stalled fork");
    assert_eq!(stage_checkpoints(&follower)?, [PREFIX; 6], "the stages are not at the base");
    assert_eq!(database_header(&follower, PREFIX + 1)?, None, "headers of B are left");
    assert_eq!(database_block_number(&follower, a_tip.hash())?, None, "A is back");
    // The engine takes the in-memory head from the database after the run's `Finished` event,
    // which is after the probe counts the finish.
    poll_until("the engine to rest on the base", || async {
        Ok::<_, eyre::Report>(
            (follower.inner.provider.best_block_number()? == PREFIX).then_some(()),
        )
    })
    .await?;

    // The source comes back, claiming B's tip: its claim and the peer cool down
    // (`STALLED_COOLDOWN`) although it left before the verdict, so nothing is started from it.
    // The peers are added directly: `connect` expects the next network event to be the new
    // peer.
    follower.inner.network.add_peer(source_id, source.network.record().tcp_addr());
    poll_until("the source to reconnect", || async {
        let peers = follower.inner.network.num_connected_peers();
        Ok::<_, eyre::Report>((peers > 0).then_some(()))
    })
    .await?;
    tokio::time::sleep(Duration::from_secs(7)).await;
    assert_eq!(link.progress(), before + 3, "a run started for the withholding source");
    assert!(!link.is_active(), "a run started for the withholding source");
    assert_eq!(probe.finishes(), 1, "a run started for the withholding source");
    let used = drain_verdicts(&mut verdicts);
    assert!(used.is_empty(), "the withholding source was used: {used:?}");
    assert_eq!(follower.inner.provider.best_block_number()?, PREFIX, "the node left the base");

    // The honest peer connects: B is synced to its tip through a chunk anchored at the base.
    follower.inner.network.add_peer(honest.network.record().id, honest.network.record().tcp_addr());
    follower.wait_for_head(honest_tip.hash()).await?;
    assert_eq!(wait_for_total_difficulty(&follower, honest_tip.hash()).await?, honest_td);
    for number in [PREFIX + 1, A_TIP, A_TIP + 1, CHUNK, B_TIP, B_TIP + 3] {
        assert_eq!(follower.block_hash(number), honest.block_hash(number), "block {number}");
    }
    let resumed = drain_verdicts(&mut verdicts);
    assert_reached(&resumed, b_blocks[(CHUNK - 1) as usize].hash());
    assert!(!resumed.iter().any(|v| matches!(v.kind, VerdictKind::Stalled { .. })), "{resumed:?}");
    assert!(!link.is_active(), "a backfill is still running");
    assert_eq!(fork_mark_bytes(&follower)?, None, "a fork mark was left");
    let balances = |node: &Node| miner_balances(&*node.inner.provider.latest()?);
    assert_eq!(balances(&follower)?, balances(&honest)?);
    assert_finality_stays_at_genesis(&follower, &genesis).await?;
    Ok(())
}

/// The work of a chain of minimum difficulty from the genesis block to `tip`.
fn min_work(tip: u64) -> U256 {
    U256::from(DEFAULT_MINIMUM_DIFFICULTY) * U256::from(tip + 1)
}

/// The total difficulty of `blocks`, the chain above `parent`, whose own is `parent_td`.
fn total_difficulty(parent_td: U256, blocks: &[SealedBlock<Block>]) -> U256 {
    blocks.iter().fold(parent_td, |td, block| td + block.difficulty)
}

/// Block `parent.number + 1` on `poisoner`, valid but for its uncle, a sibling of `parent` with 33
/// bytes of extra data: the uncle ancestry rules accept it and the header rules refuse it, so only
/// a node that skips the content rules (`EtcNode::without_content_rules`) imports the block.
fn poisoned_block(
    poisoner: &Node,
    grandparent: &SealedHeader,
    parent: &SealedHeader,
) -> eyre::Result<SealedBlock<Block>> {
    let sibling =
        build_block_for(poisoner, grandparent, grandparent.timestamp + 14, b"U", MINER_B)?;
    let uncle = Header { extra_data: Bytes::from(vec![0; 33]), ..sibling.header().clone() };
    build_block_with_ommers(poisoner, parent, parent.timestamp + 13, b"poison", vec![uncle])
}

/// A chain from `parent` to the number `tip` with [`poisoned_block`] at `bad`, imported into
/// `poisoner`, and the blocks below `bad` into `mirror` too.
async fn poisoned_chain(
    poisoner: &Node,
    mirror: Option<&Node>,
    parent: &SealedHeader,
    bad: u64,
    tip: u64,
) -> eyre::Result<Vec<SealedBlock<Block>>> {
    let count = bad - 1 - parent.number;
    let mut blocks = extend(poisoner, mirror, parent, count, b"B", MINER_B).await?;
    let [.., grandparent, below] = blocks.as_slice() else { eyre::bail!("no two blocks below") };
    let poison = poisoned_block(poisoner, grandparent.sealed_header(), below.sealed_header())?;
    import(poisoner, &poison).await?;
    let header = poison.clone_sealed_header();
    blocks.push(poison);
    blocks.extend(extend(poisoner, None, &header, tip - bad, b"B", MINER_B).await?);
    Ok(blocks)
}

/// A fork the follower backfills from a poisoner serving an invalid block at `bad`: the follower
/// holds A (101 to 300), the poisoner B (101 to 1,400), which beats it from 301, and the honest
/// peer B below `bad`; a `griefer`, lax as the poisoner, holds the prefix only. [`Self::run`]
/// returns once the run ended with one `Unwound`.
struct PoisonedFork {
    _teardown: Teardown,
    follower: Node,
    honest: Node,
    probe: BackfillProbe,
    b_blocks: Vec<SealedBlock<Block>>,
    _poisoner: Node,
    griefer: Option<Node>,
}

impl PoisonedFork {
    const PREFIX: u64 = 100;
    const A_TIP: u64 = 300;
    const B_TIP: u64 = 1_400;

    async fn run(bad: u64, griefer: bool) -> eyre::Result<Self> {
        reth_tracing::init_test_tracing();
        let probe = BackfillProbe::default();
        let registry: Registry = Arc::new(Mutex::new(LinkRegistry::default()));
        // The chunk reaches B's tip from A's; the backfill writes 100 headers at a time.
        let config = DriverConfig { chunk: 1_100, ..Default::default() };
        let (hold, stall, tail) = (ForkHold::default(), BACKFILL_STALL, None);
        let chain = chain_spec();
        let (count, lax) = (3 + usize::from(griefer), [0, 3]);
        let mut nodes = launch_lax(
            count,
            &lax,
            chain,
            &probe,
            registry.clone(),
            config,
            100,
            false,
            hold,
            stall,
            tail,
        )
        .await?;
        let griefer = griefer.then(|| nodes.pop().unwrap());
        let (honest, mut follower, mut poisoner) =
            (nodes.pop().unwrap(), nodes.pop().unwrap(), nodes.pop().unwrap());
        let teardown = Teardown::of([&honest, &follower, &poisoner].into_iter().chain(&griefer));
        let genesis = poisoner.inner.provider.sealed_header(0)?.unwrap();

        let prefix =
            extend(&poisoner, Some(&follower), &genesis, Self::PREFIX, b"retc", MINER).await?;
        for block in &prefix {
            for node in std::iter::once(&honest).chain(&griefer) {
                import(node, block).await?;
            }
        }
        let fork_point = prefix.last().unwrap().clone_sealed_header();
        let a_count = Self::A_TIP - Self::PREFIX;
        let a_blocks = extend(&follower, None, &fork_point, a_count, b"A", MINER_A).await?;
        let a_tip = a_blocks.last().unwrap().hash();
        assert_eq!(wait_for_total_difficulty(&follower, a_tip).await?, min_work(Self::A_TIP));
        follower.wait_for_persisted_block(Self::A_TIP - PERSISTED_BEHIND).await?;
        let b_blocks =
            poisoned_chain(&poisoner, Some(&honest), &fork_point, bad, Self::B_TIP).await?;
        let b_tip = b_blocks.last().unwrap().hash();
        // A block's uncle raises its child's difficulty.
        let b_td = total_difficulty(min_work(Self::PREFIX), &b_blocks);
        assert_eq!(wait_for_total_difficulty(&poisoner, b_tip).await?, b_td);
        wait_for_advertised_head(&poisoner, b_tip).await?;

        let links = registry.lock().expect("the registry lock").clone();
        let link = links.driver_end(&follower.inner.data_dir.static_files());
        let mut verdicts = link.subscribe();
        let started = std::time::Instant::now();
        follower.connect(&mut poisoner).await;
        poll_until("the fork run to end", || async {
            Ok::<_, eyre::Report>((probe.finishes() >= 1).then_some(()))
        })
        .await?;
        // No stall: the body that breaks a rule is stored, and the Execution stage refuses it.
        assert!(started.elapsed() < BACKFILL_STALL, "the run took {:?}", started.elapsed());
        assert!(!link.is_active(), "a backfill is still running");
        assert!(link.chunk_tip().is_none(), "a chunk was left in the link");
        assert_eq!(fork_mark_bytes(&follower)?, None, "the fork mark outlived the run");
        let poison = b_blocks[(bad - Self::PREFIX - 1) as usize].hash();
        let unwound = VerdictKind::Unwound { bad_block: poison };
        assert_eq!(drain_verdicts(&mut verdicts), [Verdict { target: b_tip, kind: unwound }]);
        assert_eq!((probe.starts(), probe.finishes()), (1, 1), "{probe:?}");
        for block in &a_blocks {
            assert_eq!(database_block_number(&follower, block.hash())?, None, "A is back");
        }
        let _poisoner = poisoner;
        Ok(Self { _teardown: teardown, follower, honest, probe, b_blocks, _poisoner, griefer })
    }

    /// B's block `number`.
    fn b(&self, number: u64) -> &SealedBlock<Block> {
        &self.b_blocks[(number - Self::PREFIX - 1) as usize]
    }
}

/// B's block 350 breaks a block rule, above 301, the block that beats A. The run ends its chunk at
/// 349 with every stage there, without a stall, and with one `Unwound` that names 350. An honest
/// peer that holds B to 349 extends it, and the follower follows with the poisoner still connected.
#[tokio::test(flavor = "multi_thread")]
async fn a_backfilled_fork_with_an_invalid_block_past_the_one_that_beats_the_head_ends_below_it(
) -> eyre::Result<()> {
    const BAD: u64 = 350;
    let mut fork = PoisonedFork::run(BAD, false).await?;
    let kept = fork.b(BAD - 1).clone();
    fork.follower.wait_for_head(kept.hash()).await?;
    assert_eq!(stage_checkpoints(&fork.follower)?, [BAD - 1; 6], "the stages are not at 349");
    assert_eq!(database_header(&fork.follower, BAD)?, None, "a header above the cut is left");
    assert_eq!(wait_for_total_difficulty(&fork.follower, kept.hash()).await?, min_work(BAD - 1));

    let more = extend(&fork.honest, None, &kept.clone_sealed_header(), 3, b"H", MINER_B).await?;
    let honest_tip = more.last().unwrap().hash();
    wait_for_advertised_head(&fork.honest, honest_tip).await?;
    let PoisonedFork { follower, honest, probe, .. } = &mut fork;
    // The poisoner stays: the fetch client keeps asking it, and its answers do not link, so the
    // walk turns to the claimant. Added directly: `connect` expects the new peer's event next.
    follower.inner.network.add_peer(honest.network.record().id, honest.network.record().tcp_addr());
    follower.wait_for_head(honest_tip).await?;
    assert_eq!(follower.block_hash(BAD - 1), kept.hash());
    assert_eq!(follower.block_hash(BAD), more[0].hash());
    assert_eq!(wait_for_total_difficulty(follower, honest_tip).await?, min_work(BAD + 2));
    assert_eq!(probe.starts(), 1, "the extension took a backfill: {probe:?}");
    Ok(())
}

/// B's block 250 breaks a block rule, below 301: keeping B to 249 would leave the node on a chain
/// lighter than A, so the run rests on the fork's base, without a stall and with the mark gone.
#[tokio::test(flavor = "multi_thread")]
async fn a_backfilled_fork_with_an_invalid_block_below_the_one_that_beats_the_head_rests_on_its_base(
) -> eyre::Result<()> {
    let fork = PoisonedFork::run(250, false).await?;
    let base = PoisonedFork::PREFIX;
    fork.follower.wait_for_head(fork.follower.block_hash(base)).await?;
    assert_eq!(stage_checkpoints(&fork.follower)?, [base; 6], "the stages are not at the base");
    assert_eq!(database_header(&fork.follower, base + 1)?, None, "headers of B are left");
    assert_eq!(fork.follower.inner.provider.best_block_number()?, base);
    Ok(())
}

/// After the run that unwound on B's block 250, a peer of its own claims one block above B's tip:
/// its chunk holds 250 and is refused before it is offered, so no run unwinds the node again.
#[tokio::test(flavor = "multi_thread")]
async fn a_new_claim_through_the_block_a_run_unwound_on_starts_no_backfill() -> eyre::Result<()> {
    let mut fork = PoisonedFork::run(250, true).await?;
    let base = PoisonedFork::PREFIX;
    fork.follower.wait_for_head(fork.follower.block_hash(base)).await?;
    let PoisonedFork { follower, b_blocks, probe, griefer, .. } = &mut fork;
    let griefer = griefer.as_mut().expect("launched with a griefer");
    for block in &*b_blocks {
        import(griefer, block).await?;
    }
    let b_tip = b_blocks.last().unwrap().clone_sealed_header();
    let above = extend(griefer, None, &b_tip, 1, b"B", MINER_B).await?.remove(0);
    wait_for_total_difficulty(griefer, above.hash()).await?;
    wait_for_advertised_head(griefer, above.hash()).await?;

    follower.connect(griefer).await;
    // A few ticks: time for the claim to be walked, sealed and, without the record, offered.
    tokio::time::sleep(Duration::from_secs(20)).await;
    assert_eq!(probe.starts(), 1, "a run started for the new claim: {probe:?}");
    assert_eq!(follower.inner.provider.best_block_number()?, base);
    Ok(())
}

/// A near head holding an invalid block at `bad` (`tip` is 160): the follower has A (101 to 110),
/// the poisoner B (101 to 160). The engine executes B live and condemns `bad`, and the head
/// becomes `bad - 1`, which beats A, with no backfill.
async fn near_poisoned_fork(bad: u64) -> eyre::Result<()> {
    reth_tracing::init_test_tracing();
    const PREFIX: u64 = 100;
    const A_TIP: u64 = 110;
    const B_TIP: u64 = 160;
    let probe = BackfillProbe::default();
    let registry: Registry = Arc::new(Mutex::new(LinkRegistry::default()));
    let (config, hold) = (DriverConfig::default(), ForkHold::default());
    let chain = chain_spec();
    let mut nodes = launch_lax(
        2,
        &[0],
        chain,
        &probe,
        registry,
        config,
        BACKFILL_CHUNK,
        false,
        hold,
        BACKFILL_STALL,
        None,
    )
    .await?;
    let (mut follower, mut poisoner) = (nodes.pop().unwrap(), nodes.pop().unwrap());
    let _teardown = Teardown::of([&follower, &poisoner]);
    let genesis = poisoner.inner.provider.sealed_header(0)?.unwrap();

    let prefix = extend(&poisoner, Some(&follower), &genesis, PREFIX, b"retc", MINER).await?;
    let fork_point = prefix.last().unwrap().clone_sealed_header();
    let a_blocks = extend(&follower, None, &fork_point, A_TIP - PREFIX, b"A", MINER_A).await?;
    let a_tip = a_blocks.last().unwrap().hash();
    assert_eq!(wait_for_total_difficulty(&follower, a_tip).await?, min_work(A_TIP));
    let b_blocks = poisoned_chain(&poisoner, None, &fork_point, bad, B_TIP).await?;
    let b_tip = b_blocks.last().unwrap().hash();
    let b_td = total_difficulty(min_work(PREFIX), &b_blocks);
    assert_eq!(wait_for_total_difficulty(&poisoner, b_tip).await?, b_td);
    wait_for_advertised_head(&poisoner, b_tip).await?;

    let poison = &b_blocks[(bad - PREFIX - 1) as usize];
    let kept = &b_blocks[(bad - PREFIX - 2) as usize];
    follower.connect(&mut poisoner).await;
    follower.wait_for_head(kept.hash()).await?;
    assert_eq!(wait_for_total_difficulty(&follower, kept.hash()).await?, min_work(bad - 1));
    assert_eq!(follower.inner.provider.block_number(poison.hash())?, None, "the invalid block");
    assert_eq!(probe.starts(), 0, "a backfill ran: {probe:?}");
    // The head stays: the target was given up and nothing above `bad` is offered.
    tokio::time::sleep(Duration::from_secs(2)).await;
    let head = follower.inner.provider.sealed_header_by_number_or_tag(BlockNumberOrTag::Latest)?;
    assert_eq!(head.map(|head| head.hash()), Some(kept.hash()));
    Ok(())
}

/// [`near_poisoned_fork`] with the invalid block at B's tip: the head becomes the tip's parent.
#[tokio::test(flavor = "multi_thread")]
async fn a_near_fork_with_an_invalid_tip_is_followed_to_the_block_below_it() -> eyre::Result<()> {
    near_poisoned_fork(160).await
}

/// [`near_poisoned_fork`] with the invalid block ten below B's tip: the engine buffers the blocks
/// above it, and the head becomes its parent.
#[tokio::test(flavor = "multi_thread")]
async fn a_near_fork_with_an_invalid_block_in_the_middle_is_followed_to_the_block_below_it(
) -> eyre::Result<()> {
    near_poisoned_fork(150).await
}

/// Imports the chain file `blocks` (after the genesis block) into a fresh database with
/// `etc_node::import_checked`: an invalid block stops the import. Seals are not mined here, so
/// they are not checked. Returns the number of the last block of the database and the result.
async fn import_file(blocks: &[SealedBlock<Block>]) -> eyre::Result<(u64, ImportResult)> {
    let dir = tempfile::tempdir()?;
    let path = dir.path().join("chain.rlp");
    let mut bytes = Vec::new();
    for block in blocks {
        alloy_rlp::Encodable::encode(&block.clone().into_block(), &mut bytes);
    }
    std::fs::write(&path, bytes)?;

    let spec = chain_spec();
    let factory = create_test_provider_factory_with_node_types::<EtcNode>(spec.clone());
    reth_db_common::init::init_genesis(&factory)?;
    let policy = SealCheckPolicy::Sampled { interval: u64::MAX, full_from: u64::MAX };
    let consensus = Arc::new(EtcConsensus::new(spec).with_seal_policy(policy));
    let mut results = import_checked(
        &[path],
        ImportConfig::default(),
        factory.clone(),
        &reth_config::Config::default(),
        consensus,
        reth_tasks::Runtime::test(),
    )
    .await?;
    Ok((factory.last_block_number()?, results.remove(0)))
}

/// `retc import-checked` holds a chain file to the uncle ancestry rules, which Reth's `import`
/// skips: a valid uncle is imported, and a dangling uncle, a duplicate and an uncle that is an
/// ancestor stop the import at the block.
#[tokio::test(flavor = "multi_thread")]
async fn import_checked_holds_a_chain_file_to_the_uncle_ancestry_rules() -> eyre::Result<()> {
    reth_tracing::init_test_tracing();
    let (source, follower) =
        launch_pair(&BackfillProbe::default(), &LinkRegistry::default()).await?;
    let _teardown = Teardown::of([&source, &follower]);
    let mut parent = source.inner.provider.sealed_header(0)?.unwrap();
    let mut prefix = Vec::new();
    for _ in 0..6 {
        let block = build_block(&source, &parent, parent.timestamp + 13, b"retc")?;
        import(&source, &block).await?;
        parent = block.clone_sealed_header();
        prefix.push(block);
    }
    // A sibling of block 3: an uncle of any block from 4 up, within seven generations.
    let block_2 = prefix[1].clone_sealed_header();
    let uncle = build_block(&source, &block_2, block_2.timestamp + 13, b"uncle")?;
    let uncle = uncle.header().clone();
    let on_prefix = |ommers: Vec<Header>, tag: &'static [u8]| {
        build_block_with_ommers(&source, &parent, parent.timestamp + 13, tag, ommers)
    };
    let with_uncle = on_prefix(vec![uncle.clone()], b"valid")?;
    import(&source, &with_uncle).await?;
    let with_duplicate = build_block_with_ommers(
        &source,
        &with_uncle.clone_sealed_header(),
        with_uncle.timestamp + 13,
        b"duplicate",
        vec![uncle.clone()],
    )?;
    let mut dangling = uncle.clone();
    dangling.parent_hash = B256::repeat_byte(0xdd);
    let with_dangling = on_prefix(vec![dangling], b"dangling")?;
    let with_ancestor = on_prefix(vec![prefix[4].header().clone()], b"ancestor")?;

    let file = |last: &[&SealedBlock<Block>]| {
        let mut blocks = prefix.clone();
        blocks.extend(last.iter().map(|block| (*block).clone()));
        blocks
    };
    let (last, result) = import_file(&file(&[&with_uncle])).await?;
    ensure!(last == 7 && !result.stopped_on_invalid_block, "a valid uncle: {last}, {result:?}");
    // Each import logs "Stage encountered a validation error" at ERROR for its bad block
    // (`duplicate uncle`, `has a dangling parent`, `is an ancestor`): three expected lines. The
    // import stops there and the pipeline unwinds the chunk, so the database holds none of it.
    for (name, blocks, bad_block) in [
        ("duplicate", file(&[&with_uncle, &with_duplicate]), 8),
        ("dangling", file(&[&with_dangling]), 7),
        ("ancestor", file(&[&with_ancestor]), 7),
    ] {
        let (last, result) = import_file(&blocks).await?;
        ensure!(
            result.stopped_on_invalid_block &&
                result.bad_block == Some(bad_block) &&
                result.last_valid_block == Some(last) &&
                last == 0,
            "{name}: the import went past the bad block: {last}, {result:?}"
        );
    }
    Ok(())
}

/// A `--full` node stopped before the pruner's first run starts again on its data directory: the
/// engine saves blocks 1 to 3 at shutdown with the senders checkpoint at 3 and no senders written.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_node_restarts_before_the_first_prune() -> eyre::Result<()> {
    let pruning = PruningArgs { full: true, ..Default::default() };
    restart_pruned(pruning, 3).await
}

/// The same with `--prune.minimum-distance 90000`, where the pruner never runs on a young chain.
#[tokio::test(flavor = "multi_thread")]
async fn a_full_node_with_a_long_minimum_distance_restarts() -> eyre::Result<()> {
    let pruning = PruningArgs { full: true, minimum_distance: Some(90_000), ..Default::default() };
    restart_pruned(pruning, 9).await
}

/// Builds `blocks` blocks on a restartable node launched with `pruning`, restarts it and checks
/// it keeps them.
async fn restart_pruned(pruning: PruningArgs, blocks: u64) -> eyre::Result<()> {
    reth_tracing::init_test_tracing();
    let registry: Registry = Arc::new(Mutex::new(LinkRegistry::default()));
    let (probe, config, hold) =
        (BackfillProbe::default(), DriverConfig::default(), ForkHold::default());
    let mut nodes = launch_pruned(
        1,
        &[],
        chain_spec(),
        &probe,
        registry.clone(),
        config,
        BACKFILL_CHUNK,
        true,
        hold,
        BACKFILL_STALL,
        None,
        pruning,
    )
    .await?;
    let node = nodes.pop().unwrap();
    let (head, _) = build_chain(&node, blocks).await?;
    *registry.lock().expect("the registry lock") = LinkRegistry::default();
    let node = node.restart().await?;
    let _teardown = Teardown::of([&node]);
    assert_eq!(node.inner.provider.best_block_number()?, blocks);
    assert_eq!(node.block_hash(blocks), head.hash());
    Ok(())
}
