//! Launching the node: what `bin/retc` calls from the closures Reth's CLI gives it. [`launch`]
//! builds the required blocks, the node and the engine's launcher with the backfill and the tree
//! configuration, and starts the `PoW` driver once the node is up; [`offline_components`] is the
//! EVM and consensus of the subcommands that do not launch a node.
//!
//! Design: `docs/architecture/README.md`, section "How Retc plugs into Reth".

use crate::{log::startup_lines, EtcArgs, EtcNode};
use alloy_primitives::Address;
use etc_chainspec::EtcChainSpec;
use etc_consensus::{EtcConsensus, RequiredBlocks};
use etc_engine::{engine_tree_config, td, EtcPayloadTypes};
use etc_evm::EtcEvmConfig;
use etc_mining::MiningConfig;
use etc_network::{EtcNetwork, EtcNetworkPrimitives, PowNetworks};
#[cfg(any(test, feature = "test-utils"))]
use etc_sync::link::LinkRegistry;
use etc_sync::{
    backfill::EtcBackfill,
    driver::{self, DriverConfig},
    link::{self, DriverEnd},
    local::{self, LocalBlocks, LocalInput},
};
use reth_chainspec::EthChainSpec;
use reth_db::DatabaseEnv;
use reth_ethereum_primitives::EthPrimitives;
use reth_network::NetworkHandle;
use reth_node_api::{FullNodeComponents, FullNodeTypes, NodeTypes};
use reth_node_builder::{rpc::RethRpcAddOns, FullNode, NodeBuilder, WithLaunchContext};
use std::{
    path::{Path, PathBuf},
    sync::Arc,
};
use tracing::{info, warn};

#[cfg(any(test, feature = "test-utils"))]
mod shared;
#[cfg(any(test, feature = "test-utils"))]
use shared::SHARED_LOCALS;

/// The components of the offline subcommands (`import`, `stage run`, ...): their consensus
/// requires what the chain spec alone gives (`EtcConsensus::new`). Reth passes the closure only
/// the chain spec, so there is no `AncestorLookup` and the uncle ancestry rules are skipped
/// (`docs/architecture/README.md`, "Known limitations"), with a warning; `retc import-checked`
/// runs them.
pub fn offline_components(
    spec: Arc<EtcChainSpec>,
) -> (EtcEvmConfig, Arc<EtcConsensus<EtcChainSpec>>) {
    warn!(
        target: "etc::consensus",
        "this command does not check the uncle ancestry rules (an uncle's parent among the 7 \
         nearest ancestors, no uncle that is an ancestor or was already included, each uncle \
         against its parent) for the blocks it executes: Reth gives its consensus no database"
    );
    (EtcEvmConfig::new(spec.clone()), Arc::new(EtcConsensus::new(spec)))
}

/// How the parts of one node find each other.
#[derive(Debug)]
pub enum Wiring {
    /// Alone in its process (the CLI): one `link::pair` and the node's own network slot.
    Alone {
        /// The blocks that vouch for the seals below them: the built-in pins, checkpoint and
        /// ladder when the checkpoint is in force, never an operator's block
        /// ([`RequiredBlocks::trusted`]).
        trusted: RequiredBlocks,
    },
    /// Several nodes in one process (the e2e tests; built only for them): the link is found by
    /// the node's static files directory and the network handles by its data directory.
    #[cfg(any(test, feature = "test-utils"))]
    Shared {
        /// The links of the nodes. Its required blocks must equal `compose`'s `required`:
        /// `spawn_with` refuses the launch otherwise.
        links: LinkRegistry,
        /// The slot where every node leaves its network handles.
        networks: PowNetworks,
        /// The driver's configuration.
        driver: DriverConfig,
    },
}

/// What Retc adds to Reth's launch of one node.
#[derive(Debug)]
pub struct EtcLaunch {
    /// The node, for `NodeBuilder::node`.
    pub node: EtcNode,
    /// Starts the driver, for `on_node_started`.
    pub driver: DriverStart,
    /// Builds the engine's backfill, for `EngineNodeLauncher::with_backfill`.
    pub backfill: BackfillStart,
}

/// How many solved blocks wait for the driver before a submission is refused.
pub(crate) const LOCAL_QUEUE: usize = 10;

/// Makes the three parts of a node that must agree on the link, the local-block input and the
/// network slot. Only those differ by wiring. `mining` is [`EtcArgs::mining_config`]'s.
pub fn compose(
    args: EtcArgs,
    mining: MiningConfig,
    required: RequiredBlocks,
    wiring: Wiring,
) -> EtcLaunch {
    let etherbase = mining.configured_etherbase();
    #[cfg(any(test, feature = "test-utils"))]
    let shared_networks = match &wiring {
        Wiring::Shared { networks, .. } => Some(networks.clone()),
        Wiring::Alone { .. } => None,
    };
    let (driver_link, backfill_link, local, config) = match wiring {
        // The driver and the engine's backfill talk through one link (`etc_sync::link`), made
        // over the node's required blocks; the mining service submits through the local pair.
        Wiring::Alone { trusted } => {
            let (driver, backfill) = link::pair(required.clone());
            let (blocks, input) = local::pair(LOCAL_QUEUE);
            let local = DriverLinks::Own { link: driver.clone(), local: blocks };
            let driver = DriverLink::Own(driver, input);
            let config = DriverConfig { trusted, ..Default::default() };
            (driver, BackfillLink::Own(backfill), local, config)
        }
        #[cfg(any(test, feature = "test-utils"))]
        Wiring::Shared { links, driver, .. } => (
            DriverLink::Registry(links.clone()),
            BackfillLink::Registry(links.clone()),
            DriverLinks::Registry(links),
            driver,
        ),
    };
    let node = EtcNode::new(args, mining, required).with_driver_links(local);
    #[cfg(any(test, feature = "test-utils"))]
    let node = match shared_networks {
        Some(networks) => node.with_networks(networks),
        None => node,
    };
    let networks = node.networks();
    EtcLaunch {
        node,
        driver: DriverStart { networks, link: driver_link, etherbase, config },
        backfill: BackfillStart(backfill_link),
    }
}

/// Where the mining service of a node finds the driver's link and local-block input.
#[derive(Debug, Clone)]
pub(crate) enum DriverLinks {
    Own {
        link: DriverEnd,
        local: LocalBlocks,
    },
    /// By the node's static files directory, as its driver finds them.
    #[cfg(any(test, feature = "test-utils"))]
    Registry(LinkRegistry),
}

impl DriverLinks {
    // Only the registry arm reads `static_files`.
    #[cfg_attr(not(any(test, feature = "test-utils")), allow(unused_variables))]
    pub(crate) fn resolve(&self, static_files: &Path) -> (DriverEnd, LocalBlocks) {
        match self {
            Self::Own { link, local } => (link.clone(), local.clone()),
            #[cfg(any(test, feature = "test-utils"))]
            Self::Registry(links) => {
                (links.driver_end(static_files), SHARED_LOCALS.producer(static_files))
            }
        }
    }
}

/// The ETC total-difficulty tables, the one database write of a launch besides
/// `EtcBackfill::recover`'s unwind (inside Reth's): they must exist before the network component
/// and the driver open them.
pub fn create_tables(db: &mut DatabaseEnv) -> eyre::Result<()> {
    db.create_and_track_tables_for::<td::EtcTables>()?;
    Ok(())
}

#[derive(Debug)]
enum DriverLink {
    Own(DriverEnd, LocalInput),
    #[cfg(any(test, feature = "test-utils"))]
    Registry(LinkRegistry),
}

/// The driver of one node, to start once the node is up.
#[derive(Debug)]
pub struct DriverStart {
    networks: PowNetworks,
    link: DriverLink,
    /// The configured etherbase, mining or not: with `--txpool.locals`, the authors whose blocks
    /// win fork-choice ties.
    etherbase: Option<Address>,
    config: DriverConfig,
}

impl DriverStart {
    /// The driver's configuration.
    pub const fn config(&self) -> &DriverConfig {
        &self.config
    }

    /// The hook for `on_node_started`. With a registry the link and the local-block input are
    /// those of the node's static files directory.
    pub fn hook<N, AO>(self) -> impl FnOnce(FullNode<N, AO>) -> eyre::Result<()> + Send + 'static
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
        move |node| {
            let (link, input) = match self.link {
                DriverLink::Own(link, input) => (link, input),
                #[cfg(any(test, feature = "test-utils"))]
                DriverLink::Registry(links) => {
                    let static_files = node.data_dir.static_files();
                    (links.driver_end(&static_files), SHARED_LOCALS.input(&static_files))
                }
            };
            let locals = node.config.txpool.locals.iter().copied();
            let input = input.with_local_authors(self.etherbase.into_iter().chain(locals));
            driver::spawn_with(node, &self.networks, link, Some(input), self.config)
        }
    }
}

#[derive(Debug)]
enum BackfillLink {
    Own(link::BackfillEnd),
    #[cfg(any(test, feature = "test-utils"))]
    Registry(LinkRegistry),
}

/// The engine's backfill of one node, to build once its data directory is known.
#[derive(Debug)]
pub struct BackfillStart(BackfillLink);

impl BackfillStart {
    /// Builds the backfill. `etl_dir` is `<datadir>/etl-tmp`; with a registry the backfill derives
    /// it from the static files directory and ignores this one.
    pub fn build(self, etl_dir: PathBuf) -> EtcBackfill {
        match self.0 {
            BackfillLink::Own(link) => EtcBackfill::new(link, etl_dir),
            #[cfg(any(test, feature = "test-utils"))]
            BackfillLink::Registry(links) => EtcBackfill::for_registry(links),
        }
    }
}

/// Launches `retc node` with `args` on `builder` and waits for the node to exit.
pub async fn launch(
    builder: WithLaunchContext<NodeBuilder<DatabaseEnv, EtcChainSpec>>,
    args: EtcArgs,
) -> eyre::Result<()> {
    // Refuse inconsistent `--etc.*` and mining flags before anything is built or opened.
    args.validate()?;
    let chain_id = builder.config().chain.chain_id();
    let mining = args.mining_config(builder.config().builder.gas_limit, chain_id)?;
    // The required blocks: one set from the chain spec's pins, the built-in checkpoint and the
    // operator's `--required-block-hashes`; a conflict refuses to start
    // (`docs/architecture/sync.md`, "Required blocks").
    let chain = builder.config().chain.clone();
    let (required, checkpoint) = RequiredBlocks::from_sources(
        &*chain,
        args.no_checkpoint,
        builder.config().network.required_block_hashes.clone(),
    )?;
    let trusted = RequiredBlocks::trusted(&*chain, &checkpoint)?;
    // The lines Reth does not print: the client, the chain with its id and genesis hash, the
    // datadir and the seal checks.
    let datadir = builder.config().datadir();
    let lines =
        startup_lines(&chain, chain.genesis_hash(), datadir.data_dir(), &args, !trusted.is_empty());
    for line in lines {
        info!(target: "etc::node", "{line}");
    }
    checkpoint.log();
    if !required.is_empty() {
        info!(target: "reth::cli", blocks = required.len(), "Following the chain that holds the required blocks");
    }
    info!(target: "reth::cli", "Launching Ethereum Classic node");
    let wiring = Wiring::Alone { trusted };
    let EtcLaunch { node, driver, backfill } = compose(args, mining, required, wiring);
    let mut builder = builder.node(node);
    // The total-difficulty table must exist before the network component and the driver open it.
    // The one database write in an async block: Reth's runner polls this future with
    // `Handle::block_on` on the main thread, which has nothing else to do yet.
    create_tables(builder.db_mut())?;
    // The backfill's ETL collector spills next to the node's own, in `<datadir>/etl-tmp`.
    let etl_dir = builder.config().datadir().data_dir().join("etl-tmp");
    let builder = builder.on_node_started(driver.hook());
    let mut launcher = builder.engine_api_launcher().with_backfill(backfill.build(etl_dir));
    // Retc owns the engine's backfill run threshold (the flag is refused, but a launcher's tree
    // configuration may come from elsewhere): the driver decides what is a far head with it.
    launcher.engine_tree_config = engine_tree_config(launcher.engine_tree_config);
    let handle = builder.launch_with(launcher).await?;
    handle.wait_for_node_exit().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_eips::BlockNumHash;
    use etc_chainspec::MORDOR;
    use etc_consensus::required::CheckpointState;

    #[test]
    fn only_the_built_in_blocks_of_a_checkpoint_in_force_are_trusted() {
        let operator = BlockNumHash::new(5, alloy_primitives::B256::repeat_byte(7));
        let (required, state) = RequiredBlocks::from_sources(&*MORDOR, false, [operator]).unwrap();
        let trusted = RequiredBlocks::trusted(&*MORDOR, &state).unwrap();
        assert!(!trusted.is_empty() && trusted.len() < required.len());
        assert_eq!(trusted.at(operator.number), None);
        let all_required =
            trusted.as_slice().iter().all(|block| required.at(block.number) == Some(block.hash));
        assert!(all_required);
        // Disabled or absent: nothing is trusted, whatever is required.
        let (_, disabled) = RequiredBlocks::from_sources(&*MORDOR, true, [operator]).unwrap();
        assert!(RequiredBlocks::trusted(&*MORDOR, &disabled).unwrap().is_empty());
        let absent = CheckpointState::Absent;
        assert!(RequiredBlocks::trusted(&*MORDOR, &absent).unwrap().is_empty());
    }

    fn mining() -> MiningConfig {
        EtcArgs::default().mining_config(None, 63).unwrap()
    }

    #[test]
    fn the_trusted_set_reaches_the_driver_config() {
        let (_, state) = RequiredBlocks::from_sources(&*MORDOR, false, []).unwrap();
        let trusted = RequiredBlocks::trusted(&*MORDOR, &state).unwrap();
        let wiring = Wiring::Alone { trusted: trusted.clone() };
        let launch = compose(EtcArgs::default(), mining(), trusted.clone(), wiring);
        assert_eq!(launch.driver.config().trusted, trusted);
        let wiring = Wiring::Alone { trusted: RequiredBlocks::none() };
        let launch = compose(EtcArgs::default(), mining(), trusted, wiring);
        assert!(launch.driver.config().trusted.is_empty());
    }
}
