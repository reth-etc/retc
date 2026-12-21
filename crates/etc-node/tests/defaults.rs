//! The process-global defaults `init_identity` sets, read through the command line the way the
//! binary reads them. Reth reads its `Default*Args` once, when clap builds the command, so this
//! test binary has no other test in its process that does not set them first.
//!
//! Defaults: `README.md`, section "Running a node" (Defaults of `retc node`).

use etc_chainspec::{EtcChainSpecParser, CLASSIC, MORDOR};
use etc_node::{
    command, init_identity, pruning_defaults, try_parse_cli_from, BuildInfo, EtcArgs, EtcCli,
};
use reth_cli_commands::{download::DownloadDefaults, node::NodeCommand};
use reth_ethereum_cli::Commands;
use reth_node_core::args::{DefaultPruningValues, PruningArgs};
use reth_prune::PruneMode;
use std::sync::Once;

const BUILD: BuildInfo = BuildInfo {
    pkg_version: "0.1.0",
    git_sha: "c960ab3f1e2d3c4b5a69788796a5b4c3d2e1f001",
    build_timestamp: "2026-11-14T10:00:00.000000000Z",
    target_triple: "aarch64-apple-darwin",
    features: "jemalloc",
    profile: "debug",
};

/// Sets Retc's identity and defaults, once, before any test builds the command.
fn setup() {
    static INIT: Once = Once::new();
    INIT.call_once(|| init_identity(BUILD).expect("nothing read the defaults before"));
}

fn parse(args: &[&str]) -> EtcCli {
    setup();
    try_parse_cli_from(std::iter::once("retc").chain(args.iter().copied())).unwrap()
}

type Node = Box<NodeCommand<EtcChainSpecParser, EtcArgs>>;

fn node(args: &[&str]) -> Node {
    let mut line = vec!["node"];
    line.extend(args);
    match parse(&line).command {
        Commands::Node(node) => node,
        other => panic!("expected node, got {other:?}"),
    }
}

#[test]
fn the_ipc_paths_are_retcs_and_the_instance_suffix_is_kept() {
    let node = node(&[]);
    assert_eq!(node.rpc.ipcpath, "/tmp/retc.ipc");
    assert_eq!(node.rpc.auth_ipc_path(), "/tmp/retc_engine_api.ipc");
    let mut rpc = node.rpc;
    rpc.adjust_instance_ports(Some(2));
    assert_eq!(rpc.ipcpath, "/tmp/retc.ipc-2");
    assert_eq!(rpc.auth_ipc_path(), "/tmp/retc_engine_api.ipc-2");
    // An explicit path is used as given.
    let node = self::node(&["--ipcpath", "/tmp/x.ipc", "--auth-ipc.path", "/tmp/y.ipc"]);
    assert_eq!(node.rpc.ipcpath, "/tmp/x.ipc");
    assert_eq!(node.rpc.auth_ipc_path(), "/tmp/y.ipc");
}

#[test]
fn the_log_file_is_retc_log() {
    for args in [&["node"][..], &["db", "stats"], &["import", "--chain", "mordor", "a"]] {
        assert_eq!(parse(args).logs.log_file_name, "retc.log", "{args:?}");
    }
    assert_eq!(parse(&["node", "--log.file.name", "x.log"]).logs.log_file_name, "x.log");
}

#[test]
fn the_auth_server_is_off_and_discv5_is_off_unless_asked_for() {
    let default = node(&[]);
    assert!(default.rpc.disable_auth_server);
    assert!(default.network.discovery.disable_discv5_discovery);
    let on = node(&["--disable-auth-server=false", "--enable-discv5-discovery"]);
    assert!(!on.rpc.disable_auth_server);
    assert!(!on.network.discovery.disable_discv5_discovery);
    let on = node(&["--disable-discv5-discovery=false"]);
    assert!(!on.network.discovery.disable_discv5_discovery);
    // Discv4 and DNS discovery are Reth's.
    assert!(!default.network.discovery.disable_discv4_discovery);
    assert!(!default.network.discovery.disable_dns_discovery);
    assert!(!default.network.discovery.disable_discovery);
}

#[test]
fn the_pool_minimum_fee_is_one_wei() {
    assert_eq!(node(&[]).txpool.minimal_protocol_basefee, 1);
    assert_eq!(node(&["--txpool.minimal-protocol-fee", "5"]).txpool.minimal_protocol_basefee, 5);
}

#[test]
fn a_sender_may_hold_as_many_transactions_as_a_sub_pool() {
    assert_eq!(node(&[]).txpool.max_account_slots, 10_000);
    assert_eq!(node(&["--txpool.max-account-slots", "16"]).txpool.max_account_slots, 16);
}

#[test]
fn download_names_no_host_in_its_defaults_or_its_help() {
    setup();
    let defaults = DownloadDefaults::get_global();
    assert!(defaults.available_snapshots.is_empty());
    assert!(defaults.snapshot_api_url.is_empty() && defaults.default_base_url.is_empty());
    let mut command = command();
    command.build();
    let mut download = command.find_subcommand("download").unwrap().clone();
    for help in [download.render_help().to_string(), download.render_long_help().to_string()] {
        let lower = help.to_lowercase();
        for word in ["reth.rs", "publicnode", "mainnet", "https://"] {
            assert!(!lower.contains(word), "{word}: {help}");
        }
    }
    let long = download.render_long_help().to_string();
    assert!(long.contains("No Ethereum Classic snapshot host is published"), "{long}");
    assert!(long.contains("--manifest-url") && long.contains("--manifest-path"), "{long}");
    assert!(!long.contains("--list"), "{long}");
}

#[test]
fn the_node_help_names_no_reth_host_and_lists_no_dev_flag() {
    setup();
    let mut command = command();
    command.build();
    let mut node = command.find_subcommand("node").unwrap().clone();
    let help = node.render_long_help().to_string();
    for word in ["reth.rs", "publicnode", "etherscan", "--dev", "/tmp/reth", "reth.log"] {
        assert!(!help.contains(word), "{word} in the help of retc node");
    }
    for word in ["[default: /tmp/retc.ipc]", "[default: retc.log]", "[default: 1]"] {
        assert!(help.contains(word), "{word} missing in the help of retc node");
    }
}

#[test]
fn full_and_minimal_keep_the_history_of_a_reorg_of_the_verify_depth() {
    setup();
    let expected = pruning_defaults();
    let global = DefaultPruningValues::get_global();
    assert_eq!(global.full_prune_modes, expected.full_prune_modes);
    assert_eq!(global.minimal_prune_modes, expected.minimal_prune_modes);
    let distance = Some(PruneMode::Distance(etc_sync::link::FORK_VERIFY_DEPTH));
    for spec in [&*CLASSIC, &*MORDOR] {
        let full = PruningArgs { full: true, ..Default::default() }.prune_config(spec).unwrap();
        assert_eq!(full.segments, expected.full_prune_modes);
        assert_eq!(full.segments.bodies_history, None);
        assert_eq!(full.segments.receipts, distance);
        let minimal = PruningArgs { minimal: true, ..Default::default() }.prune_config(spec);
        let minimal = minimal.unwrap();
        assert_eq!(minimal.segments, expected.minimal_prune_modes);
        assert_eq!(minimal.segments.bodies_history, distance);
        assert_eq!(minimal.segments.transaction_lookup, Some(PruneMode::Full));
        // An explicit flag overrides the preset.
        let args =
            PruningArgs { full: true, receipts_distance: Some(100_000), ..Default::default() };
        let config = args.prune_config(spec).unwrap();
        assert_eq!(config.segments.receipts, Some(PruneMode::Distance(100_000)));
        assert_eq!(config.segments.account_history, distance);
    }
    // Nothing pruned without a flag.
    assert_eq!(PruningArgs::default().prune_config(&*CLASSIC), None);
}

#[test]
fn the_engine_defaults_are_the_values_the_tree_configuration_uses() {
    let defaults = node(&[]).engine;
    let tree = defaults.tree_config();
    let used = etc_engine::engine_tree_config(tree.clone());
    assert_eq!(defaults.persistence_threshold, 178);
    assert_eq!(defaults.backfill_run_threshold, 1024);
    assert_eq!(tree.memory_block_buffer_target(), 128);
    // Nothing is raised: the parsed defaults already satisfy every floor.
    assert_eq!(used.persistence_threshold(), tree.persistence_threshold());
    assert_eq!(used.memory_block_buffer_target(), tree.memory_block_buffer_target());
    assert_eq!(used.persistence_backpressure_threshold(), 356);
    assert_eq!(tree.persistence_backpressure_threshold(), 356);
    assert_eq!(used.backfill_run_threshold(), tree.backfill_run_threshold());
}
