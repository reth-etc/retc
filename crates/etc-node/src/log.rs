//! What `retc node` prints on stdout by default, and the startup lines.
//!
//! Reth logs every pipeline commit, stage and sub-step at INFO: hundreds of lines for a
//! 100,000-block chunk, none saying how far the sync is. Retc prints its own progress
//! (`etc_sync::report`), so the default stdout filter of `retc node` silences those targets and
//! Reth's periodic `Status` line ([`DEFAULT_STDOUT_FILTER`]); the file log keeps everything.
//!
//! It applies to `retc node` only and only when the operator gave no `--log.stdout.filter`
//! (`crate::parse_cli` reads that from clap's `ArgMatches`); `--log.stdout.filter info` gives back
//! what Reth prints. The other commands keep Reth's default: their progress is what it silences.

use crate::{version::client_version_of, EtcArgs};
use alloy_primitives::B256;
use etc_chainspec::{EtcChainSpec, CLASSIC_CHAIN_ID, MORDOR_CHAIN_ID};
use reth_chainspec::EthChainSpec;
use reth_node_core::version::{default_reth_version_metadata, version_metadata};
use std::path::Path;

/// The stdout filter of `retc node` when the operator gives none: Reth's per-commit and per-stage
/// lines, the per-block state root line of its engine and its periodic `Status` line are
/// warnings and up only. The `Status` line shares the target `reth::cli` with the startup lines,
/// which stay, so the last directive selects it by a field only it has (`connected_peers`).
pub const DEFAULT_STDOUT_FILTER: &str = "reth_node_events::node=warn,sync::stages=warn,\
     downloaders::bodies=warn,engine::tree::payload_validator=warn,\
     reth::cli[{connected_peers}]=warn";

/// The stdout filter to use: what the operator gave, else Retc's default for `node`, else what
/// Reth parsed (its own default) for any other command.
pub fn stdout_filter_for(is_node: bool, given: bool, parsed: &str) -> String {
    if given || !is_node { parsed.to_owned() } else { DEFAULT_STDOUT_FILTER.to_owned() }
}

/// Retc's version and the Reth it is built on, as one string: `Retc 0.1.0-c960ab3 (Reth
/// 2.11.0-b9abbcc)`. Retc's is what `version_metadata()` holds once `init_identity` has run
/// (`bin/retc`), Reth's is what Reth reports of itself.
pub fn client_version() -> String {
    client_version_of(version_metadata(), &default_reth_version_metadata())
}

/// How the seals are checked, for the startup line. `trusted`: the built-in checkpoint is in
/// force, so none is checked at or below it.
pub fn seal_checks(args: &EtcArgs, trusted: bool) -> String {
    let checks = match args.seal_check_full_from {
        Some(from) if args.seal_check_interval > 1 => format!(
            "one in {} below #{from}, every one from it",
            args.seal_check_interval
        ),
        _ => "every seal".to_owned(),
    };
    if trusted { format!("{checks}, none at or below the checkpoint") } else { checks }
}

/// The name of a chain: Ethereum Classic and Mordor by their ids, `chain <id>` for any other (a
/// custom genesis file).
pub fn chain_name(spec: &EtcChainSpec) -> String {
    match spec.chain().id() {
        CLASSIC_CHAIN_ID => "Ethereum Classic".to_owned(),
        MORDOR_CHAIN_ID => "Mordor".to_owned(),
        id => format!("chain {id}"),
    }
}

/// The startup lines that Reth does not print: the client, the chain with its id and genesis hash,
/// the datadir and the seal checks. The head the node starts from is the reporter's first line
/// (`etc_sync::report::head_line`).
pub fn startup_lines(
    spec: &EtcChainSpec,
    genesis: B256,
    datadir: &Path,
    args: &EtcArgs,
    trusted: bool,
) -> [String; 2] {
    [
        format!(
            "{} | chain {} (id {}) | genesis {genesis}",
            client_version(),
            chain_name(spec),
            spec.chain().id(),
        ),
        format!(
            "Datadir {} | seal checks: {}",
            datadir.display(),
            seal_checks(args, trusted)
        ),
    ]
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::try_parse_cli_from;
    use etc_chainspec::MORDOR;
    use reth_tracing::tracing_subscriber::Layer as _;

    #[test]
    fn the_default_filter_silences_reths_pipeline_lines_and_nothing_of_retcs() {
        for target in DEFAULT_STDOUT_FILTER.split(',') {
            let (name, level) = target.split_once('=').unwrap();
            assert_eq!(level, "warn");
            assert!(!name.starts_with("etc"), "{name}");
            // Each is a directive tracing's `EnvFilter` accepts, as Reth's tracer parses them.
            target.parse::<reth_tracing::tracing_subscriber::filter::Directive>().unwrap();
        }
    }

    /// What `DEFAULT_STDOUT_FILTER` lets through of `emit`, formatted as Reth's stdout layer
    /// does (Reth adds the same layer filter: an `EnvFilter` with INFO as its default level).
    fn printed(filter: &str, emit: impl FnOnce()) -> String {
        use reth_tracing::tracing_subscriber::{
            filter::LevelFilter, fmt, layer::SubscriberExt, EnvFilter,
        };
        use std::sync::{Arc, Mutex};

        #[derive(Clone, Default)]
        struct Buffer(Arc<Mutex<Vec<u8>>>);
        impl std::io::Write for Buffer {
            fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(bytes);
                Ok(bytes.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }

        let buffer = Buffer::default();
        let writer = buffer.clone();
        // As Reth's `build_env_filter`: the default directive, then each of the operator's.
        let filter = filter.split(',').filter(|d| !d.is_empty()).fold(
            EnvFilter::builder().with_default_directive(LevelFilter::INFO.into()).parse_lossy(""),
            |filter, directive| filter.add_directive(directive.parse().unwrap()),
        );
        let layer = fmt::layer().with_ansi(false).with_writer(move || writer.clone());
        let subscriber =
            reth_tracing::tracing_subscriber::registry().with(layer.with_filter(filter));
        tracing::subscriber::with_default(subscriber, emit);
        let bytes = buffer.0.lock().unwrap().clone();
        String::from_utf8(bytes).unwrap()
    }

    #[test]
    fn the_default_filter_drops_the_status_line_and_keeps_the_startup_lines_of_reth_cli() {
        // The four forms of the line (Reth's `reth_node_events::node`), and a startup line.
        let out = printed(DEFAULT_STDOUT_FILTER, || {
            tracing::info!(target: "reth::cli", connected_peers = 13, latest_block = 7, "Status");
            tracing::info!(
                target: "reth::cli",
                connected_peers = 13,
                stage = "Execution",
                checkpoint = 7,
                "Status"
            );
            tracing::info!(target: "reth::cli", "Database opened");
            tracing::warn!(target: "reth::cli", connected_peers = 13, "a warning is shown");
            tracing::info!(target: "etc::node", "retc");
        });
        assert!(!out.contains("Status"), "{out}");
        assert!(out.contains("Database opened"), "{out}");
        assert!(out.contains("a warning is shown"), "{out}");
        assert!(out.contains("retc"), "{out}");
        // `--log.stdout.filter info` gives the line back.
        let out = printed("info", || {
            tracing::info!(target: "reth::cli", connected_peers = 13, "Status");
        });
        assert!(out.contains("Status"), "{out}");
    }

    #[test]
    fn the_default_applies_to_the_node_when_the_operator_gave_no_filter() {
        assert_eq!(stdout_filter_for(true, false, ""), DEFAULT_STDOUT_FILTER);
        assert_eq!(stdout_filter_for(false, false, ""), "");
    }

    #[test]
    fn a_filter_the_operator_gave_is_never_changed() {
        for is_node in [true, false] {
            for given in ["info", "debug,etc=trace", "", "reth_node_events::node=info"] {
                assert_eq!(stdout_filter_for(is_node, true, given), given);
            }
        }
    }

    #[test]
    fn the_cli_defaults_the_stdout_filter_of_the_node_only() {
        let node = try_parse_cli_from(["retc", "node"]).unwrap();
        assert_eq!(node.logs.log_stdout_filter, DEFAULT_STDOUT_FILTER);
        // The file log is Reth's: everything.
        assert_eq!(node.logs.log_file_filter, "debug");

        let import = try_parse_cli_from(["retc", "import", "--chain", "mordor", "a.rlp"]).unwrap();
        assert_eq!(import.logs.log_stdout_filter, "");
    }

    #[test]
    fn an_explicit_filter_replaces_the_default_wherever_it_is_given() {
        for args in [
            ["retc", "node", "--log.stdout.filter", "info"],
            ["retc", "--log.stdout.filter", "info", "node"],
        ] {
            let node = try_parse_cli_from(args).unwrap();
            assert_eq!(node.logs.log_stdout_filter, "info", "{args:?}");
        }
        let explicit = try_parse_cli_from(["retc", "node", "--log.stdout.filter", "etc=debug"]);
        assert_eq!(explicit.unwrap().logs.log_stdout_filter, "etc=debug");
        // Also the empty filter, which is Reth's own default.
        let empty = try_parse_cli_from(["retc", "node", "--log.stdout.filter="]);
        assert_eq!(empty.unwrap().logs.log_stdout_filter, "");
    }

    #[test]
    fn seal_checks_are_described() {
        let args = EtcArgs::default();
        assert_eq!(seal_checks(&args, false), "every seal");
        assert_eq!(seal_checks(&args, true), "every seal, none at or below the checkpoint");
        let sampled =
            EtcArgs { seal_check_interval: 100, seal_check_full_from: Some(5_000), ..args };
        assert_eq!(seal_checks(&sampled, false), "one in 100 below #5000, every one from it");
    }

    #[test]
    fn the_startup_lines_name_the_chain_its_id_and_its_genesis() {
        let genesis = B256::repeat_byte(0xa6);
        let args = EtcArgs::default();
        let lines = startup_lines(&MORDOR, genesis, Path::new("/data/63"), &args, false);
        assert!(lines[0].starts_with("Retc "), "{}", lines[0]);
        assert!(lines[0].contains("chain Mordor (id 63)"), "{}", lines[0]);
        assert!(lines[0].contains(&format!("genesis {genesis}")), "{}", lines[0]);
        assert_eq!(lines[1], "Datadir /data/63 | seal checks: every seal");
    }
}
