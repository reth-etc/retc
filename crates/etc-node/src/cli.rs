//! Retc's command line: Reth's own, shaped for Ethereum Classic, plus `fork-mark clear` (the
//! operator's way out of a fork mark the node cannot read, `ForkMarkError`) and `import-checked`
//! (Reth's `import` with the uncle ancestry rules), added through Reth's `SubCmd` extension point.
//! Both open the database as Reth's `db` commands do, so the datadir lock refuses them while a
//! node runs.
//!
//! [`command`] adjusts Reth's clap `Command` and [`parse_cli`] checks and completes the parsed
//! line, on Reth's public hooks only: Reth's names and hosts are replaced in the help texts;
//! flags that do not apply to a proof-of-work chain, or that Retc sets itself
//! ([`unsupported_flag`]), are refused by `retc node` ([`refused_flag`]; clap cannot remove an
//! argument, so each stays defined and hidden); `retc download` has no default source
//! ([`require_download_source`]); `--network-id` defaults to the chain spec's
//! ([`missing_network_id`]); the stdout filter of `retc node` is
//! [`crate::log`]'s.
//!
//! Design: `README.md`, "Running a node"; `docs/architecture/sync.md`, "Clearing an unreadable
//! fork mark".

use alloy_primitives::{hex, Bytes};
use clap::{
    builder::ValueParser, error::ErrorKind, parser::ValueSource, Arg, ArgAction, ArgMatches,
    Command, CommandFactory, FromArgMatches,
};
use etc_chainspec::{EtcChainSpec, EtcChainSpecParser, EtcHardforks, CLASSIC_CHAIN_ID};
use etc_consensus::EtcConsensus;
use etc_engine::{BACKFILL_THRESHOLD, MEMORY_BLOCK_BUFFER_TARGET, PERSISTENCE_BATCH};
use etc_evm::EtcEvmConfig;
use etc_sync::{fork_mark::ForkMarkStore, link::FORK_VERIFY_DEPTH};
use reth_chainspec::EthChainSpec;
use reth_cli_commands::{
    common::{AccessRights, Environment, EnvironmentArgs},
    import_core::{import_blocks_from_file, ImportConfig, ImportResult},
};
use reth_cli_runner::CliRunner;
use reth_config::Config;
use reth_cli_commands::download::DownloadDefaults;
use reth_ethereum_cli::{Cli, Commands, ExtendedCommand};
use reth_ethereum_primitives::EthPrimitives;
use reth_provider::{providers::ProviderNodeTypes, ChainSpecProvider, ProviderFactory};
use reth_node_core::args::{
    DefaultDiscoveryArgs, DefaultEngineValues, DefaultLogArgs, DefaultPruningValues,
    DefaultRpcServerArgs, DefaultTxPoolValues,
};
use reth_prune::{PruneMode, PruneModes, MINIMUM_UNWIND_SAFE_DISTANCE};
use reth_rpc_server_types::DefaultRpcModuleValidator;
use reth_transaction_pool::TXPOOL_SUBPOOL_MAX_TXS_DEFAULT;
use std::{
    ffi::OsString,
    io::{self, Write},
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tracing::{info, warn};

use crate::{
    install_ancestor_lookup,
    log::{stdout_filter_for, DEFAULT_STDOUT_FILTER},
    EtcArgs, EtcNode, CLIENT_NAME,
};

/// Retc's CLI: Reth's, with Retc's own subcommands (Reth's `SubCmd` extension point).
pub type EtcCli = Cli<EtcChainSpecParser, EtcArgs, DefaultRpcModuleValidator, EtcCommands>;

/// Retc's own subcommands.
#[derive(Debug, clap::Subcommand)]
pub enum EtcCommands {
    /// Operator access to the backfill's fork mark
    #[command(name = "fork-mark")]
    ForkMark(ForkMarkCommand),
    /// `import` with the uncle ancestry rules, which Reth's `import` skips
    #[command(name = "import-checked")]
    ImportChecked(ImportCheckedCommand),
}

impl ExtendedCommand for EtcCommands {
    fn execute(self, runner: CliRunner) -> eyre::Result<()> {
        let rt = runner.runtime();
        match self {
            Self::ForkMark(cmd) => runner.run_blocking_until_ctrl_c(async move { cmd.execute(rt) }),
            Self::ImportChecked(cmd) => runner.run_blocking_until_ctrl_c(cmd.execute(rt)),
        }
    }
}

/// `retc import-checked`: Reth's `import`, whose consensus has the database for the uncle ancestry
/// rules (Reth's own builds it from the chain spec alone and skips them). The flags are Reth's,
/// without `--no-state`: the ancestry rules run in the Execution stage's post-execution
/// validation.
#[derive(Debug, clap::Parser)]
pub struct ImportCheckedCommand {
    #[command(flatten)]
    env: EnvironmentArgs<EtcChainSpecParser>,

    /// Chunk byte length to read from file.
    #[arg(long, value_name = "CHUNK_LEN")]
    chunk_len: Option<u64>,

    /// Fails when an invalid block is met, instead of stopping at the last valid block.
    #[arg(long)]
    fail_on_invalid_block: bool,

    /// The path(s) to block file(s) for import, imported in order.
    #[arg(value_name = "IMPORT_PATH", required = true, num_args = 1..)]
    paths: Vec<PathBuf>,
}

impl ImportCheckedCommand {
    async fn execute(self, runtime: reth_tasks::Runtime) -> eyre::Result<()> {
        let Environment { provider_factory, config, .. } =
            self.env.init::<EtcNode>(AccessRights::RW, runtime.clone())?;
        let consensus = Arc::new(EtcConsensus::new(provider_factory.chain_spec()));
        let import_config = ImportConfig {
            no_state: false,
            chunk_len: self.chunk_len,
            fail_on_invalid_block: self.fail_on_invalid_block,
        };
        import_checked(&self.paths, import_config, provider_factory, &config, consensus, runtime)
            .await?;
        Ok(())
    }
}

/// Imports the block files `paths` as Reth's `ImportCommand::execute` does, after installing on
/// `consensus` the ancestor lookup over `factory`: the Bodies stage persists the blocks before
/// the Execution stage validates them, so the uncle rules read their ancestors from the database,
/// as on the node. Returns the result of each file; an invalid block stops the import (the error
/// is in the pipeline's log; `--fail-on-invalid-block` turns the stop into a failure).
pub async fn import_checked<N>(
    paths: &[PathBuf],
    import_config: ImportConfig,
    factory: ProviderFactory<N>,
    config: &Config,
    consensus: Arc<EtcConsensus<EtcChainSpec>>,
    runtime: reth_tasks::Runtime,
) -> eyre::Result<Vec<ImportResult>>
where
    N: ProviderNodeTypes<Primitives = EthPrimitives, ChainSpec = EtcChainSpec>,
{
    // Without the Execution stage nothing calls the post-execution validation that holds the
    // uncle ancestry rules, and the import would be Reth's unchecked one.
    eyre::ensure!(
        !import_config.no_state,
        "import-checked needs the Execution stage: the uncle ancestry rules run in its \
         post-execution validation, so `no_state` would skip them"
    );
    install_ancestor_lookup(&consensus, factory.clone());
    let evm = EtcEvmConfig::new(factory.chain_spec());
    let mut results = Vec::with_capacity(paths.len());
    for path in paths {
        info!(target: "etc::import", path = %path.display(), "importing file");
        let result = import_blocks_from_file(
            path,
            import_config.clone(),
            factory.clone(),
            config,
            evm.clone(),
            consensus.clone(),
            runtime.clone(),
        )
        .await?;
        let stopped = result.stopped_on_invalid_block;
        if stopped {
            // As Reth: the database stays at the last valid block, the later files are not read.
            warn!(target: "etc::import", bad_block = ?result.bad_block, path = %path.display(),
                "stopped at an invalid block");
        }
        eyre::ensure!(
            result.is_successful(),
            "chain partially imported from {}: {}/{} blocks, {}/{} transactions",
            path.display(),
            result.total_imported_blocks,
            result.total_decoded_blocks,
            result.total_imported_txns,
            result.total_decoded_txns
        );
        results.push(result);
        if stopped {
            break;
        }
    }
    Ok(results)
}

/// `retc fork-mark`
#[derive(Debug, clap::Parser)]
pub struct ForkMarkCommand {
    #[command(flatten)]
    env: EnvironmentArgs<EtcChainSpecParser>,

    #[command(subcommand)]
    command: ForkMarkSubcommand,
}

#[derive(Debug, clap::Subcommand)]
enum ForkMarkSubcommand {
    /// Deletes a fork mark this build cannot read
    #[command(long_about = CLEAR_ABOUT)]
    Clear {
        /// Skips the confirmation
        #[arg(short, long)]
        force: bool,
    },
}

/// The loss, in one place for `--help` and the prompt.
macro_rules! warning {
    () => {
        "WARNING: the fork mark records that the node was unwound for a fork that may not have \
         beaten the head it replaced. Without it, a node resting on such a fork's prefix keeps \
         that lighter chain as its head: invariant I1 (docs/architecture/sync.md) is not \
         protected for that fork. The base of an unreadable mark is unknown. Before clearing, \
         compare the hash of the `Finish` block with a trusted reference \
         (docs/architecture/sync.md, 'Clearing an unreadable fork mark'); if it differs, \
         `retc stage unwind --datadir <dir> --chain <chain> to-block <highest matching block>` \
         first."
    };
}

const CLEAR_ABOUT: &str = concat!(
    "Deletes a fork mark this build cannot read.\n\n",
    warning!(),
    "\n\nA mark this build can read is never cleared: the node settles it at startup. Needs the \
     datadir to itself: it fails while a node runs on it."
);

const WARNING: &str = warning!();

/// What `clear_unreadable` did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Cleared {
    /// There was no mark.
    Absent,
    /// There is a mark and it was not removed: the operator declined.
    Kept,
    /// The unreadable mark was removed.
    Removed,
}

impl ForkMarkCommand {
    fn execute(self, runtime: reth_tasks::Runtime) -> eyre::Result<()> {
        let ForkMarkSubcommand::Clear { force } = self.command;
        // As `retc db`: a wrong `--datadir` must not create a database.
        let data_dir = self.env.datadir.clone().resolve_datadir(self.env.chain.chain());
        eyre::ensure!(
            data_dir.data_dir().is_dir(),
            "Datadir does not exist: {:?}",
            data_dir.data_dir()
        );
        eyre::ensure!(
            data_dir.db().is_dir(),
            "Database does not exist: {:?}",
            data_dir.db()
        );
        // Inconsistent: Reth's heal-unwind is left to the node's own launch.
        let env = self.env.init::<EtcNode>(AccessRights::RwInconsistent, runtime)?;
        clear_unreadable(&env.provider_factory, force, confirm, &mut io::stdout())?;
        Ok(())
    }
}

/// `retc db drop`'s prompt: anything but `y` declines, an empty or closed stdin included.
fn confirm() -> bool {
    print!("Remove the fork mark? (y/N): ");
    let _ = io::stdout().flush();
    let mut input = String::new();
    io::stdin().read_line(&mut input).expect("Failed to read line");
    input.trim().eq_ignore_ascii_case("y")
}

/// Removes the fork mark when this build cannot read it and the operator agrees. A readable mark
/// is refused: the node settles it itself.
pub(crate) fn clear_unreadable<N: ProviderNodeTypes>(
    factory: &reth_provider::ProviderFactory<N>,
    force: bool,
    confirm: impl FnOnce() -> bool,
    out: &mut impl Write,
) -> eyre::Result<Cleared> {
    match ForkMarkStore::inspect(factory)? {
        None => {
            writeln!(out, "no fork mark is stored")?;
            Ok(Cleared::Absent)
        }
        Some((_, Ok(mark))) => eyre::bail!(
            "the fork mark {mark:?} is readable: the node settles it at startup; nothing to clear"
        ),
        Some((bytes, Err(error))) => {
            writeln!(out, "fork mark bytes: 0x{}", hex::encode(&bytes))?;
            writeln!(out, "{error}")?;
            writeln!(out, "{WARNING}")?;
            if !force && !confirm() {
                writeln!(out, "aborted")?;
                return Ok(Cleared::Kept);
            }
            ForkMarkStore::clear(factory)?;
            writeln!(out, "fork mark removed")?;
            Ok(Cleared::Removed)
        }
    }
}

// ---------------------------------------------------------------------------------------------
// The command: Reth's, adjusted for Ethereum Classic.
// ---------------------------------------------------------------------------------------------

/// The one-line description under `retc --help` and in the first line of every help of the root
/// command (Reth's derive says `Reth`).
pub const ABOUT: &str = "Retc, an Ethereum Classic node";

/// The id clap gives `LogArgs::log_stdout_filter`.
const STDOUT_FILTER_ID: &str = "log_stdout_filter";

/// What Retc tells about the data root: its directory name is still Reth's.
const DATADIR_HELP: &str = "The path to the data dir for all Retc files and subdirectories.";

const DATADIR_LONG_HELP: &str = "\
The path to the data dir for all Retc files and subdirectories.\n\n\
Retc keeps Reth's directory layout: when no path is given, the node's files are in \
`reth/<CHAIN_ID>/` of the OS-specific data directory (the chain id is 61 for classic, 63 for \
mordor):\n\n\
- Linux: `$XDG_DATA_HOME/reth/<CHAIN_ID>/` or `$HOME/.local/share/reth/<CHAIN_ID>/`\n\
- Windows: `{FOLDERID_RoamingAppData}/reth/<CHAIN_ID>/`\n\
- macOS: `$HOME/Library/Application Support/reth/<CHAIN_ID>/`\n\n\
With a path, the files are in `<DATA_DIR>/<CHAIN_ID>/`.";

const JWT_HELP: &str = "\
Path to a JWT secret to use for the authenticated engine-API RPC server, which `retc node` does \
not start unless `--disable-auth-server=false` is given (Retc has no consensus layer).";

const JWT_LONG_HELP: &str = "\
Path to a JWT secret to use for the authenticated engine-API RPC server, which `retc node` does \
not start unless `--disable-auth-server=false` is given (Retc has no consensus layer).\n\n\
When the server runs and no path is given, a secret is generated and stored in the datadir under \
`<DIR>/<CHAIN_ID>/jwt.hex`, for classic `~/.local/share/reth/61/jwt.hex` on Linux by default.";

const DISABLE_AUTH_HELP: &str = "\
Disable the auth/engine API server. On by default: Retc has no consensus layer, and the server \
would serve an empty `engine` namespace. `--disable-auth-server=false` starts it.";

const AUTH_IPC_PATH_HELP: &str = "Path for the auth IPC socket/pipe. Explicit paths are used \
unchanged.";

const AUTH_IPC_PATH_LONG_HELP: &str = "\
Path for the auth IPC socket/pipe. Explicit paths are used unchanged.

If omitted, uses `/tmp/retc_engine_api.ipc`, with `-<instance>` appended when `--instance` is set.";

const MINIMAL_FEE_HELP: &str = "\
Minimum gas price (fee cap) the transaction pool accepts from peers, in wei. The default is 1; \
transactions sent through the node's RPC may pay less.";

const DISABLE_DISCV5_HELP: &str = "\
Disable Discv5 discovery. On by default: the Ethereum Classic bootnodes do not answer Discv5. \
`--disable-discv5-discovery=false` or `--enable-discv5-discovery` enables it.";

const ENABLE_DISCV5_HELP: &str = "Enable Discv5 discovery, which `retc` disables by default.";

const NETWORK_ID_HELP: &str = "\
Network ID for P2P connections, which `Status` carries. Defaults to the chain's network id: 1 \
for classic, 7 for mordor (a genesis file's `networkId`, else its chain id).";

const REQUIRED_BLOCK_HASHES_HELP: &str = "\
Comma separated `block_number=hash` pairs the chain must hold: a chain, block or peer that shows \
another block at one of these numbers is refused. A bare hash means block 0 and must be the \
genesis hash.";

const GAS_LIMIT_HELP: &str = "\
Gas limit that mined blocks vote toward; also `--miner.gaslimit`. The default is 8000000 when \
the chain id is 61 or 63 (classic, mordor, or a genesis file with either id) and 30000000 \
otherwise.";

const SNAPSHOT_CHAIN_ID_HELP: &str = "\
Chain ID: 61 (classic) or 63 (mordor).";

/// The long help of `retc download -u`, which Reth generates from a list of snapshot hosts.
const DOWNLOAD_LONG_HELP: &str = "\
Specify a snapshot URL.\n\n\
No Ethereum Classic snapshot host is published, so `retc download` has no default source: it \
never contacts one unless you name it. Name a source with -u <URL> (one archive), \
--manifest-url <URL> or --manifest-path <PATH> (a modular snapshot manifest).\n\n\
Local file:// URLs are also supported for extracting snapshots from disk.";

/// The about line of `retc download`.
const DOWNLOAD_ABOUT: &str = "Download a snapshot from a source you name (there is no default \
source for Ethereum Classic)";

/// What `retc download` says without a source.
const NO_SNAPSHOT_SOURCE: &str = "\
there is no default snapshot source for Ethereum Classic: no snapshot host is published, and \
`retc download` never contacts Reth's snapshot servers\n\n\
name a source with one of:\n\
\t--manifest-url <URL>\n\
\t--manifest-path <PATH>\n\
\t-u <SNAPSHOT-URL>";

/// What `retc download --list` says: it lists the snapshots of a host.
const NO_SNAPSHOT_LISTING: &str = "\
--list queries a snapshot host, and no Ethereum Classic snapshot host is published, so there is \
nothing to list\n\n\
name a source to download from with one of:\n\
\t--manifest-url <URL>\n\
\t--manifest-path <PATH>\n\
\t-u <SNAPSHOT-URL>";

/// Retc's clap `Command`: Reth's, for [`EtcCli`], with the adjustments of the module docs. Every
/// adjustment is made with clap's builder methods on the command Reth's derive generates, so it
/// holds for whatever Reth defines at the pinned revision, and a test per rule checks it.
pub fn command() -> Command {
    let command = EtcCli::command().about(ABOUT);
    let commands: Vec<String> =
        command.get_subcommands().map(|sub| sub.get_name().to_owned()).collect();
    let command = map_tree(command, &|arg| describe(arg, &commands));
    let command = map_command_text(command, &commands);
    command
        .mut_arg(STDOUT_FILTER_ID, |arg| {
            arg.help(STDOUT_FILTER_HELP)
                .long_help(stdout_filter_long_help())
                .hide_default_value(true)
        })
        .mut_subcommand("node", hide_unsupported_flags)
        .mut_subcommand("download", shape_download)
        .mut_subcommand("snapshot-manifest", |sub| {
            sub.mut_arg("chain_id", |arg| {
                arg.default_value(CLASSIC_CHAIN_ID.to_string()).help(SNAPSHOT_CHAIN_ID_HELP)
            })
        })
}

const STDOUT_FILTER_HELP: &str = "\
The filter to use for logs written to stdout. `retc node` has its own default; the file log is \
not affected.";

fn stdout_filter_long_help() -> String {
    format!(
        "The filter to use for logs written to stdout.\n\n\
         The default of `retc node` is Retc's own filter, which silences Reth's per-commit and \
         per-stage lines that Retc's progress lines replace: `{DEFAULT_STDOUT_FILTER}`. Any \
         filter given, `--log.stdout.filter info` for instance, is used as given. The other \
         commands have no default filter. The log file (`--log.file.filter`) is not affected."
    )
}

/// Applies `f` to every argument of `command` and of its subcommands, recursively.
fn map_tree(command: Command, f: &dyn Fn(Arg) -> Arg) -> Command {
    let ids: Vec<_> = command.get_arguments().map(|arg| arg.get_id().clone()).collect();
    let mut command = ids.into_iter().fold(command, |command, id| command.mut_arg(id, f));
    let names: Vec<String> =
        command.get_subcommands().map(|sub| sub.get_name().to_owned()).collect();
    for name in names {
        command = command.mut_subcommand(name, |sub| map_tree(sub, f));
    }
    command
}

/// Applies `f` to the `Command` of the argument ids of `command` for which `pick` says so.
fn map_where(command: Command, pick: &dyn Fn(&Arg) -> bool, f: &dyn Fn(Arg) -> Arg) -> Command {
    let ids: Vec<_> =
        command.get_arguments().filter(|arg| pick(arg)).map(|arg| arg.get_id().clone()).collect();
    ids.into_iter().fold(command, |command, id| command.mut_arg(id, f))
}

/// `text` with the invocations of Reth's commands (`reth db`, `reth node`, ...) naming Retc's.
fn retcify(text: &str, commands: &[String]) -> String {
    let text = text
        .replace("non-reth processes", "non-Retc processes")
        .replace("all reth files", "all Retc files")
        .replace("want reth to", "want Retc to");
    commands.iter().fold(text, |text, name| {
        text.replace(&format!("reth {name}"), &format!("retc {name}"))
    })
}

/// The texts of one argument: the paths and values Retc does differently from Reth, and the
/// invocations of Reth's commands in the others.
fn describe(arg: Arg, commands: &[String]) -> Arg {
    match arg.get_long() {
        Some("datadir") => arg.help(DATADIR_HELP).long_help(DATADIR_LONG_HELP),
        Some("authrpc.jwtsecret") => arg.help(JWT_HELP).long_help(JWT_LONG_HELP),
        Some("auth-ipc.path") => arg.help(AUTH_IPC_PATH_HELP).long_help(AUTH_IPC_PATH_LONG_HELP),
        Some("txpool.minimal-protocol-fee") => arg.help(MINIMAL_FEE_HELP).long_help(None),
        Some("network-id") => arg.help(NETWORK_ID_HELP).long_help(None),
        Some("builder.gaslimit") => arg.help(GAS_LIMIT_HELP).long_help(None),
        Some("required-block-hashes") => arg.help(REQUIRED_BLOCK_HASHES_HELP).long_help(None),
        Some("disable-auth-server") => switchable(arg).help(DISABLE_AUTH_HELP),
        Some("disable-discv5-discovery") => {
            switchable(arg).help(DISABLE_DISCV5_HELP).default_value_if(
                "enable_discv5_discovery",
                "true",
                Some("false"),
            )
        }
        Some("enable-discv5-discovery") => {
            arg.hide(false).help(ENABLE_DISCV5_HELP).long_help(None)
        }
        _ => {
            let help = arg.get_help().map(|help| retcify(&help.to_string(), commands));
            let long = arg.get_long_help().map(|help| retcify(&help.to_string(), commands));
            let arg = match help {
                Some(help) => arg.help(help),
                None => arg,
            };
            match long {
                Some(long) => arg.long_help(long),
                None => arg,
            }
        }
    }
}

/// The `about` and `long_about` of the subcommands, with [`retcify`].
fn map_command_text(command: Command, commands: &[String]) -> Command {
    let about = command.get_about().map(|text| retcify(&text.to_string(), commands));
    let long = command.get_long_about().map(|text| retcify(&text.to_string(), commands));
    let mut command = match about {
        Some(about) => command.about(about),
        None => command,
    };
    if let Some(long) = long {
        command = command.long_about(long);
    }
    let names: Vec<String> =
        command.get_subcommands().map(|sub| sub.get_name().to_owned()).collect();
    for name in names {
        command = command.mut_subcommand(name, |sub| map_command_text(sub, commands));
    }
    command
}

/// A boolean flag that Reth declares as `SetTrue` and Retc defaults to true: it takes
/// `--flag=false` too, as Reth's own `--resumable` does.
fn switchable(arg: Arg) -> Arg {
    arg.action(ArgAction::Set)
        .value_parser(ValueParser::bool())
        .num_args(0..=1)
        .value_name("BOOL")
        .require_equals(true)
        .default_missing_value("true")
}

// ---------------------------------------------------------------------------------------------
// Flags that mean nothing on a proof-of-work chain.
// ---------------------------------------------------------------------------------------------

/// What replaces dev mode, in the refusal of `--dev`, `--auto-mine` and `--dev.*`.
macro_rules! dev_replacement {
    () => {
        "for a private proof-of-work network use `--chain <genesis.json> --mine \
         --miner.etherbase <ADDRESS> --miner.threads <N>`, with a low `minimumDifficulty` in the \
         genesis `config` for fast blocks (in a genesis without the ETC fork keys of the Ethereum \
         Classic genesis format, which ignores it)"
    };
}

/// Why `retc node` does not accept the flag `long`, or `None` when it accepts it. The reason is
/// the tail of the error the flag gets; each is checked against Reth's source at the pinned
/// revision.
pub fn unsupported_flag(long: &str) -> Option<&'static str> {
    let reason = match long {
        "dev" => concat!(
            "dev mode selects Reth's local proof-of-authority chain, which is not an Ethereum \
             Classic chain; ",
            dev_replacement!()
        ),
        "debug.etherscan" | "debug.rpc-consensus-url" => {
            "it points a fake consensus client at a remote block source, which Retc does not have"
        }
        "debug.skip-fcu" | "debug.skip-new-payload" => {
            "it skips the engine messages of the proof-of-work driver, and the node would drop \
             its own blocks"
        }
        "prune.receipts.pre-merge" | "prune.bodies.pre-merge" => {
            "there is no merge block on Ethereum Classic, so there is nothing to prune up to"
        }
        "rpc.force-blob-sidecar-upcasting" | "txpool.disable-blobs-support" => {
            "EIP-4844 blob transactions do not exist on Ethereum Classic"
        }
        "engine.backfill-threshold" => {
            "Retc sets the backfill threshold itself, to the driver's near-head limit"
        }
        "snap.v2" => {
            "snap/2 needs block access lists, which Ethereum Classic does not have; Retc's \
             network offers eth/66 to eth/68 only"
        }
        _ if long.starts_with("dev.") => {
            concat!("dev mode selects Reth's local proof-of-authority chain; ", dev_replacement!())
        }
        // Reth's `--builder.gaslimit` (alias `--miner.gaslimit`) is the miner's gas limit target.
        "builder.gaslimit" => return None,
        _ if long.starts_with("builder.") => {
            "nothing builds a block on request: Retc has no consensus layer to ask for one"
        }
        _ if long.starts_with("rollup.") => "rollup flags are not an Ethereum Classic feature",
        _ if long.starts_with("blobpool.") || long.starts_with("txpool.blob") => {
            "EIP-4844 blob transactions do not exist on Ethereum Classic"
        }
        _ => return None,
    };
    Some(reason)
}

/// Hides the flags of [`unsupported_flag`] from `retc node --help`.
fn hide_unsupported_flags(node: Command) -> Command {
    let unsupported =
        |arg: &Arg| arg.get_long().is_some_and(|long| unsupported_flag(long).is_some());
    map_where(node, &unsupported, &|arg| arg.hide(true))
}

/// The first flag of [`unsupported_flag`] that the matches of `retc node` hold from the command
/// line or from an environment variable, with the error message it gets. A default does not
/// count.
fn refused_flag(matches: &ArgMatches, node: &Command) -> Option<String> {
    let (name, node_matches) = matches.subcommand()?;
    if name != "node" {
        return None;
    }
    node.get_arguments().find_map(|arg| {
        let long = arg.get_long()?;
        let reason = unsupported_flag(long)?;
        let source = node_matches.value_source(arg.get_id().as_str());
        let given = matches!(source, Some(ValueSource::CommandLine | ValueSource::EnvVariable));
        given.then(|| refusal(long, reason))
    })
}

/// The message of the error for the unsupported flag `--long`.
fn refusal(long: &str, reason: &str) -> String {
    format!("--{long} is not supported: {reason}")
}

// ---------------------------------------------------------------------------------------------
// `retc download`: no default source.
// ---------------------------------------------------------------------------------------------

/// The defaults of `retc download`: no known snapshot, no host (Reth's point at third-party
/// hosts for Ethereum mainnet). When an Ethereum Classic snapshot host exists, append
/// `.with_snapshot_source_url(..)` here and delete [`require_download_source`] and its call in
/// [`parse_from`].
fn download_defaults() -> DownloadDefaults {
    DownloadDefaults {
        available_snapshots: Vec::new(),
        default_base_url: "".into(),
        default_chain_aware_base_url: None,
        snapshot_api_url: "".into(),
        long_help: Some(DOWNLOAD_LONG_HELP.to_owned()),
        full_preset_includes_rocksdb_indices: false,
    }
}

/// Hides `--list` (it lists a host's snapshots, and there is none) and rewrites `download`'s about.
fn shape_download(download: Command) -> Command {
    download.about(DOWNLOAD_ABOUT).mut_arg("list", |arg| arg.hide(true))
}

/// Refuses `retc download` without a source. With no `-u`, `--manifest-url` or `--manifest-path`
/// Reth discovers a snapshot at the host of its defaults, and `--list` asks it; Retc has none
/// ([`download_defaults`]), so the command line is refused here, before Reth reads anything.
fn require_download_source(matches: &ArgMatches) -> Option<&'static str> {
    let (name, download) = matches.subcommand()?;
    if name != "download" {
        return None;
    }
    let given = |id: &str| download.value_source(id) == Some(ValueSource::CommandLine);
    if ["url", "manifest_url", "manifest_path"].into_iter().any(given) {
        return None;
    }
    Some(if given("list") { NO_SNAPSHOT_LISTING } else { NO_SNAPSHOT_SOURCE })
}

// ---------------------------------------------------------------------------------------------
// The network id of the commands that build Reth's network configuration.
// ---------------------------------------------------------------------------------------------

/// The network id to give `--network-id` when the command line did not: the chain spec's, in the
/// commands that build Reth's `NetworkConfig` themselves (`p2p header`, `p2p body`, `stage run`),
/// which would otherwise send the chain id (61 or 63) in the `eth` `Status` where `retc node`
/// sends the network id (1 for classic, 7 for mordor). `None` when the command has no
/// `--network-id`, the operator gave it, or the command is `node`.
fn missing_network_id(command: &Command, matches: &ArgMatches) -> Option<u64> {
    let (mut command, mut leaf) = (command, matches);
    let mut node = false;
    while let Some((name, sub)) = leaf.subcommand() {
        command = command.find_subcommand(name)?;
        node = name == "node";
        leaf = sub;
    }
    // The matches hold no id for an argument that has no value, so the command says whether the
    // leaf has the flag.
    let has_flag = command.get_arguments().any(|arg| arg.get_id() == "network_id");
    if node || !has_flag || !matches!(leaf.try_get_one::<u64>("network_id"), Ok(None)) {
        return None;
    }
    let spec = leaf.try_get_one::<Arc<EtcChainSpec>>("chain").ok()??;
    Some(spec.network_id())
}

/// `args` with `--network-id <id>` added at the end, before a `--` if there is one.
fn with_network_id(args: &[OsString], id: u64) -> Vec<OsString> {
    let mut args = args.to_vec();
    let at = args.iter().position(|arg| arg == "--").unwrap_or(args.len());
    args.splice(at..at, [OsString::from("--network-id"), OsString::from(id.to_string())]);
    args
}

// ---------------------------------------------------------------------------------------------
// Parsing.
// ---------------------------------------------------------------------------------------------

/// Parses the command line, applying the rules of the module docs. Exits with clap's message on a
/// bad command line, as `Cli::parse` does: `retc` with no command prints the help and exits 2.
pub fn parse_cli() -> EtcCli {
    parse_from(std::env::args_os().collect()).unwrap_or_else(|err| err.exit())
}

/// Like [`parse_cli`] for a given command line, which does not exit.
pub fn try_parse_cli_from<I, T>(args: I) -> Result<EtcCli, clap::Error>
where
    I: IntoIterator<Item = T>,
    T: Into<OsString> + Clone,
{
    parse_from(args.into_iter().map(Into::into).collect())
}

fn parse_from(args: Vec<OsString>) -> Result<EtcCli, clap::Error> {
    let command = command();
    let matches = match command.clone().try_get_matches_from(&args) {
        Ok(matches) => matches,
        // Reth's `--dev` also sets `--chain dev`, which no chain parser of Retc knows, and a
        // flag without its value does not parse: the line is refused for the unsupported flag,
        // not for what it implies.
        Err(err) if err.use_stderr() => {
            let node = command.find_subcommand("node").unwrap();
            let refused = unsupported_flag_in(&args, node);
            return Err(refused.map_or(err, |message| refuse(&args, &message)));
        }
        Err(err) => return Err(err),
    };
    let matches = match missing_network_id(&command, &matches) {
        Some(id) => command.clone().try_get_matches_from(with_network_id(&args, id))?,
        None => matches,
    };
    if let Some(message) = refused_flag(&matches, command.find_subcommand("node").unwrap()) {
        return Err(refuse(&args, &message));
    }
    // The day a snapshot host exists (`download_defaults`), this check goes.
    if let Some(message) = require_download_source(&matches) {
        let kind = ErrorKind::MissingRequiredArgument;
        return Err(usage_error(&args, &["download"], kind, message));
    }
    from_matches(&matches)
}

/// The value of `--miner.extradata`: the raw bytes of the text. The length is checked by
/// `MiningConfig::new`.
pub(crate) fn parse_extra_data(value: &str) -> Result<Bytes, String> {
    Ok(Bytes::copy_from_slice(value.as_bytes()))
}

/// The value of `--miner.gasprice`: a decimal or a `0x`-prefixed hexadecimal number of wei.
pub(crate) fn parse_gas_price(value: &str) -> Result<u128, String> {
    let parsed = match value.strip_prefix("0x").or_else(|| value.strip_prefix("0X")) {
        Some(hex) => u128::from_str_radix(hex, 16),
        None => value.parse(),
    };
    parsed.map_err(|err| format!("invalid gas price {value:?}: {err}"))
}

/// A duration in Go's syntax: a signed sequence of numbers with units (`ns`, `us`, `µs`, `ms`,
/// `s`, `m`, `h`) such as `2s`, `1.5s` or `1m30s`; a bare `0` is allowed. A negative value is
/// zero, which the miner raises to its minimum.
pub(crate) fn parse_duration(value: &str) -> Result<Duration, String> {
    let invalid = || format!("invalid duration {value:?}");
    let (negative, mut rest) = match value.as_bytes().first() {
        Some(b'-') => (true, &value[1..]),
        Some(b'+') => (false, &value[1..]),
        _ => (false, value),
    };
    if rest == "0" {
        return Ok(Duration::ZERO);
    }
    if rest.is_empty() {
        return Err(invalid());
    }
    let mut seconds = 0.0_f64;
    while !rest.is_empty() {
        let number_len = rest.find(|c: char| !c.is_ascii_digit() && c != '.').unwrap_or(rest.len());
        let (number, tail) = rest.split_at(number_len);
        let unit_len = tail.find(|c: char| c.is_ascii_digit() || c == '.').unwrap_or(tail.len());
        let (unit, next) = tail.split_at(unit_len);
        let scale = match unit {
            "ns" => 1e-9,
            "us" | "µs" | "μs" => 1e-6,
            "ms" => 1e-3,
            "s" => 1.0,
            "m" => 60.0,
            "h" => 3600.0,
            _ => return Err(format!("{}: use units of ns, us, ms, s, m or h, as 2s", invalid())),
        };
        if number.is_empty() || number == "." {
            return Err(invalid());
        }
        seconds = number.parse::<f64>().map_err(|_| invalid())?.mul_add(scale, seconds);
        rest = next;
    }
    if negative {
        return Ok(Duration::ZERO);
    }
    Duration::try_from_secs_f64(seconds).map_err(|_| invalid())
}

/// The error message for the first unsupported flag among `args` of a `node` command line, for
/// the lines that do not parse. A flag's aliases (`--auto-mine` for `--dev`) count as the flag.
fn unsupported_flag_in(args: &[OsString], node: &Command) -> Option<String> {
    let args: Vec<_> = args.iter().filter_map(|arg| arg.to_str()).collect();
    args.contains(&"node").then_some(())?;
    let before_separator = args.iter().take_while(|arg| **arg != "--");
    before_separator.filter_map(|arg| arg.strip_prefix("--")).find_map(|name| {
        let name = name.split('=').next().unwrap_or(name);
        let long = node
            .get_arguments()
            .find(|arg| {
                arg.get_long() == Some(name)
                    || arg.get_all_aliases().is_some_and(|aliases| aliases.contains(&name))
            })?
            .get_long()?;
        unsupported_flag(long).map(|reason| refusal(long, reason))
    })
}

/// The `UnknownArgument` error of an unsupported flag, as clap words one it does not know.
fn refuse(args: &[OsString], message: &str) -> clap::Error {
    usage_error(args, &["node"], ErrorKind::UnknownArgument, message)
}

/// A clap error for the command at `path`, with its usage line.
fn usage_error(args: &[OsString], path: &[&str], kind: ErrorKind, message: &str) -> clap::Error {
    let bin = args.first().map(PathBuf::from);
    let bin = bin.as_deref().and_then(Path::file_name).and_then(|name| name.to_str());
    let mut root = command().bin_name(bin.unwrap_or(CLIENT_NAME));
    root.build();
    let mut command = &mut root;
    for name in path {
        command = command.find_subcommand_mut(name).expect("a subcommand of Retc's command");
    }
    command.error(kind, message)
}

fn from_matches(matches: &ArgMatches) -> Result<EtcCli, clap::Error> {
    let mut cli = EtcCli::from_arg_matches(matches)?;
    // The flag is global: given before or after the subcommand, one of the matches has it.
    let given = std::iter::successors(Some(matches), |matches| {
        matches.subcommand().map(|(_, sub)| sub)
    })
    .any(|matches| {
        matches.try_contains_id(STDOUT_FILTER_ID).unwrap_or(false)
            && matches.value_source(STDOUT_FILTER_ID) == Some(ValueSource::CommandLine)
    });
    let is_node = matches!(cli.command, Commands::Node(_));
    cli.logs.log_stdout_filter = stdout_filter_for(is_node, given, &cli.logs.log_stdout_filter);
    Ok(cli)
}

// ---------------------------------------------------------------------------------------------
// Process-global defaults.
// ---------------------------------------------------------------------------------------------

/// Sets Reth's process-global defaults to Retc's. [`crate::init_identity`] calls it; it must run
/// before anything builds a clap `Command` (the defaults are read then).
///
/// - IPC paths `/tmp/retc.ipc` and `/tmp/retc_engine_api.ipc`: Reth's collide with a real `reth`;
/// - no auth server (no consensus layer) and no Discv5 (the ETC bootnodes do not answer it);
/// - log file `retc.log`, a minimum pool gas price of 1 wei;
/// - no per-sender cap below a sub-pool's size: the reference behaviour caps a sender's
///   executable transactions only when the pool is full, and a reorg re-injects them all;
/// - the engine's persistence threshold, memory block buffer and backfill threshold that
///   `engine_tree_config` applies: the parsed defaults are the values in use, and `--help` prints
///   only the persistence threshold (the buffer flag has no clap default, the backfill flag is
///   hidden);
/// - no snapshot source for `retc download` ([`download_defaults`]).
pub(crate) fn init_defaults() {
    let _ = DefaultRpcServerArgs::default()
        .with_ipcpath("/tmp/retc.ipc".to_owned())
        .with_auth_ipc_path("/tmp/retc_engine_api.ipc".to_owned())
        .with_disable_auth_server(true)
        .try_init();
    let _ = DefaultLogArgs::default().with_log_file_name("retc.log".to_owned()).try_init();
    let _ = DefaultDiscoveryArgs::default().with_disable_discv5_discovery(true).try_init();
    let _ = DefaultTxPoolValues::default()
        .with_minimal_protocol_basefee(1)
        .with_max_account_slots(TXPOOL_SUBPOOL_MAX_TXS_DEFAULT)
        .try_init();
    let _ = DefaultEngineValues::default()
        .with_persistence_threshold(MEMORY_BLOCK_BUFFER_TARGET + PERSISTENCE_BATCH)
        .with_memory_block_buffer_target(MEMORY_BLOCK_BUFFER_TARGET)
        .with_backfill_run_threshold(BACKFILL_THRESHOLD)
        .try_init();
    let _ = download_defaults().try_init();
    let _ = pruning_defaults().try_init();
}

/// The modes of `--full` and `--minimal` on a proof-of-work chain. Reth's presets keep history
/// for the proof-of-stake epochs (10,064 blocks); Retc keeps every segment an unwind reads for
/// [`FORK_VERIFY_DEPTH`] (90,000) blocks, so a pruned node performs the reorgs an unpruned one
/// does. A deeper fork needs an unwind below the pruned history, which Reth refuses before it
/// writes anything.
///
/// `--full` prunes senders and keeps the transaction lookup and bodies; `--minimal` also prunes
/// the lookup and bodies to 90,000 blocks. Ethereum Classic has no Paris block.
pub fn pruning_defaults() -> DefaultPruningValues {
    let history = Some(PruneMode::Distance(FORK_VERIFY_DEPTH));
    let full = PruneModes {
        sender_recovery: Some(PruneMode::Full),
        transaction_lookup: None,
        receipts: history,
        account_history: history,
        storage_history: history,
        bodies_history: None,
        receipts_log_filter: Default::default(),
    };
    let minimal = PruneModes {
        transaction_lookup: Some(PruneMode::Full),
        bodies_history: history,
        ..full.clone()
    };
    DefaultPruningValues::default()
        .with_full_prune_modes(full)
        .with_full_bodies_history_use_pre_merge(false)
        .with_minimal_prune_modes(minimal)
}

// Reth's floor for the history of an unwind (`MINIMUM_UNWIND_SAFE_DISTANCE`): a smaller
// distance is a configuration error.
const _: () = assert!(FORK_VERIFY_DEPTH >= MINIMUM_UNWIND_SAFE_DISTANCE);

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::B256;
    use etc_engine::test_utils::test_factory;
    use etc_sync::fork_mark::{ForkMark, KEY};
    use reth_ethereum_cli::Commands;
    use reth_provider::{MetadataProvider, MetadataWriter};
    use std::assert_matches;

    fn store_raw(factory: &Factory, bytes: Vec<u8>) {
        let provider = factory.provider_rw().unwrap();
        provider.write_metadata(KEY, bytes).unwrap();
        provider.commit().unwrap();
    }

    type Factory = etc_engine::test_utils::TestFactory;

    fn run(factory: &Factory, force: bool, answer: bool) -> (eyre::Result<Cleared>, String) {
        let mut out = Vec::new();
        let result = clear_unreadable(factory, force, || answer, &mut out);
        (result, String::from_utf8(out).unwrap())
    }

    #[test]
    fn an_unreadable_mark_is_removed_only_when_confirmed() {
        let factory = test_factory();
        store_raw(&factory, vec![9; 3]);
        let (result, out) = run(&factory, false, false);
        assert_eq!(result.unwrap(), Cleared::Kept);
        assert!(out.contains("aborted") && out.contains("0x090909"), "{out}");
        assert!(out.contains("invariant I1"), "{out}");
        assert_eq!(factory.get_metadata(KEY).unwrap(), Some(vec![9; 3]));

        let (result, out) = run(&factory, true, false);
        assert_eq!(result.unwrap(), Cleared::Removed);
        assert!(out.contains("fork mark removed"), "{out}");
        assert_eq!(factory.get_metadata(KEY).unwrap(), None);
    }

    #[test]
    fn the_answer_yes_removes_the_mark_without_force() {
        let factory = test_factory();
        store_raw(&factory, vec![]);
        assert_eq!(run(&factory, false, true).0.unwrap(), Cleared::Removed);
        assert_eq!(factory.get_metadata(KEY).unwrap(), None);
    }

    #[test]
    fn a_readable_mark_is_never_cleared() {
        let factory = test_factory();
        let mark = ForkMark { base: 1, first: B256::repeat_byte(3), beats_at: 2 };
        ForkMarkStore::set(&factory, mark).unwrap();
        for force in [false, true] {
            let (result, out) = run(&factory, force, true);
            assert!(result.unwrap_err().to_string().contains("is readable"));
            assert!(out.is_empty(), "{out}");
            assert_eq!(ForkMarkStore::get(&factory).unwrap(), Some(mark));
        }
    }

    #[test]
    fn no_mark_is_reported_absent() {
        let factory = test_factory();
        let (result, out) = run(&factory, true, true);
        assert_eq!(result.unwrap(), Cleared::Absent);
        assert!(out.contains("no fork mark"), "{out}");
    }

    #[test]
    fn the_cli_parses_fork_mark_clear() {
        let cli = <EtcCli as clap::Parser>::try_parse_from([
            "retc",
            "fork-mark",
            "--datadir",
            "x",
            "clear",
            "--chain",
            "mordor",
            "-f",
        ])
        .unwrap();
        match cli.command {
            Commands::Ext(EtcCommands::ForkMark(ForkMarkCommand {
                command: ForkMarkSubcommand::Clear { force },
                ..
            })) => assert!(force),
            other => panic!("expected fork-mark clear, got {other:?}"),
        }
        let cli = <EtcCli as clap::Parser>::try_parse_from(["retc", "node"]).unwrap();
        assert_matches!(cli.command, Commands::Node(_));
    }

    #[test]
    fn the_cli_parses_import_checked() {
        let cli = <EtcCli as clap::Parser>::try_parse_from([
            "retc",
            "import-checked",
            "--chain",
            "mordor",
            "--fail-on-invalid-block",
            "a.rlp",
            "b.rlp",
        ])
        .unwrap();
        match cli.command {
            Commands::Ext(EtcCommands::ImportChecked(command)) => {
                assert!(command.fail_on_invalid_block);
                assert_eq!(command.paths, [PathBuf::from("a.rlp"), PathBuf::from("b.rlp")]);
            }
            other => panic!("expected import-checked, got {other:?}"),
        }
        // Reth's `--no-state` turns the Execution stage off and the uncle rules with it.
        let args = ["retc", "import-checked", "--chain", "mordor", "--no-state", "a.rlp"];
        assert!(<EtcCli as clap::Parser>::try_parse_from(args).is_err());
    }

    fn parse(args: &[&str]) -> Result<EtcCli, clap::Error> {
        try_parse_cli_from(std::iter::once("retc").chain(args.iter().copied()))
    }

    /// The command found by the names in `path`.
    fn sub(command: &Command, path: &[&str]) -> Command {
        let mut command = command;
        for name in path {
            command = command.find_subcommand(name).unwrap_or_else(|| panic!("no {name}"));
        }
        command.clone()
    }

    fn arg<'a>(command: &'a Command, long: &str) -> &'a Arg {
        command
            .get_arguments()
            .find(|arg| arg.get_long() == Some(long))
            .unwrap_or_else(|| panic!("no --{long} in {}", command.get_name()))
    }

    /// Every command of the tree with its path.
    fn tree(command: &Command, path: Vec<String>, out: &mut Vec<(Vec<String>, Command)>) {
        out.push((path.clone(), command.clone()));
        for sub in command.get_subcommands() {
            let mut path = path.clone();
            path.push(sub.get_name().to_owned());
            tree(sub, path, out);
        }
    }

    #[test]
    fn the_header_is_retcs_and_no_command_prints_the_help_with_exit_code_2() {
        assert_eq!(command().get_about().unwrap().to_string(), ABOUT);
        let err = parse(&[]).unwrap_err();
        assert_eq!(err.kind(), ErrorKind::DisplayHelpOnMissingArgumentOrSubcommand);
        assert_eq!(err.exit_code(), 2);
        let help = err.to_string();
        assert!(help.starts_with(ABOUT), "{help}");
        assert!(!help.starts_with("Reth"), "{help}");
        // `-h` and `help` print the same header.
        for args in [&["-h"][..], &["--help"], &["help"]] {
            let err = parse(args).unwrap_err();
            assert_eq!(err.exit_code(), 0, "{args:?}");
            assert!(err.to_string().starts_with(ABOUT), "{args:?}: {err}");
        }
    }

    #[test]
    fn the_stdout_filter_help_says_what_the_default_is() {
        let mut command = command();
        command.build();
        let node = sub(&command, &["node"]);
        let filter = arg(&command, "log.stdout.filter");
        assert!(filter.is_hide_default_value_set());
        let long = filter.get_long_help().unwrap().to_string();
        assert!(long.contains(DEFAULT_STDOUT_FILTER), "{long}");
        assert!(long.contains("retc node"), "{long}");
        assert!(long.contains("file") && long.contains("not affected"), "{long}");
        // The flag is global: the help of `node` has it too.
        let mut node = node;
        let help = node.render_long_help().to_string();
        assert!(help.contains("Retc's own filter"), "{help}");
        assert!(!help.contains("[default: \"\"]"), "{help}");
    }

    /// Texts that name Ethereum networks, Reth's hosts, Reth's paths or Reth's commands in the
    /// help of a visible argument or command. Prose that names Reth as the project, the `RETH_*`
    /// environment variables and the `reth` log target and RPC namespace are not among them.
    const FORBIDDEN: &[&str] = &[
        "sepolia",
        "holesky",
        "hoodi",
        "ethereum mainnet",
        "etherscan",
        "paradigm",
        "snapshots.reth.rs",
        "snapshots-r2",
        "publicnode",
        "reth node",
        "reth db",
        "reth import",
        "reth stage",
        "reth p2p",
        "reth init",
        "reth.log",
        "/tmp/reth",
        "all reth files",
        "mainnet/jwt.hex",
        "~/.local/share/reth/mainnet",
    ];

    #[test]
    fn no_visible_help_names_an_ethereum_network_a_reth_path_or_a_reth_host() {
        let mut commands = Vec::new();
        tree(&command(), Vec::new(), &mut commands);
        assert!(commands.len() > 50, "{}", commands.len());
        for (path, command) in commands {
            let mut texts = vec![
                command.get_about().map(ToString::to_string),
                command.get_long_about().map(ToString::to_string),
            ];
            for arg in command.get_arguments().filter(|arg| !arg.is_hide_set()) {
                // `download --url` has Reth's generated help here: the defaults of `retc` are
                // process-global and set by `init_identity` (`tests/defaults.rs`).
                if path == ["download"] && arg.get_long() == Some("url") {
                    continue;
                }
                texts.push(arg.get_help().map(ToString::to_string));
                texts.push(arg.get_long_help().map(ToString::to_string));
            }
            for text in texts.into_iter().flatten() {
                let lower = text.to_lowercase();
                for word in FORBIDDEN {
                    assert!(!lower.contains(word), "{path:?} names {word}: {text}");
                }
            }
        }
    }

    #[test]
    fn the_datadir_and_jwt_help_say_where_retc_puts_things() {
        let command = command();
        let mut commands = Vec::new();
        tree(&command, Vec::new(), &mut commands);
        let mut seen = 0;
        for (path, command) in &commands {
            for arg in command.get_arguments().filter(|arg| arg.get_long() == Some("datadir")) {
                seen += 1;
                let long = arg.get_long_help().unwrap().to_string();
                assert!(long.contains("reth/<CHAIN_ID>/"), "{path:?}: {long}");
                assert!(long.contains("61") && long.contains("63"), "{path:?}: {long}");
                assert!(arg.get_help().unwrap().to_string().contains("Retc"), "{path:?}");
            }
        }
        assert!(seen >= 10, "{seen}");
        let node = sub(&command, &["node"]);
        let jwt = arg(&node, "authrpc.jwtsecret").get_long_help().unwrap().to_string();
        assert!(jwt.contains("<DIR>/<CHAIN_ID>/jwt.hex"), "{jwt}");
        assert!(jwt.contains("reth/61/jwt.hex") && !jwt.contains("mainnet"), "{jwt}");
        let auth_ipc = arg(&node, "auth-ipc.path").get_long_help().unwrap().to_string();
        assert!(auth_ipc.contains("/tmp/retc_engine_api.ipc"), "{auth_ipc}");
    }

    #[test]
    fn invocations_of_reths_commands_in_the_help_name_retc() {
        let command = command();
        let node = sub(&command, &["node"]);
        let snap = arg(&node, "snap.v2").get_help().unwrap().to_string();
        assert!(snap.contains("`retc node`"), "{snap}");
        let db = sub(&command, &["db"]);
        let about = db.get_subcommands().find(|sub| sub.get_name() == "stage-checkpoints");
        let about = about.unwrap().get_about().unwrap().to_string();
        assert!(!about.contains("reth db"), "{about}");
        let cores = arg(&node, "engine.reserved-cpu-cores").get_help().unwrap().to_string();
        assert!(cores.contains("non-Retc"), "{cores}");
    }

    #[test]
    fn snapshot_manifest_defaults_to_the_chain_id_of_classic() {
        let command = command();
        let manifest = sub(&command, &["snapshot-manifest"]);
        let chain_id = arg(&manifest, "chain-id");
        let defaults: Vec<_> = chain_id.get_default_values().iter().collect();
        assert_eq!(defaults, [CLASSIC_CHAIN_ID.to_string().as_str()]);
        let help = chain_id.get_help().unwrap().to_string();
        assert!(help.contains("61 (classic)") && help.contains("63 (mordor)"), "{help}");
        let mut manifest = manifest;
        assert!(manifest.render_long_help().to_string().contains("[default: 61]"));
        // The default parses.
        let cli = parse(&["snapshot-manifest", "-d", "a", "-o", "b"]).unwrap();
        assert_matches!(cli.command, Commands::SnapshotManifest(_));
    }

    #[test]
    fn download_without_a_source_is_refused_before_reth_reads_anything() {
        for chain in [&[][..], &["--chain", "mordor"], &["--chain", "classic", "--minimal"]] {
            let mut args = vec!["download"];
            args.extend(chain);
            let err = parse(&args).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::MissingRequiredArgument, "{args:?}");
            assert_eq!(err.exit_code(), 2);
            let message = err.to_string();
            let named = "no default snapshot source for Ethereum Classic";
            assert!(message.contains(named), "{message}");
            for flag in ["--manifest-url", "--manifest-path", "-u"] {
                assert!(message.contains(flag), "{flag}: {message}");
            }
            assert!(!message.contains("snapshots.reth.rs"), "{message}");
            assert!(!message.contains("mainnet"), "{message}");
            assert!(message.contains("Usage: retc download"), "{message}");
        }
        // `--list` queries a host: it is refused too, and says so.
        let err = parse(&["download", "--list"]).unwrap_err();
        assert_eq!(err.exit_code(), 2);
        assert!(err.to_string().contains("--list queries a snapshot host"), "{err}");
        let err = parse(&["download", "--list-snapshots", "--chain", "mordor"]).unwrap_err();
        assert!(err.to_string().contains("nothing to list"), "{err}");
    }

    #[test]
    fn download_with_a_source_parses() {
        for source in [
            &["-u", "file:///a.tar.zst"][..],
            &["--url", "https://example.org/a.tar.zst"],
            &["--manifest-url", "https://example.org/manifest.json"],
            &["--manifest-path", "manifest.json"],
        ] {
            let mut args = vec!["download", "--chain", "mordor"];
            args.extend(source);
            assert_matches!(parse(&args).unwrap().command, Commands::Download(_));
        }
    }

    #[test]
    fn the_download_defaults_name_no_host() {
        let defaults = download_defaults();
        assert!(defaults.available_snapshots.is_empty());
        for url in [&defaults.default_base_url, &defaults.snapshot_api_url] {
            assert!(url.is_empty(), "{url}");
        }
        assert_eq!(defaults.default_chain_aware_base_url, None);
        let help = defaults.long_help();
        assert!(help.contains("No Ethereum Classic snapshot host is published"), "{help}");
        for flag in ["--manifest-url", "--manifest-path", "-u"] {
            assert!(help.contains(flag), "{flag}: {help}");
        }
        let help = help.to_lowercase();
        for word in ["reth.rs", "publicnode", "mainnet", "http"] {
            assert!(!help.contains(word), "{word}: {help}");
        }
        // `--list` lists a host's snapshots: hidden.
        let command = command();
        assert!(arg(&sub(&command, &["download"]), "list").is_hide_set());
    }

    #[test]
    fn dev_mode_is_refused_with_the_flag_named_and_the_other_commands_are_not() {
        for args in [
            &["node", "--dev"][..],
            &["node", "--chain", "mordor", "--dev"],
            &["node", "--auto-mine"],
            &["node", "--dev.block-time", "5s"],
            &["node", "--dev.block-max-transactions=3"],
            &["node", "--dev.mnemonic", "a b c"],
            &["node", "--dev.finality-depth", "2", "--chain", "mordor"],
        ] {
            let err = parse(args).unwrap_err();
            assert_eq!(err.exit_code(), 2, "{args:?}");
            let message = err.to_string();
            assert!(message.contains("is not supported"), "{args:?}: {message}");
            assert!(message.contains("proof-of-authority"), "{args:?}: {message}");
            assert!(message.contains("--mine --miner.etherbase"), "{args:?}: {message}");
            assert!(message.contains("Usage: retc node"), "{args:?}: {message}");
        }
        let err = parse(&["node", "--dev.block-time", "5s"]).unwrap_err();
        assert!(err.to_string().contains("--dev.block-time is not supported"), "{err}");
        let err = parse(&["node", "--dev"]).unwrap_err();
        assert!(err.to_string().contains("--dev is not supported"), "{err}");
        // A node without them, and a flag that only looks like them, parse.
        assert_matches!(parse(&["node"]).unwrap().command, Commands::Node(_));
        assert_matches!(parse(&["node", "--debug.tip", &format!("{:#x}", B256::ZERO)])
            .unwrap().command, Commands::Node(_));
    }

    #[test]
    fn dev_refusal_names_the_replacement() {
        for flag in ["--dev", "--auto-mine", "--dev.block-time=5s"] {
            let args = ["node", flag];
            let message = parse(&args).unwrap_err().to_string();
            let replacement = "`--chain <genesis.json> --mine --miner.etherbase <ADDRESS> \
                               --miner.threads <N>`";
            assert!(message.contains(replacement), "{args:?}: {message}");
            assert!(message.contains("low `minimumDifficulty`"), "{args:?}: {message}");
        }
    }

    #[test]
    fn miner_threads_and_ethash_flags_parse_on_the_node() {
        let (args, _) = node_args(&[]);
        assert_eq!(args.cpu_miner.threads, 0);
        assert_eq!((args.cpu_miner.dags_in_mem, args.cpu_miner.dags_on_disk), (1, 2));
        assert!(args.cpu_miner.dagdir.ends_with(if cfg!(target_os = "macos") {
            "Library/Etchash"
        } else if cfg!(target_os = "windows") {
            "Etchash"
        } else {
            ".etchash"
        }));
        // `EtcArgs::default` has the same CPU miner flags as an empty command line.
        assert_eq!(EtcArgs::default().cpu_miner, args.cpu_miner);

        let (args, _) = node_args(&[
            "--mine",
            "--miner.etherbase",
            ETHERBASE,
            "--miner.threads",
            "4",
            "--ethash.dagdir",
            "/data/dags",
            "--ethash.dagsinmem=2",
            "--ethash.dagsondisk",
            "3",
        ]);
        assert_eq!(args.cpu_miner.threads, 4);
        assert_eq!(args.cpu_miner.dagdir, PathBuf::from("/data/dags"));
        assert_eq!((args.cpu_miner.dags_in_mem, args.cpu_miner.dags_on_disk), (2, 3));
        assert_eq!(args.cpu_miner_threads(), 4);
        assert!(parse(&["node", "--miner.threads", "-1"]).is_err());
    }

    #[test]
    fn threads_without_mine_warn_and_start_nothing() {
        use reth_tracing::tracing_subscriber::fmt;
        let captured = Captured::default();
        let writer = captured.clone();
        let subscriber = fmt().with_ansi(false).with_writer(move || writer.clone()).finish();
        reth_tracing::tracing::subscriber::with_default(subscriber, || {
            let (args, _) = node_args(&["--miner.threads", "4"]);
            assert_eq!(args.cpu_miner.threads, 4);
            assert_eq!(args.cpu_miner_threads(), 0);
        });
        let logs = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
        assert!(logs.contains("WARN") && logs.contains("--miner.threads without --mine"), "{logs}");

        let (args, _) = node_args(&["--mine", "--miner.etherbase", ETHERBASE]);
        assert_eq!(args.cpu_miner_threads(), 0);
        let (args, _) = node_args(&["--mine", "--miner.etherbase", ETHERBASE, "--miner.threads=2"]);
        assert_eq!(args.cpu_miner_threads(), 2);
    }

    /// The `retc node` arguments and Reth's `--builder.gaslimit` of a command line.
    fn node_args(args: &[&str]) -> (EtcArgs, Option<u64>) {
        let mut line = vec!["node"];
        line.extend(args);
        let Commands::Node(node) = parse(&line).unwrap().command else { panic!("not node") };
        (node.ext, node.builder.gas_limit)
    }

    const ETHERBASE: &str = "0x00000000000000000000000000000000000000aa";

    #[test]
    fn defaults_without_flags() {
        let (args, gas_limit) = node_args(&[]);
        assert!(!args.mine && !args.miner_noverify);
        assert_eq!(args.miner_etherbase, None);
        assert_eq!(args.miner_recommit, None);
        assert_eq!(args.miner_gasprice, None);
        assert_eq!(gas_limit, None);
        let default = reth_node_core::version::version_metadata().extra_data.as_ref();
        assert_eq!(args.miner_extradata.as_ref(), default.as_bytes());
        // Without `--mine` there is a configuration with no etherbase, or the one given.
        assert_eq!(args.mining_config(gas_limit, 61).unwrap().configured_etherbase(), None);
        let etherbase = ETHERBASE.parse::<alloy_primitives::Address>().unwrap();
        let (args, gas_limit) = node_args(&["--miner.etherbase", ETHERBASE]);
        let config = args.mining_config(gas_limit, 61).unwrap();
        assert_eq!(config.configured_etherbase(), Some(etherbase));
        // With it, the defaults are the reference ones.
        let (args, gas_limit) = node_args(&["--mine", "--miner.etherbase", ETHERBASE]);
        let config = args.mining_config(gas_limit, 61).unwrap();
        assert_eq!(config.etherbase(), etherbase);
        assert_eq!(config.recommit(), Duration::from_secs(2));
        assert_eq!(config.gas_limit_target(), 8_000_000);
        assert_eq!(config.gas_price(), 1_000_000_000);
        assert!(!config.noverify());
        assert_eq!(config.extra_data().as_ref(), default.as_bytes());
    }

    #[test]
    fn mine_without_a_usable_etherbase_is_refused() {
        let zero = "0x0000000000000000000000000000000000000000";
        for line in [&["--mine"][..], &["--mine", "--miner.etherbase", zero]] {
            let (args, gas_limit) = node_args(line);
            let err = args.mining_config(gas_limit, 61).unwrap_err().to_string();
            assert!(err.contains("etherbase must be explicitly specified"), "{line:?}: {err}");
            assert!(err.contains("--miner.etherbase"), "{line:?}: {err}");
        }
        // A zero etherbase without `--mine` is no etherbase.
        let (args, gas_limit) = node_args(&["--miner.etherbase", zero]);
        assert_eq!(args.mining_config(gas_limit, 61).unwrap().configured_etherbase(), None);
    }

    #[test]
    fn miner_gaslimit_is_accepted() {
        for flag in ["--miner.gaslimit=8000000", "--builder.gaslimit=8000000"] {
            assert_eq!(node_args(&[flag]).1, Some(8_000_000), "{flag}");
        }
        let node = command();
        let help = arg(&sub(&node, &["node"]), "builder.gaslimit").get_help().unwrap().to_string();
        for word in ["8000000", "30000000", "--miner.gaslimit"] {
            assert!(help.contains(word), "{word}: {help}");
        }
    }

    #[test]
    fn miner_gaslimit_reaches_the_mining_config() {
        let line = ["--mine", "--miner.etherbase", ETHERBASE, "--miner.gaslimit", "8000000"];
        let (args, gas_limit) = node_args(&line);
        let config = args.mining_config(gas_limit, 61).unwrap();
        assert_eq!(config.gas_limit_target(), 8_000_000);
        // Without the flag: 8M on classic and mordor, 30M on a custom genesis.
        let (args, gas_limit) = node_args(&line[..3]);
        for (chain_id, target) in [(61, 8_000_000), (63, 8_000_000), (1337, 30_000_000)] {
            let config = args.mining_config(gas_limit, chain_id).unwrap();
            assert_eq!(config.gas_limit_target(), target, "{chain_id}");
        }
    }

    #[test]
    fn builder_extradata_is_still_refused() {
        let err = parse(&["node", "--builder.extradata", "abc"]).unwrap_err();
        assert!(err.to_string().contains("--builder.extradata is not supported"), "{err}");
        let err = parse(&["node", "--builder.deadline", "3"]).unwrap_err();
        assert!(err.to_string().contains("--builder.deadline is not supported"), "{err}");
    }

    #[test]
    fn miner_extradata_is_raw_text_and_over_32_bytes_falls_back_to_empty() {
        let line = ["--mine", "--miner.etherbase", ETHERBASE, "--miner.extradata"];
        let config = |value: &str| {
            let (args, gas_limit) = node_args(&[line[0], line[1], line[2], line[3], value]);
            args.mining_config(gas_limit, 61).unwrap()
        };
        let long = "x".repeat(33);
        let exact = "y".repeat(32);
        assert!(config(&long).extra_data().is_empty());
        assert_eq!(config(&exact).extra_data().as_ref(), exact.as_bytes());
        // No `0x` decoding: the six characters are the bytes.
        for value in ["0xabcd", "0xzz"] {
            assert_eq!(config(value).extra_data().as_ref(), value.as_bytes(), "{value}");
        }
        // An empty value is the default.
        let default = reth_node_core::version::version_metadata().extra_data.as_ref();
        assert_eq!(config("").extra_data().as_ref(), default.as_bytes());
    }

    /// A `tracing` writer into a buffer, to see the warnings of `mining_config`.
    #[derive(Clone, Default)]
    struct Captured(Arc<std::sync::Mutex<Vec<u8>>>);

    impl Write for Captured {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn the_sanitizing_of_the_mining_flags_warns_once_each() {
        use reth_tracing::tracing_subscriber::fmt;
        let captured = Captured::default();
        let writer = captured.clone();
        let subscriber = fmt().with_ansi(false).with_writer(move || writer.clone()).finish();
        let long = "x".repeat(33);
        reth_tracing::tracing::subscriber::with_default(subscriber, || {
            let mut line = vec!["--mine", "--miner.etherbase", ETHERBASE, "--miner.recommit=1ms"];
            line.extend(["--miner.extradata", &long, "--miner.gasprice", "0"]);
            let (args, gas_limit) = node_args(&line);
            args.mining_config(gas_limit, 61).unwrap();
        });
        let logs = String::from_utf8(captured.0.lock().unwrap().clone()).unwrap();
        for warning in [
            "Sanitizing miner recommit interval",
            "Miner extra data exceed limit",
            "Sanitizing invalid miner gas price",
        ] {
            assert_eq!(logs.matches(warning).count(), 1, "{warning}: {logs}");
        }
    }

    #[test]
    fn miner_recommit_below_one_second_is_raised_to_one_second() {
        let cases = [
            ("500ms", 1000),
            ("0s", 1000),
            ("1s", 1000),
            ("1500ms", 1500),
            ("3s", 3000),
            ("1m", 60_000),
            ("0", 1000),
            ("1m30s", 90_000),
            ("1.5s", 1500),
            ("2500000us", 2500),
            ("3000000000ns", 3000),
        ];
        for (value, expected) in cases {
            let (args, gas_limit) =
                node_args(&["--mine", "--miner.etherbase", ETHERBASE, "--miner.recommit", value]);
            let config = args.mining_config(gas_limit, 61).unwrap();
            assert_eq!(config.recommit(), Duration::from_millis(expected), "{value}");
        }
        assert_eq!(parse_duration("-1s"), Ok(Duration::ZERO));
        for bad in ["2", "s", "", "-", "abc", "1d", "1s2", ".s"] {
            assert!(parse(&["node", "--miner.recommit", bad]).is_err(), "{bad}");
        }
    }

    #[test]
    fn miner_gasprice_is_decimal_or_hex_and_zero_falls_back_to_the_default() {
        let cases = [
            ("0", 1_000_000_000),
            ("0x0", 1_000_000_000),
            ("1", 1),
            ("2000000000", 2_000_000_000),
            ("0x77359400", 2_000_000_000),
            ("0X10", 16),
        ];
        for (value, expected) in cases {
            let (args, gas_limit) = node_args(&["--miner.gasprice", value]);
            assert_eq!(args.mining_config(gas_limit, 61).unwrap().gas_price(), expected, "{value}");
        }
        for bad in ["", "0x", "-1", "1.5", "0xg", "1e9"] {
            assert!(parse(&["node", "--miner.gasprice", bad]).is_err(), "{bad}");
        }
        let line = ["--mine", "--miner.etherbase", ETHERBASE, "--miner.noverify"];
        let (args, gas_limit) = node_args(&line);
        assert!(args.mining_config(gas_limit, 61).unwrap().noverify());
    }

    /// The flags `retc node` refuses, which must exist in Reth's node command.
    const UNSUPPORTED: &[&str] = &[
        "dev",
        "dev.block-max-transactions",
        "dev.block-time",
        "dev.finality-depth",
        "dev.payload-wait-time",
        "dev.mnemonic",
        "debug.etherscan",
        "debug.rpc-consensus-url",
        "debug.skip-fcu",
        "debug.skip-new-payload",
        "builder.extradata",
        "builder.interval",
        "builder.deadline",
        "builder.max-tasks",
        "builder.max-blobs",
        "builder.disallow",
        "prune.receipts.pre-merge",
        "prune.bodies.pre-merge",
        "txpool.blobpool-max-count",
        "txpool.blobpool-max-size",
        "txpool.blob-cache-size",
        "txpool.disable-blobs-support",
        "blobpool.pricebump",
        "rpc.force-blob-sidecar-upcasting",
        "snap.v2",
        "engine.backfill-threshold",
    ];

    /// The flags next to them that work on Retc.
    const SUPPORTED: &[&str] = &[
        "builder.gaslimit",
        "mine",
        "miner.etherbase",
        "miner.extradata",
        "miner.recommit",
        "miner.gasprice",
        "miner.noverify",
        "debug.tip",
        "debug.max-block",
        "debug.terminate",
        "debug.engine-api-store",
        "ws",
        "txpool.pricebump",
        "txpool.max-account-slots",
        "prune.receipts.distance",
        "prune.bodies.distance",
        "prune.receipts.before",
    ];

    #[test]
    fn the_flags_that_do_not_apply_to_a_proof_of_work_chain_are_hidden_and_refused() {
        let command = command();
        let mut node = sub(&command, &["node"]);
        for long in UNSUPPORTED {
            assert!(arg(&node, long).is_hide_set(), "--{long}");
            assert!(unsupported_flag(long).is_some(), "--{long}");
        }
        for long in SUPPORTED {
            assert!(!arg(&node, long).is_hide_set(), "--{long}");
            assert_eq!(unsupported_flag(long), None, "--{long}");
        }
        // Whatever Reth adds under an unsupported family is hidden too.
        for arg in node.get_arguments() {
            let long = arg.get_long().unwrap_or_default();
            assert!(arg.is_hide_set() || unsupported_flag(long).is_none(), "{long}");
        }
        let help = node.render_long_help().to_string();
        let words = ["etherscan", "--dev", "--builder.extradata", "--blobpool.", "skip-fcu"];
        for word in words.into_iter().chain(["pre-merge"]) {
            assert!(!help.contains(word), "{word} is in the help of retc node");
        }
        assert!(help.contains("--debug.tip") && help.contains("--debug.max-block"));
        // `retc download` and `retc db` keep their own flags: the rule is for `node` alone.
        let download = sub(&command, &["download"]);
        assert!(!arg(&download, "resumable").is_hide_set());
    }

    #[test]
    fn an_unsupported_flag_is_refused_as_an_unknown_argument_with_the_flag_and_the_reason() {
        for (args, flag, reason) in [
            (&["node", "--debug.skip-fcu", "3"][..], "--debug.skip-fcu", "drop its own blocks"),
            (&["node", "--debug.skip-new-payload", "3"], "--debug.skip-new-payload", "its own"),
            (&["node", "--debug.etherscan"], "--debug.etherscan", "fake consensus client"),
            (&["node", "--builder.extradata", "abc"], "--builder.extradata", "no consensus layer"),
            (&["node", "--builder.interval", "2"], "--builder.interval", "no consensus layer"),
            (&["node", "--prune.bodies.pre-merge", "3"], "--prune.bodies.pre-merge", "no merge"),
            (&["node", "--txpool.blobpool-max-count", "3"], "--txpool.blobpool-max-count", "blob"),
            (&["node", "--blobpool.pricebump", "3"], "--blobpool.pricebump", "EIP-4844"),
            (&["node", "--txpool.disable-blobs-support"], "--txpool.disable-blobs-support", "blob"),
            (&["node", "--snap.v2"], "--snap.v2", "eth/66 to eth/68"),
            (&["node", "--chain", "mordor", "--snap.v2"], "--snap.v2", "block access lists"),
        ] {
            let err = parse(args).unwrap_err();
            assert_eq!(err.kind(), ErrorKind::UnknownArgument, "{args:?}");
            assert_eq!(err.exit_code(), 2, "{args:?}");
            let message = err.to_string();
            assert!(message.contains(&format!("{flag} is not supported")), "{args:?}: {message}");
            assert!(message.contains(reason), "{args:?}: {message}");
            assert!(message.contains("Usage: retc node"), "{args:?}: {message}");
        }
        // The flags next to them parse.
        let tip = format!("{:#x}", B256::ZERO);
        assert_matches!(parse(&["node", "--debug.tip", &tip]).unwrap().command, Commands::Node(_));
        assert_matches!(
            parse(&["node", "--txpool.pricebump", "20"]).unwrap().command,
            Commands::Node(_)
        );
    }

    #[test]
    fn an_unsupported_flag_is_refused_from_an_environment_variable_too() {
        // None of Reth's unsupported flags reads the environment today: one is made to here. A
        // default does not count.
        let var = "RETC_TEST_UNSUPPORTED_SKIP_FCU";
        let node = |env: bool| {
            let command = command().mut_subcommand("node", |node| {
                node.mut_arg("skip_fcu", |arg| if env { arg.env(var) } else { arg })
            });
            let matches = command.clone().try_get_matches_from(["retc", "node"]).unwrap();
            (command, matches)
        };
        let (command, matches) = node(false);
        let node_command = command.find_subcommand("node").unwrap();
        assert_eq!(refused_flag(&matches, node_command), None);
        // SAFETY: the variable is read by this test alone, and only the parse below reads it.
        unsafe { std::env::set_var(var, "3") };
        let (command, matches) = node(true);
        unsafe { std::env::remove_var(var) };
        let message = refused_flag(&matches, command.find_subcommand("node").unwrap()).unwrap();
        assert!(message.starts_with("--debug.skip-fcu is not supported"), "{message}");
    }

    #[test]
    fn the_auth_server_and_discv5_flags_take_a_value_and_the_enable_flag_is_visible() {
        let command = command();
        let node = sub(&command, &["node"]);
        for long in ["disable-auth-server", "disable-discv5-discovery"] {
            assert!(!arg(&node, long).is_hide_set());
        }
        assert!(!arg(&node, "enable-discv5-discovery").is_hide_set());
        for (args, auth, discv5) in [
            (&["node", "--disable-auth-server=false"][..], false, None),
            (&["node", "--disable-auth-server"], true, None),
            (&["node", "--disable-auth-server=true"], true, None),
            (&["node", "--disable-discv5-discovery=false"], true, Some(false)),
            (&["node", "--disable-discv5-discovery"], true, Some(true)),
            (&["node", "--enable-discv5-discovery"], true, Some(false)),
        ] {
            let Commands::Node(node) = parse(args).unwrap().command else { panic!() };
            if args.iter().any(|arg| arg.contains("auth")) {
                assert_eq!(node.rpc.disable_auth_server, auth, "{args:?}");
            }
            if let Some(discv5) = discv5 {
                assert_eq!(node.network.discovery.disable_discv5_discovery, discv5, "{args:?}");
            }
        }
        // `--disable-auth-server` does not take the next word as its value.
        let cli = parse(&["node", "--disable-auth-server", "--chain", "mordor"]).unwrap();
        assert_matches!(cli.command, Commands::Node(_));
    }

    fn matches_of(args: &[&str]) -> ArgMatches {
        command().try_get_matches_from(std::iter::once("retc").chain(args.iter().copied())).unwrap()
    }

    fn network_id_of(matches: &ArgMatches) -> Option<u64> {
        let mut leaf = matches;
        while let Some((_, sub)) = leaf.subcommand() {
            leaf = sub;
        }
        leaf.get_one::<u64>("network_id").copied()
    }

    #[test]
    fn network_id_defaults_to_the_chain_specs_in_the_commands_that_build_the_network() {
        let genesis = r#"{"config":{"chainId":4242,"networkId":99,"byzantiumBlock":0,
                          "ethash":{}},"alloc":{}}"#;
        for (args, expected) in [
            (&["p2p", "header", "1"][..], 1),
            (&["p2p", "body", "1", "--chain", "classic"], 1),
            (&["p2p", "header", "1", "--chain", "mordor"], 7),
            (&["p2p", "body", "5", "--chain", "mordor"], 7),
            (&["stage", "run", "--from", "0", "--to", "1", "headers", "--chain", "mordor"], 7),
            (&["stage", "run", "--from", "0", "--to", "1", "bodies"], 1),
            (&["p2p", "header", "1", "--chain", genesis], 99),
        ] {
            let matches = matches_of(args);
            assert_eq!(network_id_of(&matches), None, "{args:?}: no default of Reth's");
            let id = missing_network_id(&command(), &matches);
            assert_eq!(id, Some(expected), "{args:?}");
            // The line the parse re-reads has it, as the operator's own would.
            let all: Vec<OsString> =
                std::iter::once("retc").chain(args.iter().copied()).map(Into::into).collect();
            let again = command().try_get_matches_from(with_network_id(&all, expected)).unwrap();
            assert_eq!(network_id_of(&again), Some(expected), "{args:?}");
            assert_matches!(parse(args).unwrap().command, Commands::P2P(_) | Commands::Stage(_));
        }
    }

    #[test]
    fn an_explicit_network_id_wins_and_node_and_the_other_commands_are_left_alone() {
        for args in [
            &["p2p", "header", "1", "--network-id", "5"][..],
            &["p2p", "header", "--network-id=5", "1", "--chain", "mordor"],
        ] {
            let matches = matches_of(args);
            assert_eq!(missing_network_id(&command(), &matches), None, "{args:?}");
            assert_eq!(network_id_of(&matches), Some(5));
        }
        // `node` takes the spec's network id in `etc_network::build_network`.
        assert_eq!(missing_network_id(&command(), &matches_of(&["node"])), None);
        let import = matches_of(&["import", "--chain", "mordor", "a"]);
        assert_eq!(missing_network_id(&command(), &import), None);
        assert_eq!(missing_network_id(&command(), &matches_of(&["p2p", "enode", "k"])), None);
    }

    #[test]
    fn the_network_id_is_added_before_a_separator() {
        let args: Vec<OsString> = ["retc", "p2p", "header", "--", "-1"].map(Into::into).to_vec();
        let with = with_network_id(&args, 7);
        let with: Vec<_> = with.iter().map(|arg| arg.to_str().unwrap()).collect();
        assert_eq!(with, ["retc", "p2p", "header", "--network-id", "7", "--", "-1"]);
        let args: Vec<OsString> = ["retc", "p2p", "header", "1"].map(Into::into).to_vec();
        assert_eq!(with_network_id(&args, 1).len(), 6);
    }

    #[test]
    fn the_pruning_presets_keep_what_a_reorg_of_the_verify_depth_reads() {
        let distance = Some(PruneMode::Distance(FORK_VERIFY_DEPTH));
        assert_eq!(FORK_VERIFY_DEPTH, 90_000);
        let defaults = pruning_defaults();
        let full = &defaults.full_prune_modes;
        assert_eq!(full.sender_recovery, Some(PruneMode::Full));
        assert_eq!(full.transaction_lookup, None);
        assert_eq!(full.receipts, distance);
        assert_eq!(full.account_history, distance);
        assert_eq!(full.storage_history, distance);
        assert_eq!(full.bodies_history, None);
        assert!(!defaults.full_bodies_history_use_pre_merge);
        let minimal = &defaults.minimal_prune_modes;
        assert_eq!(minimal.sender_recovery, Some(PruneMode::Full));
        assert_eq!(minimal.transaction_lookup, Some(PruneMode::Full));
        assert_eq!(minimal.receipts, distance);
        assert_eq!(minimal.account_history, distance);
        assert_eq!(minimal.storage_history, distance);
        assert_eq!(minimal.bodies_history, distance);
        // `FORK_VERIFY_DEPTH >= MINIMUM_UNWIND_SAFE_DISTANCE` (Reth's floor for the history of
        // an unwind) is a const assertion next to `pruning_defaults`.
    }
}
