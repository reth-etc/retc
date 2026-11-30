//! `retc`: an Ethereum Classic node built from unmodified upstream Reth crates.
//!
//! One binary, one process: Reth's own CLI with the ETC chain spec parser and node components, so
//! every Reth subcommand works on ETC data, plus `fork-mark` and `import-checked`. The
//! proof-of-work driver that replaces the consensus layer runs in-process.
//!
//! This file sets Retc's identity, parses the command line and hands over to `etc-node`. Usage:
//! `README.md`, section "Running a node"; wiring: `docs/architecture/README.md`, section "How
//! Retc plugs into Reth".

#[global_allocator]
static ALLOC: reth_cli_util::allocator::Allocator = reth_cli_util::allocator::new_allocator();

// Required for "override_allocator_on_supported_platforms".
#[cfg(all(feature = "jemalloc", unix))]
use reth_cli_util::allocator::tikv_jemalloc_sys as _;

use etc_node::{init_identity, launch, offline_components, parse_cli, BuildInfo, EtcNode};

/// What `build.rs` found out about this build.
const BUILD: BuildInfo = BuildInfo {
    pkg_version: env!("CARGO_PKG_VERSION"),
    git_sha: env!("RETC_GIT_SHA"),
    build_timestamp: env!("RETC_BUILD_TIMESTAMP"),
    target_triple: env!("RETC_TARGET_TRIPLE"),
    features: env!("RETC_FEATURES"),
    profile: env!("RETC_BUILD_PROFILE"),
};

fn main() {
    // First of all: clap reads the version metadata, which is set once per process, while it
    // builds the command (`--version`, the `--identity` default).
    if let Err(err) = init_identity(BUILD) {
        eprintln!("Error: {err:?}");
        std::process::exit(1);
    }

    reth_cli_util::sigsegv_handler::install();

    // Enable backtraces unless a RUST_BACKTRACE value has already been explicitly provided.
    if std::env::var_os("RUST_BACKTRACE").is_none() {
        // SAFETY: no other thread exists yet, so nothing can read the environment while it is
        // written.
        unsafe { std::env::set_var("RUST_BACKTRACE", "1") };
    }

    if let Err(err) =
        parse_cli().run_with_components::<EtcNode>(offline_components, launch)
    {
        eprintln!("Error: {err:?}");
        std::process::exit(1);
    }
}
