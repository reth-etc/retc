//! Retc's own identity: the name and version it reports instead of Reth's.
//!
//! Reth reads one process-global [`RethCliVersionConsts`] for `--version`, the `--identity`
//! default (the devp2p `Hello` client version, also `web3_clientVersion`), the `Starting ...`
//! line, the metrics' build info and `engine_getClientVersionV1`. [`init_identity`] sets it once
//! with Retc's data ([`BuildInfo`], gathered by `bin/retc/build.rs`) in the formats of Reth's
//! `crates/node/core/build.rs`; the startup line still names the Reth Retc is built on
//! ([`client_version_of`]).

use reth_node_core::{
    args::{DefaultPayloadBuilderValues, DefaultTraceValues},
    version::{try_init_version_metadata, unknown_version_metadata, RethCliVersionConsts},
};
use std::borrow::Cow;

/// The name in Retc's client id, as `reth` in Reth's: the devp2p hello, `web3_clientVersion`, the
/// block extra data and the telemetry service name.
pub const CLIENT_NAME: &str = "retc";

/// The name Retc shows to a person, capitalised as Reth's `Reth`: `--version`, the startup lines
/// and the Engine API client name.
pub const DISPLAY_NAME: &str = "Retc";

/// What Reth reports of itself: its version, with the commit `reth-rev` pins, since Reth's crates
/// no longer stamp their own (its binaries do).
pub(crate) fn reth_version_metadata() -> RethCliVersionConsts {
    let sha = include_str!("../../../reth-rev").split_whitespace().nth(1).unwrap_or("unknown");
    RethCliVersionConsts {
        vergen_git_sha_long: Cow::Borrowed(sha),
        vergen_git_sha: Cow::Borrowed(abbreviate(sha, 8)),
        ..unknown_version_metadata()
    }
}

/// What Retc knows about its own build. `bin/retc/build.rs` produces it, `bin/retc/src/main.rs`
/// passes it to [`init_identity`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BuildInfo {
    /// The version in `Cargo.toml`.
    pub pkg_version: &'static str,
    /// The full SHA of the commit the binary was built from, or `unknown` when the build was not
    /// made in a git checkout.
    pub git_sha: &'static str,
    /// The build timestamp.
    pub build_timestamp: &'static str,
    /// The target triple.
    pub target_triple: &'static str,
    /// The Cargo features of the binary.
    pub features: &'static str,
    /// The build profile.
    pub profile: &'static str,
}

/// The first `len` characters of a SHA (all of it when shorter, as `unknown` is).
fn abbreviate(sha: &str, len: usize) -> &str {
    sha.get(..len).unwrap_or(sha)
}

/// Retc's version metadata, in the shapes of Reth's (`reth` is what Reth itself reports):
/// `short_version` `0.1.0 (c960ab3)`, `p2p_client_version`
/// `retc/v0.1.0-c960ab3/aarch64-apple-darwin`, `extra_data` `retc/v0.1.0/macos`. `vergen_git_sha`
/// has 8 characters, as Reth's metrics and `engine_getClientVersionV1` carry (the engine API wants
/// the first four bytes); the other fields use 7.
pub fn retc_version_metadata(
    build: &BuildInfo,
    reth: &RethCliVersionConsts,
) -> RethCliVersionConsts {
    let BuildInfo { pkg_version, git_sha, build_timestamp, target_triple, features, profile } =
        *build;
    let sha7 = abbreviate(git_sha, 7);
    RethCliVersionConsts {
        name_client: Cow::Borrowed(DISPLAY_NAME),
        cargo_pkg_version: Cow::Borrowed(pkg_version),
        vergen_git_sha_long: Cow::Borrowed(git_sha),
        vergen_git_sha: Cow::Borrowed(abbreviate(git_sha, 8)),
        vergen_build_timestamp: Cow::Borrowed(build_timestamp),
        vergen_cargo_target_triple: Cow::Borrowed(target_triple),
        vergen_cargo_features: Cow::Borrowed(features),
        short_version: Cow::Owned(format!("{pkg_version} ({sha7})")),
        long_version: Cow::Owned(format!(
            "Version: {pkg_version}\nCommit SHA: {git_sha}\nBuild Timestamp: {build_timestamp}\n\
             Build Features: {features}\nBuild Profile: {profile}\nBuilt on reth: {} (commit {})",
            reth.cargo_pkg_version, reth.vergen_git_sha_long,
        )),
        build_profile_name: Cow::Borrowed(profile),
        p2p_client_version: Cow::Owned(format!(
            "{CLIENT_NAME}/v{pkg_version}-{sha7}/{target_triple}"
        )),
        extra_data: Cow::Owned(extra_data(pkg_version)),
    }
}

/// The default of `--miner.extradata`, which `init_identity` also gives Reth's payload builder
/// values: `retc/v0.1.0/macos`. A header's extra data is at most 32 bytes.
fn extra_data(pkg_version: &str) -> String {
    format!("{CLIENT_NAME}/v{pkg_version}/{}", std::env::consts::OS)
}

/// Makes Retc the identity Reth reports. Call it first thing in `main`, before the command line
/// is parsed (clap reads the defaults while it builds the command): the metadata is set once.
///
/// # Errors
///
/// If something has read or set the version metadata already.
pub fn init_identity(build: BuildInfo) -> eyre::Result<()> {
    let metadata = retc_version_metadata(&build, &reth_version_metadata());
    let extra_data = metadata.extra_data.to_string();
    if try_init_version_metadata(metadata).is_err() {
        eyre::bail!("the version metadata was set before Retc's identity");
    }
    // Hooks of Reth for what its own version would otherwise name. Their only failure is a
    // second initialisation, which `try_init_version_metadata` above already ruled out for a
    // process that calls this once.
    let _ = DefaultTraceValues::default()
        .with_service_name(CLIENT_NAME)
        .with_service_version(build.pkg_version)
        .try_init();
    let _ = DefaultPayloadBuilderValues::default().with_extra_data(extra_data).try_init();
    crate::cli::init_defaults();
    Ok(())
}

/// `Retc 0.1.0-c960ab3 (Reth 2.12.1-749867f)`: Retc's version and the Reth it is built on, for
/// the startup line. `retc` is what the process reports (`version_metadata()`), `reth` what Reth
/// reports of itself.
pub fn client_version_of(retc: &RethCliVersionConsts, reth: &RethCliVersionConsts) -> String {
    format!("{DISPLAY_NAME} {} (Reth {})", release(retc), release(reth))
}

/// A version with the abbreviated commit: `0.1.0-c960ab3`.
fn release(meta: &RethCliVersionConsts) -> String {
    format!("{}-{}", meta.cargo_pkg_version, abbreviate(&meta.vergen_git_sha_long, 7))
}

#[cfg(test)]
mod tests {
    use super::*;

    const BUILD: BuildInfo = BuildInfo {
        pkg_version: "0.1.0",
        git_sha: "c960ab3f1e2d3c4b5a69788796a5b4c3d2e1f001",
        build_timestamp: "2026-11-14T10:00:00.000000000Z",
        target_triple: "aarch64-apple-darwin",
        features: "jemalloc",
        profile: "debug",
    };

    fn metadata() -> RethCliVersionConsts {
        retc_version_metadata(&BUILD, &reth_version_metadata())
    }

    #[test]
    fn the_client_id_is_retcs_name_version_commit_and_target() {
        assert_eq!(metadata().p2p_client_version, "retc/v0.1.0-c960ab3/aarch64-apple-darwin");
    }

    #[test]
    fn the_short_and_the_long_version_are_retcs() {
        let meta = metadata();
        assert_eq!(meta.name_client, "Retc");
        assert_eq!(meta.short_version, "0.1.0 (c960ab3)");
        assert_eq!(meta.vergen_git_sha, "c960ab3f");
        let lines: Vec<_> = meta.long_version.lines().collect();
        assert_eq!(lines.len(), 6, "{}", meta.long_version);
        assert_eq!(lines[0], "Version: 0.1.0");
        assert_eq!(lines[1], format!("Commit SHA: {}", BUILD.git_sha));
        assert_eq!(lines[2], "Build Timestamp: 2026-11-14T10:00:00.000000000Z");
        assert_eq!(lines[3], "Build Features: jemalloc");
        assert_eq!(lines[4], "Build Profile: debug");
    }

    #[test]
    fn the_long_version_names_the_reth_it_is_built_on() {
        let reth = reth_version_metadata();
        let meta = metadata();
        let line = meta.long_version.lines().last().unwrap();
        let (version, sha) = (&reth.cargo_pkg_version, &reth.vergen_git_sha_long);
        let expected = format!("Built on reth: {version} (commit {sha})");
        assert_eq!(line, expected);
        assert!(!meta.long_version.contains("reth/v"), "{}", meta.long_version);
    }

    #[test]
    fn the_extra_data_names_retc_and_fits_the_32_bytes_of_a_header() {
        let extra = metadata().extra_data;
        assert_eq!(extra, format!("retc/v0.1.0/{}", std::env::consts::OS));
        assert!(extra.len() <= 32, "{extra}");
        // A pre-release version still fits.
        assert!(extra_data("0.10.0-alpha.1").len() <= 32);
    }

    #[test]
    fn a_build_outside_a_git_checkout_reports_unknown() {
        let build = BuildInfo { git_sha: "unknown", ..BUILD };
        let meta = retc_version_metadata(&build, &reth_version_metadata());
        assert_eq!(meta.p2p_client_version, "retc/v0.1.0-unknown/aarch64-apple-darwin");
        assert_eq!(meta.short_version, "0.1.0 (unknown)");
        assert_eq!(meta.vergen_git_sha, "unknown");
    }

    #[test]
    fn the_startup_line_names_retc_and_reth_each_once() {
        let reth = reth_version_metadata();
        let line = client_version_of(&metadata(), &reth);
        let sha = abbreviate(&reth.vergen_git_sha_long, 7);
        assert_eq!(line, format!("Retc 0.1.0-c960ab3 (Reth {}-{sha})", reth.cargo_pkg_version));
    }
}
