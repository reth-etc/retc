//! Build-time data for Retc's own identity: the commit, build timestamp, target, features and
//! profile that `retc --version`, the devp2p client id and the metrics report.
//!
//! Same mechanism as Reth's `crates/node/core/build.rs` (`smolgen`), but run in `bin/retc`, so
//! `git` answers for the Retc checkout and not for Reth's. A build from a source tarball (no
//! `.git`) falls back to `unknown`. Values are emitted as `RETC_*`, formatted in
//! `etc_node::version` (unit-tested there) and read by `src/main.rs` with `env!`.

use smolgen::{Build, Cargo, Emitter, Gitcl};
use std::{env, error::Error};

fn main() -> Result<(), Box<dyn Error>> {
    let mut emitter = Emitter::default();
    // Without a git checkout the git values fall back instead of failing the build.
    emitter.default_on_error();
    emitter.add_instructions(&Build::builder().build_timestamp(true).build())?;
    emitter.add_instructions(&Cargo::builder().features(true).target_triple(true).build())?;
    // Reruns this script when HEAD or the ref it points to changes: a new commit rebuilds only
    // this package (the Retc binary), not the crates it depends on.
    emitter.add_instructions(&Gitcl::builder().sha(false).rerun_on_head_change(true).build())?;
    emitter.emit_and_set()?;

    // A full SHA is 40 hex digits (64 in a SHA-256 repository); anything else is a fallback.
    let sha = env::var("VERGEN_GIT_SHA")?;
    let sha = if sha.len() >= 40 && sha.bytes().all(|b| b.is_ascii_hexdigit()) {
        sha
    } else {
        "unknown".to_owned()
    };
    println!("cargo:rustc-env=RETC_GIT_SHA={sha}");
    println!("cargo:rustc-env=RETC_BUILD_TIMESTAMP={}", env::var("VERGEN_BUILD_TIMESTAMP")?);
    println!("cargo:rustc-env=RETC_TARGET_TRIPLE={}", env::var("VERGEN_CARGO_TARGET_TRIPLE")?);
    println!("cargo:rustc-env=RETC_FEATURES={}", env::var("VERGEN_CARGO_FEATURES")?);

    // The profile name, from the output directory (`target/<profile>/build/<pkg>/out`), as Reth
    // does: `PROFILE` only says `debug` or `release`, never a custom profile such as `maxperf`.
    let out_dir = env::var("OUT_DIR")?;
    let profile = out_dir.rsplit(std::path::MAIN_SEPARATOR).nth(3).unwrap_or("unknown");
    println!("cargo:rustc-env=RETC_BUILD_PROFILE={profile}");
    Ok(())
}
