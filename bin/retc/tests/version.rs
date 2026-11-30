//! What the built binary says it is: `retc --version` is Retc's name, version and commit, and
//! names the Reth it is built on; `retc node --help` shows the client id `--identity` defaults to.
//! Design: `README.md`, section "Running a node" (Defaults of `retc node`, `retc --version`).

use std::process::Command;

fn retc(args: &[&str]) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_retc")).args(args).output().unwrap();
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn the_long_version_is_retcs_and_names_reth() {
    let version = retc(&["--version"]);
    let lines: Vec<_> = version.lines().collect();
    assert_eq!(lines[0], format!("Retc Version: {}", env!("CARGO_PKG_VERSION")), "{version}");
    assert!(lines[1].starts_with("Commit SHA: "), "{version}");
    assert!(lines.last().unwrap().starts_with("Built on reth: "), "{version}");
    assert!(!version.contains("Reth"), "{version}");
}

#[test]
fn the_short_version_is_retcs() {
    let version = retc(&["-V"]);
    assert!(version.starts_with(&format!("Retc {} (", env!("CARGO_PKG_VERSION"))), "{version}");
}

#[test]
fn the_identity_defaults_to_the_retc_client_id() {
    let help = retc(&["node", "--help"]);
    let default = format!("[default: retc/v{}-", env!("CARGO_PKG_VERSION"));
    let at = help.find(&default).unwrap_or_else(|| panic!("no retc identity in:\n{help}"));
    // `retc/v<version>-<commit>/<target triple>`.
    let id = help[at..].lines().next().unwrap().trim_end_matches(']');
    let parts: Vec<_> = id.split('/').collect();
    assert_eq!(parts.len(), 3, "{id}");
    assert!(parts[2].contains('-'), "no target triple in {id}");
}
