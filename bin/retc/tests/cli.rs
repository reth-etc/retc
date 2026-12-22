//! What the built binary's command line says and refuses: Retc's header, no Ethereum or Reth
//! infrastructure in the help, Retc's snapshot host alone, none of the flags that do not apply.
//! Design: `README.md`, section "Running a node".

use std::{
    io::{BufRead, BufReader},
    net::TcpListener,
    process::{Command, Output, Stdio},
    time::{Duration, Instant},
};

fn retc(args: &[&str]) -> Output {
    Command::new(env!("CARGO_BIN_EXE_retc")).args(args).output().unwrap()
}

fn stdout(args: &[&str]) -> String {
    let output = retc(args);
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).unwrap()
}

#[test]
fn no_arguments_print_the_help_with_retcs_header_and_exit_with_2() {
    let output = retc(&[]);
    assert_eq!(output.status.code(), Some(2), "{output:?}");
    let help = String::from_utf8(output.stderr).unwrap();
    assert!(help.starts_with("Retc, an Ethereum Classic node\n"), "{help}");
    assert!(help.contains("Usage: retc [OPTIONS] <COMMAND>"), "{help}");
    assert!(!help.contains("Reth\n"), "{help}");
    for args in [&["help"][..], &["-h"], &["--help"]] {
        let help = stdout(args);
        assert!(help.starts_with("Retc, an Ethereum Classic node\n"), "{args:?}: {help}");
    }
}

/// Runs `retc download` behind a local proxy that hangs up, and returns the first line the proxy
/// got: what the command asked to connect to. Nothing leaves the machine.
fn first_connection_of(args: &[&str]) -> String {
    let proxy = TcpListener::bind("127.0.0.1:0").unwrap();
    let url = format!("http://{}", proxy.local_addr().unwrap());
    proxy.set_nonblocking(true).unwrap();
    let datadir = tempfile::tempdir().unwrap();
    let mut command = Command::new(env!("CARGO_BIN_EXE_retc"));
    command.args(args).arg("--datadir").arg(datadir.path());
    for name in ["HTTP_PROXY", "http_proxy", "NO_PROXY", "no_proxy", "REQUEST_METHOD"] {
        command.env_remove(name);
    }
    for name in ["HTTPS_PROXY", "https_proxy", "ALL_PROXY", "all_proxy"] {
        command.env(name, &url);
    }
    let mut child = command.stdout(Stdio::null()).stderr(Stdio::null()).spawn().unwrap();
    let start = Instant::now();
    let stream = loop {
        if let Ok((stream, _)) = proxy.accept() {
            break stream;
        }
        let exited = child.try_wait().unwrap();
        if exited.is_some() || start.elapsed() > Duration::from_secs(30) {
            let _ = child.kill();
            panic!("{args:?}: no connection through the proxy ({exited:?})");
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    stream.set_nonblocking(false).unwrap();
    stream.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
    let mut line = String::new();
    BufReader::new(&stream).read_line(&mut line).unwrap();
    // The command retries or fails once the proxy hangs up: neither is under test.
    let _ = child.kill();
    child.wait().unwrap();
    line
}

#[test]
fn download_without_a_source_asks_retcs_host_alone() {
    for args in [
        &["download", "--minimal", "-y"][..],
        &["download", "--chain", "mordor", "--full"],
        &["download", "--list"],
    ] {
        let line = first_connection_of(args);
        assert!(line.starts_with("CONNECT snapshots.retc.dev:443 "), "{args:?}: {line:?}");
    }
}

#[test]
fn the_download_help_names_retcs_snapshot_host_alone() {
    let help = stdout(&["download", "--help"]);
    let lower = help.to_lowercase();
    for word in ["reth.rs", "publicnode", "ethereum mainnet"] {
        assert!(!lower.contains(word), "{word}: {help}");
    }
    assert!(help.contains("https://snapshots.retc.dev"), "{help}");
    for flag in ["--list", "--manifest-url", "--manifest-path", "-u"] {
        assert!(help.contains(flag), "{flag}: {help}");
    }
}

#[test]
fn snapshot_manifest_defaults_to_the_chain_id_of_classic() {
    let help = stdout(&["snapshot-manifest", "--help"]);
    let at = help.find("--chain-id").unwrap();
    let section = &help[at..];
    let section = &section[..section.find("--blocks-per-file").unwrap_or(section.len())];
    assert!(section.contains("[default: 61]"), "{section}");
    assert!(section.contains("61 (classic)") && section.contains("63 (mordor)"), "{section}");
}

#[test]
fn the_node_help_names_no_reth_host_and_lists_no_flag_that_is_refused() {
    let help = stdout(&["node", "--help"]);
    for word in [
        "reth.rs",
        "publicnode",
        "etherscan",
        "--dev",
        "--builder.extradata",
        "--blobpool.",
        "--txpool.blob",
        "pre-merge",
        "skip-fcu",
        "/tmp/reth",
        "reth.log",
        "mainnet/jwt.hex",
    ] {
        assert!(!help.contains(word), "{word} is in the help of retc node");
    }
    for word in [
        "[default: /tmp/retc.ipc]",
        "[default: retc.log]",
        "/tmp/retc_engine_api.ipc",
        "--debug.tip",
        "--debug.max-block",
        "--mine\n",
        "--miner.etherbase",
        "--miner.noverify",
        "--builder.gaslimit",
        "--miner.threads",
        "--ethash.dagdir",
        "--ethash.dagsinmem",
        "--ethash.dagsondisk",
    ] {
        assert!(help.contains(word), "{word} is not in the help of retc node");
    }
}

#[test]
fn flags_that_do_not_apply_are_refused_before_anything_starts() {
    let datadir = tempfile::tempdir().unwrap();
    let datadir = datadir.path().to_str().unwrap();
    for (args, flag) in [
        (&["node", "--dev"][..], "--dev"),
        (&["node", "--dev.block-time", "5s"], "--dev.block-time"),
        (&["node", "--debug.skip-fcu", "3"], "--debug.skip-fcu"),
        (&["node", "--debug.etherscan"], "--debug.etherscan"),
        (&["node", "--builder.extradata", "abc"], "--builder.extradata"),
        (&["node", "--prune.bodies.pre-merge", "3"], "--prune.bodies.pre-merge"),
        (&["node", "--blobpool.pricebump", "3"], "--blobpool.pricebump"),
        (&["node", "--snap.v2"], "--snap.v2"),
    ] {
        let mut line = args.to_vec();
        line.extend(["--datadir", datadir]);
        let output = retc(&line);
        assert_eq!(output.status.code(), Some(2), "{args:?}: {output:?}");
        assert!(output.stdout.is_empty(), "{args:?}: {output:?}");
        let message = String::from_utf8(output.stderr).unwrap();
        assert!(message.contains(&format!("{flag} is not supported")), "{args:?}: {message}");
        assert!(message.contains("Usage: retc node"), "{args:?}: {message}");
    }
    assert_eq!(std::fs::read_dir(datadir).unwrap().count(), 0, "nothing was written");
}

#[test]
fn dev_mode_is_refused_with_the_reason() {
    let message = String::from_utf8(retc(&["node", "--dev"]).stderr).unwrap();
    assert!(message.contains("proof-of-authority"), "{message}");
    assert!(message.contains("--mine --miner.etherbase"), "{message}");
}

#[test]
fn dev_refusal_names_the_replacement() {
    for flag in ["--dev", "--auto-mine"] {
        let message = String::from_utf8(retc(&["node", flag]).stderr).unwrap();
        let replacement =
            "--chain <genesis.json> --mine --miner.etherbase <ADDRESS> --miner.threads <N>";
        assert!(message.contains(replacement), "{flag}: {message}");
        assert!(message.contains("minimumDifficulty"), "{flag}: {message}");
    }
}

/// Runs `retc` and kills it after `limit`, so a regression that starts a real node fails the test
/// instead of hanging it. Returns the output and whether the process was still running.
fn run_for(args: &[&str], limit: Duration) -> (Output, bool) {
    let mut child = Command::new(env!("CARGO_BIN_EXE_retc"))
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let start = Instant::now();
    let mut killed = false;
    while child.try_wait().unwrap().is_none() {
        if start.elapsed() > limit {
            child.kill().unwrap();
            killed = true;
            break;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    (child.wait_with_output().unwrap(), killed)
}

#[test]
fn an_unknown_rpc_module_is_refused_at_startup() {
    let datadir = tempfile::tempdir().unwrap();
    let datadir = datadir.path().to_str().unwrap();
    for flag in ["--http.api", "--ws.api"] {
        let line = ["node", "--chain", "mordor", "--datadir", datadir, flag, "eth,nonsense"];
        let (output, killed) = run_for(&line, Duration::from_secs(20));
        assert!(!killed, "{flag}: the node started: {output:?}");
        assert!(!output.status.success(), "{flag}: {output:?}");
        let message = String::from_utf8_lossy(&output.stderr);
        let expected = format!("Invalid RPC module 'nonsense' in {}", &flag[2..]);
        assert!(message.contains(&expected), "{flag}: {message}");
    }
}
