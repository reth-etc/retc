//! The operator procedure for an unreadable fork mark, run on the built binary against a scratch
//! datadir: the node refuses to start, `retc fork-mark clear` removes the mark (only on a yes),
//! and the node starts. Design: `docs/architecture/sync.md`, "Clearing an unreadable fork mark".

use reth_db::{
    init_db,
    mdbx::DatabaseArguments,
    tables,
    transaction::{DbTx, DbTxMut},
    ClientVersion, Database,
};
use std::{
    io::{BufRead, BufReader, Write},
    net::TcpListener,
    path::Path,
    process::{Child, Command, Output, Stdio},
    sync::mpsc,
    thread,
    time::{Duration, Instant},
};

const KEY: &str = "etc_fork_mark";
const STARTED: &str = "PoW driver started";

fn retc(dir: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_retc"));
    command.env("RUST_BACKTRACE", "0");
    // Without it Reth logs to a directory under the user's cache.
    command.arg("--log.file.directory").arg(dir.join("logs"));
    command
}

/// `retc <command> --datadir D --chain mordor <rest>` to completion, with `stdin` as its input.
/// (Reth's `--datadir` belongs to the subcommand, so it goes before `clear` or `get`.)
fn run(dir: &Path, command: &str, rest: &[&str], stdin: &str) -> Output {
    let mut child = retc(dir)
        .arg(command)
        .arg("--datadir")
        .arg(dir.join("data"))
        .args(["--chain", "mordor"])
        .args(rest)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    child.stdin.take().unwrap().write_all(stdin.as_bytes()).unwrap();
    child.wait_with_output().unwrap()
}

fn free_port() -> String {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.local_addr().unwrap().port().to_string()
}

fn node(dir: &Path) -> Child {
    retc(dir)
        .args(["node", "--disable-discovery", "--no-persist-peers", "--ipcdisable", "--chain"])
        .args(["mordor", "--port", &free_port(), "--authrpc.port", &free_port(), "--datadir"])
        .arg(dir.join("data"))
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap()
}

/// The text a node prints (both streams) until it exits, or until `needle` shows up and the node
/// is killed. `None` when neither happens within a minute.
fn watch(mut child: Child, needle: Option<&str>) -> Option<(String, Option<i32>)> {
    let (tx, rx) = mpsc::channel();
    for stream in [
        Box::new(child.stdout.take().unwrap()) as Box<dyn std::io::Read + Send>,
        Box::new(child.stderr.take().unwrap()),
    ] {
        let tx = tx.clone();
        thread::spawn(move || {
            for line in BufReader::new(stream).lines().map_while(Result::ok) {
                if tx.send(line).is_err() {
                    break;
                }
            }
        });
    }
    drop(tx);
    let deadline = Instant::now() + Duration::from_mins(1);
    let mut text = String::new();
    let mut found = false;
    let mut exited = false;
    while let Some(left) = deadline.checked_duration_since(Instant::now()) {
        match rx.recv_timeout(left) {
            Ok(line) => {
                text.push_str(&line);
                text.push('\n');
                found = needle.is_some_and(|needle| line.contains(needle));
                if found {
                    break;
                }
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                exited = true;
                break;
            }
            Err(mpsc::RecvTimeoutError::Timeout) => break,
        }
    }
    if !exited {
        let _ = child.kill();
    }
    let status = child.wait().ok().and_then(|status| status.code());
    (found || exited).then_some((text, status))
}

fn put_mark(dir: &Path, bytes: Vec<u8>) {
    let db =
        init_db(dir.join("data/db"), DatabaseArguments::new(ClientVersion::default())).unwrap();
    let tx = db.tx_mut().unwrap();
    tx.put::<tables::Metadata>(KEY.to_string(), bytes).unwrap();
    tx.commit().unwrap();
}

fn text(output: &Output) -> String {
    format!(
        "{}{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    )
}

#[test]
fn an_unreadable_fork_mark_is_cleared_on_purpose_and_the_node_starts() {
    let dir = tempfile::tempdir().unwrap();
    let dir = dir.path();
    let init = run(dir, "init", &[], "");
    assert!(init.status.success(), "{}", text(&init));

    // An unknown version: written by another build.
    put_mark(dir, vec![2; 49]);

    // The node refuses to start and names the way out.
    let (out, status) = watch(node(dir), None).expect("the node exits");
    assert_ne!(status, Some(0), "{out}");
    assert!(out.contains(KEY) && out.contains("retc fork-mark clear"), "{out}");

    // Without a yes the mark stays.
    let declined = run(dir, "fork-mark", &["clear"], "");
    assert!(declined.status.success(), "{}", text(&declined));
    assert!(text(&declined).contains("aborted"), "{}", text(&declined));
    let get = |dir: &Path| text(&run(dir, "db", &["get", "mdbx", "Metadata", KEY], ""));
    assert!(!get(dir).contains("No content"), "{}", get(dir));

    let cleared = run(dir, "fork-mark", &["clear", "--force"], "");
    assert!(cleared.status.success(), "{}", text(&cleared));
    assert!(text(&cleared).contains("removed"), "{}", text(&cleared));
    assert!(get(dir).contains("No content"), "{}", get(dir));

    let (out, _) = watch(node(dir), Some(STARTED)).expect("the node starts");
    assert!(out.contains(STARTED), "{out}");
}
