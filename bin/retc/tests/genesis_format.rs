//! `retc init` on an empty datadir with Mordor in the Ethereum Classic genesis format writes
//! Mordor's genesis block. Design: `README.md`, section "Running a node".

use std::{path::Path, process::Command};

/// Mordor's genesis fields and fork blocks; the built-in `mordor` has no alloc.
const MORDOR: &str = r#"{
  "config": {
    "chainId": 63, "networkId": 7, "homesteadBlock": 0, "gasRepriceBlock": 0, "dieHardBlock": 0,
    "gothamBlock": 0, "defuseDifficultyBombBlock": 0, "atlantisBlock": 0, "aghartaBlock": 301243,
    "phoenixBlock": 999983, "thanosBlock": 2520000, "magnetoBlock": 3985893,
    "mystiqueBlock": 5520000, "spiralBlock": 9957000, "ecip1017EraRounds": 2000000
  },
  "nonce": "0x0",
  "timestamp": "0x5d9676db",
  "extraData": "0x70686f656e697820636869636b656e206162737572642062616e616e61",
  "gasLimit": "0x2fefd8",
  "difficulty": "0x20000",
  "mixhash": "0x0000000000000000000000000000000000000000000000000000000000000000",
  "coinbase": "0x0000000000000000000000000000000000000000",
  "alloc": {}
}"#;

const MORDOR_HASH: &str = "0xa68ebde7932eccb177d38d55dcc6461a019dd795a681e59b5a3e4f3a7259a3f1";

fn init(dir: &Path, chain: &str) -> String {
    let output = Command::new(env!("CARGO_BIN_EXE_retc"))
        .env("RUST_BACKTRACE", "0")
        .args(["init", "--color", "never", "--chain", chain, "--datadir"])
        .arg(dir.join("data"))
        .arg("--log.file.directory")
        .arg(dir.join("logs"))
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    String::from_utf8(output.stdout).unwrap() + &String::from_utf8(output.stderr).unwrap()
}

#[test]
fn init_with_mordor_in_the_format_writes_mordors_genesis() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("mordor.json");
    std::fs::write(&file, MORDOR).unwrap();
    let log = init(dir.path(), file.to_str().unwrap());
    assert!(log.contains(&format!("Genesis block written hash={MORDOR_HASH}")), "{log}");
    // Reth's `init` refuses a datadir whose genesis is another chain's.
    init(dir.path(), "mordor");
}
