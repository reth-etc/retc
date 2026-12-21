//! Built-in checkpoints: one recent block `(number, hash)` of each public network, embedded from
//! `res/checkpoint/<network>.json` and held by the node as a required block, with the ladder
//! below it (one ancestor every [`LADDER_STEP`] blocks down to the highest pin of the chain
//! spec), each rung held as a required block too. The file is parsed when the network's spec is
//! first built; a malformed one fails this crate's tests.
//!
//! The file is `null` (no checkpoint) or `{ "number", "hash", "ladder": [{ "number", "hash" }] }`;
//! `ladder` is optional and ascending by number, all below `number`.
//! `scripts/update-checkpoint.sh` writes the whole file.
//!
//! Design: `docs/architecture/cheap-chain.md`, "The per-release checkpoint".

use alloy_primitives::B256;
use serde::Deserialize;
use std::str::FromStr;

/// The checkpoint file of Ethereum Classic mainnet.
pub(crate) const CLASSIC_CHECKPOINT: &str = include_str!("../res/checkpoint/classic.json");

/// The checkpoint file of the Mordor testnet.
pub(crate) const MORDOR_CHECKPOINT: &str = include_str!("../res/checkpoint/mordor.json");

/// The shape of a checkpoint file.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct CheckpointFile {
    number: u64,
    hash: String,
    #[serde(default)]
    ladder: Vec<RungFile>,
}

/// One rung of the ladder in a checkpoint file.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RungFile {
    number: u64,
    hash: String,
}

/// A parsed checkpoint file: the checkpoint and its ladder.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Checkpoint {
    /// The checkpoint `(number, hash)`.
    pub(crate) block: (u64, B256),
    /// The rungs `(number, hash)`, ascending by number, all below the checkpoint.
    pub(crate) ladder: Vec<(u64, B256)>,
}

/// `0x` followed by 64 hexadecimal digits that are not all zero, as `what` names it.
fn parse_hash(hash: &str, what: &str) -> eyre::Result<B256> {
    let digits = hash
        .strip_prefix("0x")
        .filter(|digits| digits.len() == 64)
        .ok_or_else(|| eyre::eyre!("the {what} hash must be 0x and 64 hex digits"))?;
    let hash = B256::from_str(digits)
        .map_err(|err| eyre::eyre!("the {what} hash is not hexadecimal: {err}"))?;
    eyre::ensure!(!hash.is_zero(), "the {what} hash must not be zero");
    Ok(hash)
}

/// Parses and validates the checkpoint file `json`; `None` is the file `null`. Numbers must be
/// above 0 and hashes `0x` plus 64 hexadecimal digits, not all zero; rung numbers must also be
/// strictly ascending and below the checkpoint's.
pub(crate) fn parse_checkpoint(json: &str) -> eyre::Result<Option<Checkpoint>> {
    let Some(file) = serde_json::from_str::<Option<CheckpointFile>>(json)? else {
        return Ok(None);
    };
    eyre::ensure!(file.number > 0, "the checkpoint number must be above 0");
    let hash = parse_hash(&file.hash, "checkpoint")?;
    let mut ladder: Vec<(u64, B256)> = Vec::with_capacity(file.ladder.len());
    for rung in file.ladder {
        eyre::ensure!(rung.number > 0, "a ladder rung number must be above 0");
        eyre::ensure!(
            rung.number < file.number,
            "the ladder rung {} is not below the checkpoint {}",
            rung.number,
            file.number
        );
        if let Some((previous, _)) = ladder.last() {
            eyre::ensure!(
                rung.number > *previous,
                "the ladder rungs must be ascending: {} follows {previous}",
                rung.number
            );
        }
        let rung_hash = parse_hash(&rung.hash, &format!("ladder rung {}", rung.number))?;
        ladder.push((rung.number, rung_hash));
    }
    Ok(Some(Checkpoint { block: (file.number, hash), ladder }))
}

/// The checkpoint of the embedded file `json` of `network`.
///
/// # Panics
///
/// When the file is malformed; the unit tests parse both embedded files, so a release cannot ship
/// one.
pub(crate) fn built_in(network: &str, json: &str) -> Option<(u64, B256)> {
    parse_built_in(network, json).map(|checkpoint| checkpoint.block)
}

/// The ladder of the embedded file `json` of `network`: empty when the file has no checkpoint or
/// ladder.
///
/// # Panics
///
/// When the file is malformed, as [`built_in`].
pub(crate) fn built_in_ladder(network: &str, json: &str) -> Vec<(u64, B256)> {
    parse_built_in(network, json).map(|checkpoint| checkpoint.ladder).unwrap_or_default()
}

fn parse_built_in(network: &str, json: &str) -> Option<Checkpoint> {
    parse_checkpoint(json)
        .unwrap_or_else(|err| panic!("the built-in {network} checkpoint is malformed: {err}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{CLASSIC, MORDOR};

    /// The distance between two rungs of the ladder, in blocks. `scripts/update-checkpoint.sh` has
    /// the same value (`LADDER_STEP`); a test of this crate reads it from there.
    const LADDER_STEP: u64 = 50_000;

    const HASH: &str = "0xe529780adc40d8c4c7269cd378d846ceed13dba253a8ec3114deb1b41cda9163";
    const OTHER: &str = "0xb653afe8c7f6bf5db009b09ce0a00ce3fce9858c9716ede6673569597bb787cd";

    fn file(number: &str, hash: &str) -> String {
        format!(r#"{{ "number": {number}, "hash": "{hash}" }}"#)
    }

    /// A file with the checkpoint 1000 and the rungs `rungs` (`ladder` is the JSON array).
    fn with_ladder(ladder: &str) -> String {
        format!(r#"{{ "number": 1000, "hash": "{HASH}", "ladder": {ladder} }}"#)
    }

    fn rung(number: &str, hash: &str) -> String {
        format!(r#"{{ "number": {number}, "hash": "{hash}" }}"#)
    }

    fn block(json: &str) -> (u64, B256) {
        parse_checkpoint(json).unwrap().unwrap().block
    }

    #[test]
    fn a_valid_file_is_parsed() {
        let (number, hash) = block(&file("25668000", HASH));
        assert_eq!(number, 25_668_000);
        assert_eq!(hash, B256::from_str(&HASH[2..]).unwrap());
        // Upper case digits are the same hash.
        let upper = format!("0x{}", HASH[2..].to_uppercase());
        assert_eq!(block(&file("1", &upper)).1, hash);
        // A file without a ladder has none.
        assert!(parse_checkpoint(&file("5", HASH)).unwrap().unwrap().ladder.is_empty());
    }

    #[test]
    fn null_means_no_checkpoint() {
        assert_eq!(parse_checkpoint("null\n").unwrap(), None);
    }

    #[test]
    fn a_malformed_file_is_refused() {
        let zero = format!("0x{}", "0".repeat(64));
        let cases = [
            ("number 0", file("0", HASH)),
            ("negative number", file("-1", HASH)),
            ("number as a string", file("\"5\"", HASH)),
            ("short hash", file("5", &HASH[..HASH.len() - 2])),
            ("long hash", file("5", &format!("{HASH}00"))),
            ("no 0x prefix", file("5", &HASH[2..])),
            ("not hex", file("5", &format!("0x{}", "z".repeat(64)))),
            ("zero hash", file("5", &zero)),
            ("no hash", r#"{ "number": 5 }"#.to_string()),
            ("no number", format!(r#"{{ "hash": "{HASH}" }}"#)),
            ("unknown key", format!(r#"{{ "number": 5, "hash": "{HASH}", "extra": 1 }}"#)),
            ("empty file", String::new()),
            ("not json", "0x1".to_string()),
        ];
        for (name, json) in cases {
            assert!(parse_checkpoint(&json).is_err(), "{name} must be refused: {json}");
        }
    }

    #[test]
    fn a_ladder_is_parsed_in_order() {
        let json = with_ladder(&format!("[{}, {}]", rung("100", OTHER), rung("550", HASH)));
        let checkpoint = parse_checkpoint(&json).unwrap().unwrap();
        assert_eq!(checkpoint.block, (1000, B256::from_str(&HASH[2..]).unwrap()));
        assert_eq!(
            checkpoint.ladder,
            [
                (100, B256::from_str(&OTHER[2..]).unwrap()),
                (550, B256::from_str(&HASH[2..]).unwrap())
            ]
        );
        // The same file through the two accessors the specs use.
        assert_eq!(built_in("test", &json), Some(checkpoint.block));
        assert_eq!(built_in_ladder("test", &json), checkpoint.ladder);
        // An empty ladder, and a file with none, are both no rungs; `null` has neither.
        assert!(built_in_ladder("test", &with_ladder("[]")).is_empty());
        assert!(built_in_ladder("test", &file("5", HASH)).is_empty());
        assert!(built_in_ladder("test", "null").is_empty());
    }

    #[test]
    fn a_malformed_ladder_is_refused() {
        let zero = format!("0x{}", "0".repeat(64));
        let cases = [
            ("rung 0", with_ladder(&format!("[{}]", rung("0", OTHER)))),
            ("rung at the checkpoint", with_ladder(&format!("[{}]", rung("1000", OTHER)))),
            ("rung above the checkpoint", with_ladder(&format!("[{}]", rung("1001", OTHER)))),
            (
                "descending rungs",
                with_ladder(&format!("[{}, {}]", rung("500", OTHER), rung("400", OTHER))),
            ),
            (
                "repeated rung number",
                with_ladder(&format!("[{}, {}]", rung("500", OTHER), rung("500", HASH))),
            ),
            ("zero hash", with_ladder(&format!("[{}]", rung("500", &zero)))),
            ("short hash", with_ladder(&format!("[{}]", rung("500", &OTHER[..60])))),
            ("no 0x prefix", with_ladder(&format!("[{}]", rung("500", &OTHER[2..])))),
            ("rung without a hash", with_ladder(r#"[{ "number": 500 }]"#)),
            ("rung without a number", with_ladder(&format!(r#"[{{ "hash": "{OTHER}" }}]"#))),
            (
                "unknown key in a rung",
                with_ladder(&format!(r#"[{{ "number": 500, "hash": "{OTHER}", "x": 1 }}]"#)),
            ),
            ("ladder not an array", with_ladder(&rung("500", OTHER))),
            ("ladder null", with_ladder("null")),
        ];
        for (name, json) in cases {
            assert!(parse_checkpoint(&json).is_err(), "{name} must be refused: {json}");
        }
    }

    /// The value of `name=NUMBER` in the update script.
    fn script_constant(script: &str, name: &str) -> u64 {
        let prefix = format!("{name}=");
        script
            .lines()
            .find_map(|line| line.strip_prefix(&prefix))
            .unwrap_or_else(|| panic!("scripts/update-checkpoint.sh has no {name}"))
            .parse()
            .unwrap_or_else(|err| panic!("{name} in scripts/update-checkpoint.sh: {err}"))
    }

    /// Both embedded files are valid (this is what stops a release with a bad file) and agree
    /// with the specs built from them.
    #[test]
    fn the_embedded_checkpoints_are_valid() {
        for (name, json, spec) in
            [("classic", CLASSIC_CHECKPOINT, &CLASSIC), ("mordor", MORDOR_CHECKPOINT, &MORDOR)]
        {
            let parsed = parse_checkpoint(json)
                .unwrap_or_else(|err| panic!("res/checkpoint/{name}.json is malformed: {err}"));
            assert_eq!(
                spec.checkpoint(),
                parsed.as_ref().map(|checkpoint| checkpoint.block),
                "{name}"
            );
            assert_eq!(
                spec.params.checkpoint_ladder,
                parsed.as_ref().map(|checkpoint| checkpoint.ladder.clone()).unwrap_or_default(),
                "{name}"
            );
            // A checkpoint, when there is one, is above the pins the spec already has.
            if let Some(Checkpoint { block: (number, _), .. }) = parsed {
                let highest_pin = spec.params.required_block_hashes.keys().next_back().unwrap();
                assert!(number > *highest_pin, "{name} checkpoint {number} is below a pin");
            }
        }
    }

    /// The embedded ladders are the one `scripts/update-checkpoint.sh` makes: a rung every
    /// `LADDER_STEP` blocks below the checkpoint, down to the highest pin and not below it, so
    /// that every full chunk below the checkpoint holds a required block.
    #[test]
    fn the_embedded_ladders_are_complete() {
        let script = include_str!("../../../scripts/update-checkpoint.sh");
        assert_eq!(script_constant(script, "LADDER_STEP"), LADDER_STEP);
        for (name, json, spec, pin_constant) in [
            ("classic", CLASSIC_CHECKPOINT, &CLASSIC, "CLASSIC_HIGHEST_PIN"),
            ("mordor", MORDOR_CHECKPOINT, &MORDOR, "MORDOR_HIGHEST_PIN"),
        ] {
            let checkpoint = parse_checkpoint(json).unwrap().expect("a built-in checkpoint");
            let highest_pin = *spec.params.required_block_hashes.keys().next_back().unwrap();
            assert_eq!(script_constant(script, pin_constant), highest_pin, "{name}");
            let mut expected: Vec<u64> = (1..)
                .map(|k| checkpoint.block.0.saturating_sub(k * LADDER_STEP))
                .take_while(|number| *number > highest_pin)
                .collect();
            expected.reverse();
            assert!(!expected.is_empty(), "{name}");
            let numbers: Vec<u64> = checkpoint.ladder.iter().map(|(number, _)| *number).collect();
            assert_eq!(numbers, expected, "{name}");
            // The rungs are not pins, and no rung or pin carries a hash another one carries.
            for (number, hash) in &checkpoint.ladder {
                assert!(!spec.params.required_block_hashes.contains_key(number), "{name} {number}");
                assert!(!hash.is_zero(), "{name} {number}");
            }
            let mut hashes: Vec<B256> = checkpoint.ladder.iter().map(|(_, hash)| *hash).collect();
            hashes.sort();
            hashes.dedup();
            assert_eq!(hashes.len(), checkpoint.ladder.len(), "{name}: a hash repeats");
        }
    }
}
