//! The difficulty tests, against Retc's difficulty formula. A vector's network is the fork active
//! at its block on Ethereum Classic mainnet, and it runs with the mainnet schedule, as the
//! difficulty bomb counts from absolute block numbers.

use crate::{in_directory, Fork, Format, Outcome};
use alloy_consensus::{Header, EMPTY_OMMER_ROOT_HASH};
use alloy_primitives::{B256, U256};
use etc_chainspec::{EtcChainSpec, EtcForkBlocks, CLASSIC};
use etc_consensus::{EtcConsensus, RequiredBlocks};
use serde::Deserialize;
use std::collections::BTreeMap;

/// A difficulty test file: the vectors of each network, and an `_info` entry.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DifficultyFile {
    difficulty: BTreeMap<String, serde_json::Value>,
}

/// One vector.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Vector {
    parent_timestamp: U256,
    parent_difficulty: U256,
    /// 0 or 1: whether the parent has ommers.
    parent_uncles: U256,
    current_timestamp: U256,
    current_block_number: U256,
    current_difficulty: U256,
}

/// The difficulty test format.
#[derive(Debug)]
pub struct DifficultyTests;

impl Format for DifficultyTests {
    type File = DifficultyFile;

    fn run(file: &Self::File, network: &str) -> Vec<(String, Outcome)> {
        let consensus = EtcConsensus::with_required(CLASSIC.clone(), RequiredBlocks::none());
        let mut results = Vec::new();
        for (name, vectors) in file.difficulty.iter().filter(|(name, _)| *name != "_info") {
            // A difficulty test has no transition: only a fork is a network.
            let vectors = Fork::from_name(name)
                .ok_or_else(|| format!("unknown network {name}"))
                .and_then(|fork| {
                    in_directory(name, network)?;
                    let vectors = BTreeMap::<String, Vector>::deserialize(vectors)
                        .map_err(|err| err.to_string())?;
                    if vectors.is_empty() {
                        return Err("the network has no vector".to_string());
                    }
                    Ok((fork, vectors))
                });
            match vectors {
                Ok((fork, vectors)) => results.extend(vectors.iter().map(|(name, vector)| {
                    let outcome = run_vector(&consensus, fork, vector).map(|()| Vec::new());
                    (format!("{fork} {name}"), outcome)
                })),
                Err(err) => results.push((name.clone(), Err(err))),
            }
        }
        results
    }
}

/// The block at which `fork` activates on mainnet, `None` for a fork not scheduled there.
const fn mainnet_activation(fork: Fork) -> Option<u64> {
    let blocks = EtcForkBlocks::classic();
    match fork {
        Fork::Frontier => Some(0),
        Fork::Homestead => blocks.homestead,
        Fork::GasReprice => blocks.gas_reprice,
        Fork::DieHard => blocks.die_hard,
        Fork::Gotham => blocks.gotham,
        Fork::DefuseDifficultyBomb => blocks.defuse,
        Fork::Atlantis => blocks.atlantis,
        Fork::Agharta => blocks.agharta,
        Fork::Phoenix => blocks.phoenix,
        Fork::Thanos => blocks.thanos,
        Fork::Magneto => blocks.magneto,
        Fork::Mystique => blocks.mystique,
        Fork::Spiral => blocks.spiral,
        Fork::Wasp => blocks.wasp,
    }
}

fn run_vector(
    consensus: &EtcConsensus<EtcChainSpec>,
    fork: Fork,
    vector: &Vector,
) -> Result<(), String> {
    let to_u64 = |value: U256, what: &str| {
        u64::try_from(value).map_err(|_| format!("{what} {value} exceeds 64 bits"))
    };
    let number = to_u64(vector.current_block_number, "currentBlockNumber")?;

    // The network must be the fork active at the block on mainnet.
    let active = Fork::ALL
        .into_iter()
        .rev()
        .find(|candidate| mainnet_activation(*candidate).is_some_and(|block| block <= number))
        .expect("Frontier is active from block 0");
    if active != fork {
        return Err(format!("block {number} is in {active} on mainnet, not in {fork}"));
    }
    let parent_number =
        number.checked_sub(1).ok_or_else(|| "the genesis block has no parent".to_string())?;

    let ommers_hash = match to_u64(vector.parent_uncles, "parentUncles")? {
        0 => EMPTY_OMMER_ROOT_HASH,
        // Only whether the parent has ommers matters, not which.
        1 => B256::repeat_byte(1),
        other => return Err(format!("parentUncles is {other}, not 0 or 1")),
    };
    let parent = Header {
        number: parent_number,
        timestamp: to_u64(vector.parent_timestamp, "parentTimestamp")?,
        difficulty: vector.parent_difficulty,
        ommers_hash,
        ..Default::default()
    };
    let timestamp = to_u64(vector.current_timestamp, "currentTimestamp")?;
    let got = consensus.next_difficulty(&parent, timestamp);
    if got == vector.current_difficulty {
        Ok(())
    } else {
        Err(format!(
            "difficulty of block {number}: Retc computes {got}, the fixture has {}",
            vector.current_difficulty
        ))
    }
}
