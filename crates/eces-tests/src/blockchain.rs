//! The `blockchain_test` fixtures, with Reth's `ef-tests` fixture models and Retc's own
//! [`Network`] (an unknown name fails to load), each case run by [`crate::shim::run_case`].

use crate::{
    exec::FixtureReceipt,
    in_directory,
    known::{self, KnownFailure, INVALID_RECEIPTS_ROOT},
    network::CHAIN_ID,
    panic_message,
    shim::run_case::run_case,
    Fork, Format, Network, Outcome,
};
use alloy_primitives::{Address, Bytes, B256, U256};
use ef_tests::models::{Account, Header, SealEngine, State};
use serde::{de::IgnoredAny, Deserialize};
use std::collections::BTreeMap;

/// A blockchain test: the fields of Reth's `BlockchainTest`, with Retc's network type.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BlockchainTest {
    /// Genesis block header.
    pub genesis_block_header: Header,
    /// The encoded genesis block.
    #[serde(rename = "genesisRLP")]
    pub genesis_rlp: Bytes,
    /// Block data.
    pub blocks: Vec<Block>,
    /// The state after the last valid block.
    pub post_state: BTreeMap<Address, Account>,
    /// The test pre-state.
    pub pre: State,
    /// Hash of the last valid block.
    pub lastblockhash: B256,
    /// The network, a fork or a transition between two.
    pub network: Network,
    /// The network again, and the chain id.
    pub config: Config,
    /// Engine spec: no proof of work, the only one the fixtures have.
    pub seal_engine: SealEngine,
    /// Where the fixture comes from.
    #[serde(rename = "_info")]
    pub info: IgnoredAny,
}

/// The chain configuration of a fixture.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The network.
    pub network: Option<Network>,
    /// The chain id, which is the one of every network.
    pub chainid: U256,
}

/// A block of a blockchain test. The other fields of the fixture restate its encoding.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Block {
    /// The encoded block.
    pub rlp: Bytes,
    /// The exception that refuses the block, if it is invalid.
    pub expect_exception: Option<String>,
    /// The receipts of a valid block.
    #[serde(default)]
    pub receipts: Vec<FixtureReceipt>,
    /// What an invalid block was built from.
    #[serde(rename = "rlp_decoded")]
    pub rlp_decoded: Option<DecodedBlock>,
}

/// What an invalid block was built from: its transactions' prices.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DecodedBlock {
    /// The transactions.
    #[serde(default)]
    pub transactions: Vec<Prices>,
}

/// The prices of a transaction, and what tells a set code transaction's known failure.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Prices {
    /// Chain id.
    pub chain_id: Option<U256>,
    /// The authorizations of a set code transaction.
    pub authorization_list: Option<Vec<IgnoredAny>>,
    /// Gas price; a value above 256 bits is `U256::MAX`.
    #[serde(default, deserialize_with = "saturating")]
    pub gas_price: Option<U256>,
    /// Fee cap.
    #[serde(default, deserialize_with = "saturating")]
    pub max_fee_per_gas: Option<U256>,
    /// Priority fee cap.
    #[serde(default, deserialize_with = "saturating")]
    pub max_priority_fee_per_gas: Option<U256>,
}

/// A hex quantity, `U256::MAX` when it does not fit in 256 bits.
fn saturating<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<U256>, D::Error> {
    let Some(text) = Option::<String>::deserialize(deserializer)? else { return Ok(None) };
    let digits = text.strip_prefix("0x").ok_or_else(|| serde::de::Error::custom("not hex"))?;
    let digits = digits.trim_start_matches('0');
    if digits.len() > 64 {
        return Ok(Some(U256::MAX));
    }
    U256::from_str_radix(if digits.is_empty() { "0" } else { digits }, 16)
        .map(Some)
        .map_err(serde::de::Error::custom)
}

impl Block {
    /// The known failure the block is expected to have, from its fixture alone, when it runs as
    /// block `number` of `network`.
    pub fn known_failure(&self, network: Network, number: u64) -> Option<KnownFailure> {
        let atlantis = network.activation(Fork::Atlantis).unwrap_or(u64::MAX);
        let transactions = self.rlp_decoded.iter().flat_map(|block| &block.transactions);
        if self.expect_exception.as_deref() == Some(INVALID_RECEIPTS_ROOT) && number < atlantis {
            Some(KnownFailure::ReceiptsRootBeforeAtlantis)
        } else if !known::names_price_overflow(self.expect_exception.as_deref()) &&
            transactions.clone().any(|tx| {
                known::above_u128([tx.gas_price, tx.max_fee_per_gas, tx.max_priority_fee_per_gas])
            })
        {
            Some(KnownFailure::GasPriceAboveU128)
        } else if transactions.into_iter().any(|tx| {
            known::empty_authorizations_on_another_chain(
                tx.authorization_list.as_ref().map(Vec::len),
                tx.chain_id,
                CHAIN_ID,
                self.expect_exception.as_deref(),
            )
        }) {
            Some(KnownFailure::EmptyAuthorizationListBeforeChainId)
        } else {
            None
        }
    }
}

impl BlockchainTest {
    /// Runs the case and holds the outcome to the fixture, or to the known failures of its blocks:
    /// the distinct ones it confirmed.
    pub fn run(&self, network: &str) -> Outcome {
        in_directory(&self.network.to_string(), network)?;
        if self.config.chainid != U256::from(CHAIN_ID) ||
            self.config.network.is_some_and(|network| network != self.network)
        {
            return Err(format!("the config {:?} is not the network's", self.config));
        }
        let mut confirmed = run_case(self)?;
        confirmed.sort_unstable();
        confirmed.dedup();
        Ok(confirmed)
    }
}

/// The `blockchain_test` format.
#[derive(Debug)]
pub struct BlockchainTests;

impl Format for BlockchainTests {
    type File = BTreeMap<String, BlockchainTest>;

    fn run(file: &Self::File, network: &str) -> Vec<(String, Outcome)> {
        file.iter().map(|(name, case)| (name.clone(), run_on_own_thread(case, network))).collect()
    }
}

/// Stack size of the thread of a case: the EVM recurses natively per call frame, so a 1024-deep
/// call chain needs more than the 2 MiB default.
const CASE_STACK_SIZE: usize = 8 * 1024 * 1024;

/// Runs a case on a thread of its own, and turns a panic into a failure.
///
/// `Cases::run` runs the cases on a rayon pool, and Reth's providers use rayon. A pool worker that
/// waits there takes up another case on top of the first, so a run holds thousands of open
/// databases at once; a thread outside the pool uses the global pool instead.
fn run_on_own_thread(case: &BlockchainTest, network: &str) -> Outcome {
    std::thread::scope(|scope| {
        std::thread::Builder::new()
            .stack_size(CASE_STACK_SIZE)
            .spawn_scoped(scope, || case.run(network))
            .expect("failed to spawn the thread of a case")
            .join()
            .unwrap_or_else(|panic| Err(format!("the case panicked: {}", panic_message(&*panic))))
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn block(exception: Option<&str>) -> Block {
        Block { expect_exception: exception.map(str::to_string), ..Default::default() }
    }

    #[test]
    fn a_receipts_root_exception_before_atlantis_is_a_known_failure() {
        let receipts = block(Some(INVALID_RECEIPTS_ROOT));
        let known = Some(KnownFailure::ReceiptsRootBeforeAtlantis);
        for network in ["Frontier", "Gotham", "DefuseDifficultyBomb"] {
            assert_eq!(receipts.known_failure(Network::from_name(network).unwrap(), 1), known);
        }
        // A transition: block 4 is before the fork at block 5, block 5 is in it.
        let transition = Network::from_name("DefuseDifficultyBombToAtlantisAt5").unwrap();
        assert_eq!(receipts.known_failure(transition, 4), known);
        assert_eq!(receipts.known_failure(transition, 5), None);
    }

    #[test]
    fn other_blocks_are_not_known_failures() {
        let frontier = Network::from_name("Frontier").unwrap();
        for network in ["Atlantis", "Spiral"] {
            let network = Network::from_name(network).unwrap();
            assert_eq!(block(Some(INVALID_RECEIPTS_ROOT)).known_failure(network, 1), None);
        }
        assert_eq!(block(None).known_failure(frontier, 1), None);
        let other = block(Some("BlockException.INVALID_STATE_ROOT"));
        assert_eq!(other.known_failure(frontier, 1), None);
        let both = "BlockException.INVALID_RECEIPTS_ROOT|BlockException.INVALID_LOG_BLOOM";
        assert_eq!(block(Some(both)).known_failure(frontier, 1), None);
    }

    #[test]
    fn a_gas_price_above_u128_is_a_known_failure_of_its_own_block() {
        let frontier = Network::from_name("Frontier").unwrap();
        let price = |gas_price| Block {
            rlp_decoded: Some(DecodedBlock {
                transactions: vec![Prices { gas_price: Some(gas_price), ..Default::default() }],
            }),
            ..block(Some("TransactionException.INSUFFICIENT_ACCOUNT_FUNDS"))
        };
        let above = U256::from(u128::MAX) + U256::from(1);
        assert_eq!(price(above).known_failure(frontier, 1), Some(KnownFailure::GasPriceAboveU128));
        assert_eq!(price(U256::from(u128::MAX)).known_failure(frontier, 1), None);
    }

    #[test]
    fn an_unknown_network_fails_to_load() {
        let err = serde_json::from_str::<Network>("\"Constantinople\"").unwrap_err();
        assert!(err.to_string().contains("unknown network Constantinople"), "{err}");
    }

    #[test]
    fn an_unknown_seal_engine_fails_to_load() {
        let err = serde_json::from_str::<SealEngine>("\"Ethash\"").unwrap_err();
        assert!(err.to_string().contains("Ethash"), "{err}");
    }
}
