//! The `transaction_test` fixtures: a signed transaction and, for each fork, the sender, hash and
//! intrinsic gas a node finds, or the exception that refuses it. Run through [`crate::exec`].

use crate::{
    exec::{self, Account, BlockEnv, State},
    in_directory,
    network::CHAIN_ID,
    Fork, Format, Network, Outcome,
};
use alloy_consensus::Transaction as _;
use alloy_primitives::{Address, Bytes, B256, U256};
use etc_chainspec::EtcHardforks as _;
use etc_evm::spec::etc_version_at_block;
use evm2::{
    ethereum::{eip7702::eip7702_authorization_gas, intrinsic_and_floor_gas},
    EvmFeatures,
};
use reth_ethereum_primitives::TransactionSigned;
use reth_primitives_traits::Recovered;
use serde::Deserialize;
use std::collections::BTreeMap;

/// The block a transaction test runs in: the first of a chain of the fork, with room for any gas
/// limit.
const BLOCK_NUMBER: u64 = 1;

/// What a node of a fork makes of the transaction.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Expected {
    /// The transaction hash, of a valid transaction.
    pub hash: Option<B256>,
    /// The sender, of a valid transaction.
    pub sender: Option<Address>,
    /// The intrinsic gas; zero when the transaction is refused.
    pub intrinsic_gas: U256,
    /// The exception that refuses the transaction, several joined by `|` when clients report it
    /// differently.
    pub exception: Option<String>,
}

/// One test: a transaction and its outcome in each fork.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TransactionTest {
    /// The signed transaction, as sent over the network.
    pub txbytes: Bytes,
    /// The outcome by fork. An unknown fork fails to load.
    pub result: BTreeMap<Fork, Expected>,
    /// Where the fixture comes from.
    #[serde(rename = "_info")]
    pub info: serde::de::IgnoredAny,
}

/// The `transaction_test` format.
#[derive(Debug)]
pub struct TransactionTests;

impl Format for TransactionTests {
    type File = BTreeMap<String, TransactionTest>;

    fn run(file: &Self::File, network: &str) -> Vec<(String, Outcome)> {
        let mut results = Vec::new();
        for (name, test) in file {
            if test.result.is_empty() {
                results.push((name.clone(), Err("the test has no result".to_string())));
            }
            results.extend(test.result.iter().map(|(fork, expected)| {
                let outcome = in_directory(fork.name(), network)
                    .and_then(|()| run_fork(test, *fork, expected))
                    .map(|()| Vec::new());
                (format!("{name} ({fork})"), outcome)
            }));
        }
        results
    }
}

/// Runs the transaction as a node of `fork` does and compares the outcome with `expected`.
fn run_fork(test: &TransactionTest, fork: Fork, expected: &Expected) -> Result<(), String> {
    let network = Network::Fork(fork);
    let outcome = exec::decode(network, BLOCK_NUMBER, &test.txbytes)
        .and_then(|transaction| execute(network, transaction));
    match exec::expect(outcome, expected.exception.as_deref()).map_err(|err| err.to_string())? {
        Some(transaction) => check_valid(network, &transaction, expected),
        // A refused transaction has no hash, sender or intrinsic gas.
        None if expected.hash.is_none() &&
            expected.sender.is_none() &&
            expected.intrinsic_gas.is_zero() =>
        {
            Ok(())
        }
        None => Err(format!("the fixture's refused transaction has a result: {expected:?}")),
    }
}

/// Executes the transaction over a state that lets it run: its sender has the nonce it uses and
/// funds for any fee, so what refuses it is the transaction itself.
fn execute(
    network: Network,
    transaction: Recovered<TransactionSigned>,
) -> Result<Recovered<TransactionSigned>, exec::Rejection> {
    let pre = State::from([(
        transaction.signer(),
        Account { balance: U256::MAX, nonce: transaction.nonce(), ..Default::default() },
    )]);
    let env = BlockEnv {
        number: BLOCK_NUMBER,
        coinbase: Address::with_last_byte(0xc0),
        difficulty: U256::from(0x20000),
        gas_limit: u64::MAX,
        timestamp: 1_000,
        base_fee: network.chain_spec().is_wasp_active_at_block(BLOCK_NUMBER).then_some(0),
    };
    exec::execute(network, &env, &pre, transaction).map(|executed| executed.transaction)
}

/// Checks the sender, hash and intrinsic gas of a transaction the node accepts.
fn check_valid(
    network: Network,
    transaction: &Recovered<TransactionSigned>,
    expected: &Expected,
) -> Result<(), String> {
    let mut mismatches = Vec::new();
    if expected.hash != Some(*transaction.tx_hash()) {
        mismatches.push(format!("hash {}, expected {:?}", transaction.tx_hash(), expected.hash));
    }
    if expected.sender != Some(transaction.signer()) {
        mismatches.push(format!("sender {}, expected {:?}", transaction.signer(), expected.sender));
    }
    let intrinsic = intrinsic_gas(network, transaction);
    if expected.intrinsic_gas != U256::from(intrinsic) {
        mismatches.push(format!("intrinsic gas {intrinsic}, expected {}", expected.intrinsic_gas));
    }
    if mismatches.is_empty() {
        Ok(())
    } else {
        Err(mismatches.join("; "))
    }
}

/// The intrinsic gas the EVM of the network charges the transaction.
fn intrinsic_gas(network: Network, transaction: &Recovered<TransactionSigned>) -> u64 {
    let chain_spec = network.chain_spec();
    let version = etc_version_at_block(chain_spec.as_ref(), BLOCK_NUMBER, CHAIN_ID);
    let (accounts, keys) = transaction.access_list().map_or((0, 0), |list| {
        (list.len() as u64, list.iter().map(|item| item.storage_keys.len() as u64).sum())
    });
    let authorizations = match transaction.authorization_list() {
        Some(list) if version.feature(EvmFeatures::EIP7702) => {
            eip7702_authorization_gas(&version, list.len())
        }
        _ => 0,
    };
    intrinsic_and_floor_gas(
        &version,
        transaction.signer(),
        transaction.kind(),
        transaction.input(),
        accounts,
        keys,
        transaction.value(),
    )
    .0 + authorizations
}
