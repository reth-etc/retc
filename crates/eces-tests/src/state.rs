//! The `state_test` fixtures: one transaction over a pre state, and for each fork the state root,
//! logs and receipt it leaves, or the exception that refuses it. Run through [`crate::exec`], with
//! no miner reward: a state test has the fees of the transaction alone.

use crate::{
    exec::{self, BlockEnv, Failure, FixtureReceipt, StateRootMismatch},
    in_directory,
    known::{self, KnownFailure},
    network::CHAIN_ID,
    panic_message, Fork, Format, Network, Outcome,
};
use alloy_consensus::Transaction as _;
use alloy_eips::{eip2930::AccessList, eip7702::SignedAuthorization};
use alloy_primitives::{Address, Bytes, B256, U256};
use ef_tests::models::State as FixtureState;
use etc_chainspec::EtcHardforks as _;
use reth_chainspec::EthereumHardforks;
use reth_ethereum_primitives::TransactionSigned;
use reth_primitives_traits::Recovered;
use serde::{de::IgnoredAny, Deserialize, Deserializer};
use std::{
    collections::BTreeMap,
    panic::{catch_unwind, AssertUnwindSafe},
};

/// The block of the test.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Env {
    /// The miner.
    pub current_coinbase: Address,
    /// Block gas limit.
    pub current_gas_limit: U256,
    /// Block number.
    pub current_number: U256,
    /// Block timestamp.
    pub current_timestamp: U256,
    /// Block difficulty.
    pub current_difficulty: U256,
    /// Block base fee, from Wasp.
    pub current_base_fee: Option<U256>,
}

/// The fields of the transaction that the indexes of a post entry choose among. The signed
/// transaction itself is the `txbytes` of the entry; these are what it is checked against.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Template {
    /// Nonce.
    pub nonce: U256,
    /// Gas price of a legacy or access list transaction.
    pub gas_price: Option<U256>,
    /// Fee cap of a dynamic fee transaction.
    pub max_fee_per_gas: Option<U256>,
    /// Priority fee cap of a dynamic fee transaction.
    pub max_priority_fee_per_gas: Option<U256>,
    /// The gas limits by index.
    pub gas_limit: Vec<U256>,
    /// The recipient; empty for a creation.
    #[serde(deserialize_with = "optional_address")]
    pub to: Option<Address>,
    /// The values by index.
    pub value: Vec<U256>,
    /// The data by index.
    pub data: Vec<Bytes>,
    /// The access lists by data index, of a typed transaction.
    pub access_lists: Option<Vec<Option<AccessList>>>,
    /// The chain id, of a replay protected transaction.
    pub chain_id: Option<U256>,
    /// The sender.
    pub sender: Address,
    /// The sender's key; the recovered sender is checked instead.
    pub secret_key: Option<IgnoredAny>,
    /// The authorizations of a set code transaction.
    pub authorization_list: Option<Vec<Authorization>>,
    /// Blob fields of a blob transaction, which every fork of Ethereum Classic refuses.
    pub max_fee_per_blob_gas: Option<IgnoredAny>,
    /// See `max_fee_per_blob_gas`.
    pub blob_versioned_hashes: Option<IgnoredAny>,
}

/// An authorization of a set code transaction.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Authorization {
    /// Chain id.
    pub chain_id: U256,
    /// The delegate.
    pub address: Address,
    /// The authority's nonce.
    pub nonce: U256,
    /// Signature parity, again as `v`.
    pub y_parity: U256,
    /// See `y_parity`.
    pub v: U256,
    /// Signature `r`.
    pub r: U256,
    /// Signature `s`.
    pub s: U256,
    /// The authority, which the authorization's signature recovers.
    pub signer: Option<Address>,
}

impl Authorization {
    /// Whether `signed` is this authorization.
    fn is(&self, signed: &SignedAuthorization) -> bool {
        self.chain_id == signed.chain_id &&
            self.address == signed.address &&
            self.nonce == U256::from(signed.nonce) &&
            self.y_parity == U256::from(signed.y_parity()) &&
            self.v == self.y_parity &&
            self.r == signed.r() &&
            self.s == signed.s()
    }
}

fn optional_address<'de, D: Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<Address>, D::Error> {
    let text = String::deserialize(deserializer)?;
    if text.is_empty() {
        return Ok(None);
    }
    text.parse().map(Some).map_err(serde::de::Error::custom)
}

/// The data, gas and value indexes of a post entry.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Indexes {
    /// Index into `data`.
    pub data: usize,
    /// Index into `gasLimit`.
    pub gas: usize,
    /// Index into `value`.
    pub value: usize,
}

/// What a fork makes of the transaction: the state it leaves, or the exception that refuses it.
#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Post {
    /// The state root after the transaction.
    pub hash: B256,
    /// The hash of the RLP list of the logs.
    pub logs: B256,
    /// The signed transaction.
    pub txbytes: Bytes,
    /// Which data, gas limit and value of the template it is.
    pub indexes: Indexes,
    /// The state after the transaction.
    pub state: FixtureState,
    /// The receipt, of a transaction that ran.
    pub receipt: Option<FixtureReceipt>,
    /// The exception that refuses the transaction, several joined by `|` when clients report it
    /// differently.
    pub expect_exception: Option<String>,
}

/// One state test.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StateTest {
    /// The block.
    pub env: Env,
    /// The state before the transaction.
    pub pre: FixtureState,
    /// The fields of the transaction.
    pub transaction: Template,
    /// The outcome by fork. An unknown fork fails to load.
    pub post: BTreeMap<Fork, Vec<Post>>,
    /// The chain configuration of the filler.
    pub config: Config,
    /// Where the fixture comes from.
    #[serde(rename = "_info")]
    pub info: IgnoredAny,
}

/// The chain configuration of a state test.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    /// The chain id, which is the one of every network of the fixtures.
    pub chainid: U256,
}

/// The `state_test` format.
#[derive(Debug)]
pub struct StateTests;

impl Format for StateTests {
    type File = BTreeMap<String, StateTest>;

    fn run(file: &Self::File, network: &str) -> Vec<(String, Outcome)> {
        let mut results = Vec::new();
        for (name, test) in file {
            if test.post.values().all(Vec::is_empty) {
                results.push((name.clone(), Err("the test has no post entry".to_string())));
            }
            for (fork, posts) in &test.post {
                let name = format!("{name} ({fork})");
                match directory_network(test, *fork, network) {
                    Ok(network) => results.extend(
                        posts.iter().map(|post| (name.clone(), run_entry(test, network, post))),
                    ),
                    Err(err) => results.push((name.clone(), Err(err))),
                }
            }
        }
        results
    }
}

/// The network of the directory `for_<directory>`, whose fork at the test's block must be `fork`:
/// a transition directory holds the tests of either fork it has.
fn directory_network(test: &StateTest, fork: Fork, directory: &str) -> Result<Network, String> {
    in_directory(fork.name(), directory).or_else(|err| {
        let network = Network::from_directory(directory).ok_or(err)?;
        let number = block_env(&test.env)?.number;
        let active = network.fork_at(number);
        if active == fork {
            Ok(())
        } else {
            Err(format!(
                "block {number} of the directory for_{directory} is in {active}, not {fork}"
            ))
        }
    })?;
    Ok(Network::from_directory(directory).unwrap_or(Network::Fork(fork)))
}

/// Runs an entry and holds the outcome to the fixture, or to its known failure.
fn run_entry(test: &StateTest, network: Network, post: &Post) -> Outcome {
    let template = &test.transaction;
    let known = if !known::dropped_storage(&test.pre, &post.state).is_empty() {
        Some(KnownFailure::StorageDroppedOnCreation)
    } else if !known::names_price_overflow(post.expect_exception.as_deref()) &&
        known::above_u128([
            template.gas_price,
            template.max_fee_per_gas,
            template.max_priority_fee_per_gas,
        ])
    {
        Some(KnownFailure::GasPriceAboveU128)
    } else if known::empty_authorizations_on_another_chain(
        template.authorization_list.as_ref().map(Vec::len),
        template.chain_id,
        CHAIN_ID,
        post.expect_exception.as_deref(),
    ) {
        Some(KnownFailure::EmptyAuthorizationListBeforeChainId)
    } else {
        None
    };
    let outcome = catch_unwind(AssertUnwindSafe(|| check_entry(test, network, post)))
        .unwrap_or_else(|panic| {
            Err(Failure::Differs(format!("panicked: {}", panic_message(&*panic))))
        });
    Ok(match KnownFailure::check(known, outcome)? {
        Some(()) => Vec::new(),
        None => known.into_iter().collect(),
    })
}

/// Runs the entry as a node of `network` does and compares the outcome with the fixture.
fn check_entry(test: &StateTest, network: Network, post: &Post) -> Result<(), Failure> {
    let differs = |message: String| Failure::Differs(message);
    if test.config.chainid != U256::from(CHAIN_ID) {
        return Err(differs(format!("the chain id is {}, not {CHAIN_ID}", test.config.chainid)));
    }
    let root = exec::state_root(&exec::state(&post.state).map_err(differs)?);
    if root != post.hash {
        return Err(differs(format!(
            "the fixture's state has root {root}, its hash is {}",
            post.hash
        )));
    }
    let env = block_env(&test.env).map_err(differs)?;
    let base_fee = network.chain_spec().is_wasp_active_at_block(env.number).then_some(0);
    if env.base_fee != base_fee {
        return Err(differs(format!("the base fee is {:?}, not {base_fee:?}", env.base_fee)));
    }
    let pre = exec::state(&test.pre).map_err(differs)?;
    if post.expect_exception.is_some() {
        // A refused transaction leaves the state as it was, and no logs or receipt.
        let pre_root = exec::state_root(&pre);
        if pre_root != post.hash || post.logs != exec::logs_hash(&[]) || post.receipt.is_some() {
            return Err(differs("the fixture's refused transaction changes the state".to_string()));
        }
    }

    let decoded = exec::decode(network, env.number, &post.txbytes);
    if let Ok(transaction) = &decoded {
        check_template(test, post, transaction).map_err(differs)?;
    }
    let outcome = decoded.and_then(|transaction| exec::execute(network, &env, &pre, transaction));
    let Some(executed) = exec::expect(outcome, post.expect_exception.as_deref())? else {
        return Ok(());
    };

    let logs = exec::logs_hash(&executed.receipt.logs);
    if logs != post.logs {
        return Err(differs(format!("logs hash {logs}, the fixture's is {}", post.logs)));
    }
    // Before the state root, which a known failure may break.
    let receipt =
        post.receipt.as_ref().ok_or_else(|| differs("the fixture has no receipt".to_string()))?;
    if receipt.post_state.is_some_and(|root| root != post.hash) {
        return Err(differs("the state root of the receipt is not the entry's".to_string()));
    }
    let hash = *executed.transaction.tx_hash();
    let eip658 = network.chain_spec().is_byzantium_active_at_block(env.number);
    exec::check_receipts(
        std::slice::from_ref(receipt),
        std::slice::from_ref(&executed.receipt),
        &[hash],
        eip658,
    )
    .map_err(differs)?;
    let computed = exec::state_root(&executed.state(&[]));
    if computed != post.hash {
        let wiped = known::dropped_storage(&test.pre, &post.state);
        let if_wiped = (!wiped.is_empty()).then(|| exec::state_root(&executed.state(&wiped)));
        return Err(Failure::StateRoot(StateRootMismatch {
            computed,
            expected: post.hash,
            if_wiped,
        }));
    }
    Ok(())
}

/// Checks that the transaction of `txbytes` is the template's at the entry's indexes.
fn check_template(
    test: &StateTest,
    post: &Post,
    tx: &Recovered<TransactionSigned>,
) -> Result<(), String> {
    let template = &test.transaction;
    let indexes = &post.indexes;
    let at = |what: &str, len: usize, index: usize| {
        if index < len {
            Ok(index)
        } else {
            Err(format!("the template has no {what} at index {index}"))
        }
    };
    let gas_limit = template.gas_limit[at("gas limit", template.gas_limit.len(), indexes.gas)?];
    let value = template.value[at("value", template.value.len(), indexes.value)?];
    let data = &template.data[at("data", template.data.len(), indexes.data)?];
    let access_list = match &template.access_lists {
        Some(lists) => lists[at("access list", lists.len(), indexes.data)?].clone(),
        None => None,
    };
    let u256 = |value: u128| U256::from(value);
    // A dynamic fee transaction has the two caps and no gas price, any other the gas price alone.
    let caps = tx.is_dynamic_fee().then(|| u256(tx.max_fee_per_gas()));
    let fields = [
        ("sender", tx.signer() == template.sender),
        ("nonce", U256::from(tx.nonce()) == template.nonce),
        ("gas limit", U256::from(tx.gas_limit()) == gas_limit),
        ("value", tx.value() == value),
        ("data", tx.input() == data),
        ("recipient", tx.to() == template.to),
        ("chain id", tx.chain_id().map(U256::from) == template.chain_id),
        ("access list", tx.access_list() == access_list.as_ref()),
        (
            "authorization list",
            match (tx.authorization_list(), &template.authorization_list) {
                (Some(signed), Some(list)) => {
                    signed.len() == list.len() &&
                        signed.iter().zip(list).all(|(signed, entry)| entry.is(signed))
                }
                (signed, list) => signed.is_none() && list.is_none(),
            },
        ),
        ("gas price", tx.gas_price().map(u256) == template.gas_price),
        ("fee cap", caps == template.max_fee_per_gas),
        (
            "priority fee cap",
            tx.max_priority_fee_per_gas().map(u256) == template.max_priority_fee_per_gas,
        ),
    ];
    let mismatches: Vec<_> =
        fields.iter().filter(|(_, same)| !same).map(|(name, _)| *name).collect();
    if mismatches.is_empty() {
        Ok(())
    } else {
        Err(format!("the transaction is not the template's: {}", mismatches.join(", ")))
    }
}

fn block_env(env: &Env) -> Result<BlockEnv, String> {
    let small = |what: &str, value: U256| {
        u64::try_from(value).map_err(|_| format!("{what} {value} does not fit in 64 bits"))
    };
    Ok(BlockEnv {
        number: small("block number", env.current_number)?,
        coinbase: env.current_coinbase,
        difficulty: env.current_difficulty,
        gas_limit: small("gas limit", env.current_gas_limit)?,
        timestamp: small("timestamp", env.current_timestamp)?,
        base_fee: env.current_base_fee.map(|fee| small("base fee", fee)).transpose()?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn an_unknown_fork_fails_to_load() {
        let post = r#"{"Constantinople": []}"#;
        let err = serde_json::from_str::<BTreeMap<Fork, Vec<Post>>>(post).unwrap_err();
        assert!(err.to_string().contains("unknown fork Constantinople"), "{err}");
    }

    #[test]
    fn a_creation_has_no_recipient() {
        let template = |to: &str| {
            serde_json::from_value::<Template>(json!({
                "nonce": "0x00", "gasLimit": ["0x5208"], "to": to, "value": ["0x00"],
                "data": ["0x"], "sender": "0x0000000000000000000000000000000000000001",
            }))
            .unwrap()
        };
        assert_eq!(template("").to, None);
        let to = "0x0000000000000000000000000000000000000002";
        assert_eq!(template(to).to, Some(to.parse().unwrap()));
    }
}
