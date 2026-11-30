//! Golden tests against recorded `evm t8n` runs and the public chain.
//!
//! * `testdata/t8n/*.json`: one block around every ETC fork activation, made by `generate.py`
//!   there; state root, account post state and receipts must match.
//! * The first Mordor blocks from the empty genesis state: no transactions, so their state roots
//!   are the ECIP-1017 rewards alone.

use alloy_consensus::Header;
use alloy_genesis::GenesisAccount;
use alloy_primitives::{address, b256, keccak256, Address, Bytes, B256, U256};
use alloy_rlp::Decodable;
use etc_chainspec::{EtcChainSpec, CLASSIC, MORDOR};
use etc_evm::EtcEvmConfig;
use evm2::{
    bytecode::Bytecode,
    evm::{AccountInfo, InMemoryDB},
};
use reth_ethereum_primitives::{Block, BlockBody, Receipt, TransactionSigned};
use reth_evm::{BlockExecutionOutput, ConfigureEvm, Executor};
use reth_primitives_traits::{RecoveredBlock, SignedTransaction};
use reth_trie_common::{
    root::{state_root_unhashed, storage_root_unhashed},
    TrieAccount,
};
use serde::Deserialize;
use std::{collections::BTreeMap, fs, path::Path, sync::Arc};

const FIXTURES: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/testdata/t8n");

#[derive(Deserialize)]
struct Fixture {
    chain: String,
    env: Env,
    pre: BTreeMap<Address, GenesisAccount>,
    body: Bytes,
    post: BTreeMap<Address, GenesisAccount>,
    result: ExecutionResult,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Env {
    current_coinbase: Address,
    current_difficulty: U256,
    current_gas_limit: U256,
    current_number: U256,
    current_timestamp: U256,
    #[serde(default)]
    ommers: Vec<Ommer>,
}

#[derive(Deserialize)]
struct Ommer {
    delta: u64,
    address: Address,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ExecutionResult {
    state_root: B256,
    gas_used: U256,
    receipts: Vec<FixtureReceipt>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FixtureReceipt {
    status: U256,
    cumulative_gas_used: U256,
}

/// A plain account as the state trie sees it; zero storage slots are absent.
#[derive(Debug, Default, PartialEq, Eq)]
struct Account {
    balance: U256,
    nonce: u64,
    code: Bytes,
    storage: BTreeMap<U256, U256>,
}

impl From<&GenesisAccount> for Account {
    fn from(account: &GenesisAccount) -> Self {
        Self {
            balance: account.balance,
            nonce: account.nonce.unwrap_or_default(),
            code: account.code.clone().unwrap_or_default(),
            storage: account
                .storage
                .iter()
                .flatten()
                .filter(|(_, value)| !value.is_zero())
                .map(|(key, value)| (U256::from_be_bytes(key.0), U256::from_be_bytes(value.0)))
                .collect(),
        }
    }
}

type State = BTreeMap<Address, Account>;

fn state(alloc: &BTreeMap<Address, GenesisAccount>) -> State {
    alloc.iter().map(|(address, account)| (*address, Account::from(account))).collect()
}

fn execute(
    chain: &Arc<EtcChainSpec>,
    pre: &State,
    block: &RecoveredBlock<Block>,
) -> BlockExecutionOutput<Receipt> {
    let mut db = InMemoryDB::default();
    for (address, account) in pre {
        let mut info =
            AccountInfo::default().with_balance(account.balance).with_nonce(account.nonce);
        if !account.code.is_empty() {
            info = info.with_code(Bytecode::new_raw(account.code.clone()));
        }
        db.insert_account_info(address, info);
        for (key, value) in &account.storage {
            db.insert_account_storage(address, key, value);
        }
    }
    EtcEvmConfig::new(chain.clone()).batch_executor(db).execute(block).unwrap()
}

/// Applies the executed bundle to `pre`.
fn post_state(pre: &State, output: &BlockExecutionOutput<Receipt>) -> State {
    let mut state: State = pre
        .iter()
        .map(|(address, account)| {
            (
                *address,
                Account {
                    balance: account.balance,
                    nonce: account.nonce,
                    code: account.code.clone(),
                    storage: account.storage.clone(),
                },
            )
        })
        .collect();
    for (address, bundle) in &output.state.state {
        let Some(info) = &bundle.info else {
            state.remove(address);
            continue;
        };
        let account = state.entry(*address).or_default();
        if bundle.status.was_destroyed() {
            account.storage.clear();
        }
        account.balance = info.balance;
        account.nonce = info.nonce;
        if info.is_empty_code_hash() {
            account.code = Bytes::new();
        } else if let Some(code) =
            info.code.as_ref().or_else(|| output.state.contracts.get(&info.code_hash))
        {
            account.code = code.original_bytes();
        }
        for (key, slot) in &bundle.storage {
            if slot.present_value.is_zero() {
                account.storage.remove(key);
            } else {
                account.storage.insert(*key, slot.present_value);
            }
        }
    }
    state
}

fn state_root(state: &State) -> B256 {
    state_root_unhashed(state.iter().map(|(address, account)| {
        (
            *address,
            TrieAccount {
                nonce: account.nonce,
                balance: account.balance,
                storage_root: storage_root_unhashed(
                    account.storage.iter().map(|(key, value)| (B256::from(*key), *value)),
                ),
                code_hash: keccak256(&account.code),
            },
        )
    }))
}

fn chain(name: &str) -> &'static Arc<EtcChainSpec> {
    match name {
        "classic" => &CLASSIC,
        "mordor" => &MORDOR,
        other => panic!("unknown chain {other}"),
    }
}

fn run_fixture(path: &Path) {
    let name = path.file_stem().unwrap().to_string_lossy();
    let fixture: Fixture = serde_json::from_slice(&fs::read(path).unwrap()).unwrap();
    let number = fixture.env.current_number.to::<u64>();
    let transactions = Vec::<TransactionSigned>::decode(&mut fixture.body.as_ref()).unwrap();
    let senders = transactions.iter().map(|tx| tx.try_recover().unwrap()).collect();
    let block = RecoveredBlock::new_unhashed(
        Block {
            header: Header {
                number,
                beneficiary: fixture.env.current_coinbase,
                difficulty: fixture.env.current_difficulty,
                gas_limit: fixture.env.current_gas_limit.to(),
                timestamp: fixture.env.current_timestamp.to(),
                ..Default::default()
            },
            body: BlockBody {
                transactions,
                ommers: fixture
                    .env
                    .ommers
                    .iter()
                    .map(|ommer| Header {
                        number: number - ommer.delta,
                        beneficiary: ommer.address,
                        ..Default::default()
                    })
                    .collect(),
                withdrawals: None,
            },
        },
        senders,
    );

    let pre = state(&fixture.pre);
    let output = execute(chain(&fixture.chain), &pre, &block);
    let post = post_state(&pre, &output);

    assert_eq!(post, state(&fixture.post), "{name}: post state");
    assert_eq!(state_root(&post), fixture.result.state_root, "{name}: state root");
    assert_eq!(output.result.gas_used, fixture.result.gas_used.to::<u64>(), "{name}: gas used");
    assert_eq!(output.result.receipts.len(), fixture.result.receipts.len(), "{name}: receipts");
    for (index, (receipt, expected)) in
        output.result.receipts.iter().zip(&fixture.result.receipts).enumerate()
    {
        assert_eq!(receipt.success, expected.status == U256::from(1), "{name}: receipt {index}");
        assert_eq!(
            receipt.cumulative_gas_used,
            expected.cumulative_gas_used.to::<u64>(),
            "{name}: receipt {index} gas"
        );
    }
}

#[test]
fn t8n_fixtures_match_the_reference_outputs() {
    let mut fixtures: Vec<_> = fs::read_dir(FIXTURES)
        .unwrap()
        .map(|entry| entry.unwrap().path())
        .filter(|path| path.extension().is_some_and(|ext| ext == "json"))
        .collect();
    fixtures.sort();
    assert_eq!(fixtures.len(), 18, "fixtures in {FIXTURES}");
    for path in &fixtures {
        run_fixture(path);
    }
}

#[test]
fn first_mordor_blocks_match_the_chain() {
    // Mordor blocks 1 to 3 as `eth_getBlockByNumber` serves them: empty blocks without uncles
    // from one miner, so block `n` leaves that account with `n * 5 ETC`.
    const MINER: Address = address!("0x893defcfe8dc3b7fe2b95c2ddd6415ac2f1eb582");
    let blocks = [
        (
            1,
            0x2ffbd2,
            0x5d96_7731,
            0x20000,
            b256!("0x6508975dbc41c3661589ed28adbede0071f60f91726793a5850041def44f9e14"),
        ),
        (
            2,
            0x3007cf,
            0x5d96_7737,
            0x20040,
            b256!("0x70ad79c4adea0fbdd8131371b62ab30ccc461bf21805c9b818bd2ef00c6bc423"),
        ),
        (
            3,
            0x3013cf,
            0x5d96_773b,
            0x20080,
            b256!("0x6b9c65487ee6abb31db6cdd3878eadc9ab8a439b9515c67c85e07eaf70d9a4ad"),
        ),
    ];
    let mut state = State::new();
    for (number, gas_limit, timestamp, difficulty, expected_root) in blocks {
        let block = RecoveredBlock::new_unhashed(
            Block {
                header: Header {
                    number,
                    beneficiary: MINER,
                    gas_limit,
                    timestamp,
                    difficulty: U256::from(difficulty),
                    ..Default::default()
                },
                body: BlockBody::default(),
            },
            vec![],
        );
        let output = execute(&MORDOR, &state, &block);
        state = post_state(&state, &output);
        assert_eq!(state_root(&state), expected_root, "Mordor block {number}");
        assert_eq!(
            state[&MINER].balance,
            U256::from(5_000_000_000_000_000_000u128) * U256::from(number)
        );
    }
}
