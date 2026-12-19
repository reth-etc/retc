//! UPSTREAM SHIM (`docs/UPSTREAM_SHIMS.md`, "Shims with no item above"): `run_case` of Reth's
//! `ef-tests` (`testing/ef-tests/src/cases/blockchain_test.rs`) builds its chain spec from an
//! Ethereum-only `ForkSpec` and hardwires `EthEvmConfig` and `EthBeaconConsensus`, so this is a
//! copy of it over Retc's chain spec, `EtcEvmConfig` and `EtcConsensus`. Like Reth's, it writes a
//! block only once it is valid and runs the blocks after an invalid one; unlike Reth's, it checks
//! the genesis block, holds each refusal to the fixture's exception, and each block to its known
//! failure (`crate::known`).
//!
//! Remove when: `ef-tests` takes the chain spec, the EVM config and the consensus as parameters
//! of a generic `run_case`, and the network as an open type. Then delete this module and call
//! that function from [`crate::blockchain`].

use crate::{
    blockchain::BlockchainTest,
    exec::{self, Rejection, StateRootMismatch},
    known::{self, KnownFailure},
};
use alloy_consensus::Header;
use alloy_eips::eip2718::Eip2718Error;
use alloy_primitives::{Address, B256, U256};
use alloy_rlp::Decodable;
use etc_chainspec::EtcChainSpec;
use etc_consensus::{
    shim::ancestors::AncestorLookup, EtcConsensus, RequiredBlocks, SealCheckPolicy,
};
use etc_evm::EtcEvmConfig;
use evm2::block::bundle_state::StorageSlot;
use reth_chainspec::{ChainSpec, EthereumHardforks};
use reth_consensus::{Consensus, ConsensusError, FullConsensus, HeaderValidator};
use reth_db_common::init::{insert_genesis_hashes, insert_genesis_history, insert_genesis_state};
use reth_ethereum_primitives::{Block, Receipt};
use reth_evm::{
    database::StateProviderDatabase,
    execute::{BlockExecutionOutput, Executor},
    ConfigureEvm,
};
use reth_primitives_traits::{RecoveredBlock, SealedBlock, SealedHeader};
use reth_provider::{
    providers::{RocksDBBuilder, RocksDBProvider, StaticFileProviderBuilder},
    test_utils::MockNodeTypesWithDB,
    BlockWriter, DatabaseProviderFactory, ExecutionOutcome, HashedPostStateProvider, HistoryWriter,
    OriginalValuesKnown, ProviderFactory, ProviderResult, StateProvider, StateWriteConfig,
    StateWriter, StaticFileProviderFactory, StaticFileSegment, StaticFileWriter,
    StorageSettingsCache, TrieWriter,
};
use reth_tasks::Runtime;
use reth_trie::{updates::TrieUpdates, HashedPostState, StateRoot};
use reth_trie_db::DatabaseStateRoot;
use std::{
    collections::HashMap,
    fmt::Display,
    fs,
    sync::{Arc, LazyLock},
};

type Provider = <ProviderFactory<MockNodeTypesWithDB> as DatabaseProviderFactory>::ProviderRW;

/// An error about the block at `position` (0 for the genesis block).
fn at(position: usize, err: impl Display) -> String {
    format!("block {position}: {err}")
}

/// Runs a case: a fresh chain at its genesis state, then each block decoded, validated, executed
/// and, if valid, written, and the last block and final state compared with the fixture's. Holds
/// each block to its known failure, if any, and returns those it confirmed.
pub fn run_case(case: &BlockchainTest) -> Result<Vec<KnownFailure>, String> {
    let chain_spec = case.network.chain_spec();
    let factory = create_test_provider_factory(Arc::new(chain_spec.inner.clone()));
    let provider = factory.database_provider_rw().map_err(|err| at(0, err))?;

    let genesis = genesis_block(case).map_err(|err| at(0, err))?;
    let (root, trie_updates) =
        write_genesis(&provider, &genesis, case).map_err(|err| at(0, err))?;
    if root != genesis.state_root {
        let mismatch =
            StateRootMismatch { computed: root, expected: genesis.state_root, if_wiped: None };
        return Err(at(0, mismatch));
    }
    provider.write_trie_updates(trie_updates).map_err(|err| at(0, err))?;

    let consensus = no_proof_consensus(chain_spec.clone(), &genesis);
    let evm = EtcEvmConfig::new(chain_spec.clone());
    // The accounts whose storage evm2 fails to drop, until a block confirms it.
    let mut wiped = known::dropped_storage(&case.pre, &case.post_state);
    let mut confirmed = Vec::new();
    let mut parent = genesis;
    for (index, fixture) in case.blocks.iter().enumerate() {
        let at = |err: &dyn Display| at(index + 1, err);
        // The number of a valid block here; an invalid one may claim another.
        let number = parent.number + 1;
        let valid = fixture.expect_exception.is_none();
        let outcome = decode_block(&fixture.rlp, &chain_spec, number).and_then(|block| {
            let executed = execute(&provider, &consensus, &evm, &parent, &block)?;
            Ok((block, executed))
        });
        // Before the state root, which a known failure may break.
        if let (true, Ok((block, executed))) = (valid, &outcome) {
            let hashes: Vec<B256> =
                block.body().transactions.iter().map(|tx| *tx.tx_hash()).collect();
            let eip658 = chain_spec.is_byzantium_active_at_block(number);
            exec::check_receipts(
                &fixture.receipts,
                &executed.output.result.receipts,
                &hashes,
                eip658,
            )
            .map_err(|err| at(&err))?;
        }
        let dropping = if valid { wiped.as_slice() } else { &[] };
        let outcome = outcome.and_then(|(block, executed)| {
            let (executed, dropped) =
                check_state_root(&provider, &block, executed, case, dropping)?;
            Ok((block, executed, dropped))
        });
        let known = fixture.known_failure(case.network, number);
        let outcome = exec::expect(outcome, fixture.expect_exception.as_deref());
        // A block that confirms its known failure is one the fixture refuses: it is not written.
        let Some(outcome) = KnownFailure::check(known, outcome).map_err(|err| at(&err))? else {
            confirmed.extend(known);
            continue;
        };
        let Some((block, executed, dropped)) = outcome else { continue };
        if dropped {
            confirmed.push(KnownFailure::StorageDroppedOnCreation);
            wiped.clear();
        }
        // An account the block deletes (EIP-161, a self-destruct) loses its storage as it should.
        wiped.retain(|address| {
            executed.output.state.state.get(address).is_none_or(|account| !account.was_destroyed())
        });
        commit(&provider, &block, executed).map_err(|err| at(&err))?;
        parent = block;
    }

    let last = case.blocks.len();
    if let Some(&address) = wiped.first() {
        let outcome = format!("no block dropped the storage of {address}");
        return Err(at(last, KnownFailure::StorageDroppedOnCreation.unconfirmed(outcome)));
    }
    if parent.hash() != case.lastblockhash {
        let message = format!(
            "the last valid block is {}, the fixture's {}",
            parent.hash(),
            case.lastblockhash
        );
        return Err(at(last, message));
    }
    let post = exec::state(&case.post_state).map_err(|err| at(last, err))?;
    let root = exec::state_root(&post);
    if root != parent.state_root {
        let message = format!(
            "the fixture's final state has root {root}, the last block {}",
            parent.state_root
        );
        return Err(at(last, message));
    }
    for (address, account) in &case.post_state {
        account.assert_db(*address, provider.tx_ref()).map_err(|err| at(last, err))?;
    }
    Ok(confirmed)
}

/// The genesis block of the fixture, whose hash and encoding must be the fixture's.
fn genesis_block(case: &BlockchainTest) -> Result<RecoveredBlock<Block>, String> {
    let fixture =
        SealedHeader::try_from(case.genesis_block_header.clone()).map_err(|err| err.to_string())?;
    let header = SealedHeader::seal_slow(fixture.header().clone());
    if header.hash() != fixture.hash() {
        return Err(format!(
            "the genesis hash is {}, the fixture's {}",
            header.hash(),
            fixture.hash()
        ));
    }
    let block = Block { header: header.header().clone(), body: Default::default() };
    if alloy_rlp::encode(&block) != case.genesis_rlp.as_ref() {
        return Err("the genesis block does not encode to the fixture's genesisRLP".to_string());
    }
    Ok(SealedBlock::<Block>::from_sealed_parts(header, Default::default())
        .try_recover_unchecked()
        .expect("no transactions"))
}

/// Writes the genesis block and state, and returns the state root and the trie that build it,
/// as `init_genesis` does.
fn write_genesis(
    provider: &Provider,
    genesis: &RecoveredBlock<Block>,
    case: &BlockchainTest,
) -> ProviderResult<(B256, TrieUpdates)> {
    provider.insert_block(genesis)?;
    // Committed now: block 1 reads the genesis hash from the static files when it executes.
    provider.static_file_provider().commit()?;
    // Increment block number for receipts static file.
    provider
        .static_file_provider()
        .latest_writer(StaticFileSegment::Receipts)
        .and_then(|mut writer| writer.increment_block(0))?;
    let state = case.pre.clone().into_genesis_state();
    insert_genesis_state(provider, state.iter())?;
    insert_genesis_hashes(provider, state.iter())?;
    insert_genesis_history(provider, state.iter())?;
    Ok(reth_trie_db::with_adapter!(provider, |A| {
        StateRoot::<reth_trie_db::DatabaseTrieCursorFactory<_, A>, _>::from_tx(provider.tx_ref())
            .root_with_updates()
    })?)
}

/// An executed block, with what writing it takes.
struct Executed {
    output: BlockExecutionOutput<Receipt>,
    hashed_state: HashedPostState,
    trie_updates: TrieUpdates,
    root: B256,
}

/// Validates and executes `block` on `parent`, writing nothing; the state root is not checked.
fn execute(
    provider: &Provider,
    consensus: &EtcConsensus<EtcChainSpec>,
    evm: &EtcEvmConfig,
    parent: &RecoveredBlock<Block>,
    block: &RecoveredBlock<Block>,
) -> Result<Executed, Rejection> {
    pre_execution_checks(consensus, parent, block).map_err(Rejection::Consensus)?;

    let state_provider = provider.latest();
    let state_db = StateProviderDatabase((&state_provider).into_evm_state_provider());
    let mut executor = evm.batch_executor(state_db);
    let result = executor.execute_one(block).map_err(Rejection::Execution)?;
    // The block's own content, its uncles, the gas used, the receipts and the logs bloom.
    consensus
        .validate_block_post_execution(block, &result, None, None)
        .map_err(Rejection::Consensus)?;
    with_root(provider, BlockExecutionOutput { state: executor.into_state(), result })
}

/// `output` with its hashed state and the state root it gives.
fn with_root(
    provider: &Provider,
    output: BlockExecutionOutput<Receipt>,
) -> Result<Executed, Rejection> {
    let other = |err: &dyn Display| Rejection::Other(err.to_string());
    let hashed_state = provider.latest().hashed_post_state(&output.state).map_err(|e| other(&e))?;
    let (root, trie_updates) = reth_trie_db::with_adapter!(provider, |A| {
        StateRoot::<reth_trie_db::DatabaseTrieCursorFactory<_, A>, _>::overlay_root_with_updates(
            provider.tx_ref(),
            &hashed_state.clone_into_sorted(),
        )
    })
    .map_err(|err| other(&err))?;
    Ok(Executed { output, hashed_state, trie_updates, root })
}

/// Holds the state root of `executed` to the block's. A mismatch that dropping the pre-state
/// storage of the `wiped` accounts fixes is `KnownFailure::StorageDroppedOnCreation` (`true`):
/// that state is the one returned, so the later blocks and the final state are still checked.
fn check_state_root(
    provider: &Provider,
    block: &RecoveredBlock<Block>,
    mut executed: Executed,
    case: &BlockchainTest,
    wiped: &[Address],
) -> Result<(Executed, bool), Rejection> {
    if executed.root == block.state_root {
        return Ok((executed, false));
    }
    let computed = executed.root;
    if wiped.is_empty() {
        let mismatch = StateRootMismatch { computed, expected: block.state_root, if_wiped: None };
        return Err(Rejection::StateRoot(mismatch));
    }
    let state = provider.latest();
    for address in wiped {
        let Some(account) = executed.output.state.state.get_mut(address) else { continue };
        for slot in case.pre[address].storage.keys() {
            let value = state
                .storage(*address, B256::from(*slot))
                .map_err(|err| Rejection::Other(err.to_string()))?
                .unwrap_or_default();
            if !value.is_zero() {
                let wipe = StorageSlot::new_changed(value, U256::ZERO);
                account.storage.entry(*slot).or_insert(wipe);
            }
        }
    }
    let rerun = with_root(provider, executed.output)?;
    if rerun.root == block.state_root {
        return Ok((rerun, true));
    }
    let if_wiped = Some(rerun.root);
    Err(Rejection::StateRoot(StateRootMismatch { computed, expected: block.state_root, if_wiped }))
}

/// Writes a valid block and its state.
fn commit(
    provider: &Provider,
    block: &RecoveredBlock<Block>,
    executed: Executed,
) -> ProviderResult<()> {
    provider.insert_block(block)?;
    provider.static_file_provider().commit()?;
    provider.write_state(
        &ExecutionOutcome::single(block.number, executed.output),
        OriginalValuesKnown::Yes,
        StateWriteConfig::default(),
    )?;
    provider.write_hashed_state(&executed.hashed_state.into_sorted())?;
    // Persist the trie so later blocks read stored nodes.
    provider.write_trie_updates(executed.trie_updates)?;
    provider.update_history_indices(block.number..=block.number)
}

/// Retc's consensus without the proof of work: the fixtures run with no seal engine, so no seal
/// is checked and no block is required. The ancestors of the uncle rules are the blocks the
/// consensus has validated, and the genesis block.
fn no_proof_consensus(
    chain_spec: Arc<EtcChainSpec>,
    genesis: &RecoveredBlock<Block>,
) -> EtcConsensus<EtcChainSpec> {
    let consensus = EtcConsensus::with_required(chain_spec, RequiredBlocks::none())
        .with_seal_policy(SealCheckPolicy::Off);
    let known: HashMap<B256, (SealedHeader<Header>, Vec<Header>)> =
        HashMap::from([(genesis.hash(), (genesis.clone_sealed_header(), Vec::new()))]);
    consensus.set_ancestor_lookup(AncestorLookup::new(move |hash| known.get(&hash).cloned()));
    consensus
}

/// Decodes a block, which must be all of `rlp`, and recovers its senders as block `number`
/// (`parent + 1`, not the header's claim): any `s` before Homestead, a low one from then on.
/// Recovered unchecked, as the pipeline does, a high-`s` sender fails in the EVM before
/// `EtcConsensus` sees it, so the fixtures cannot reach that rule; its unit tests cover it.
fn decode_block(
    rlp: &[u8],
    chain_spec: &EtcChainSpec,
    number: u64,
) -> Result<RecoveredBlock<Block>, Rejection> {
    let mut buf = rlp;
    let decoded =
        SealedBlock::<Block>::decode(&mut buf)
            .and_then(|block| {
                if buf.is_empty() {
                    Ok(block)
                } else {
                    Err(alloy_rlp::Error::UnexpectedLength)
                }
            })
            .map_err(|err| match exec::header_error(rlp) {
                Some(err) => Rejection::HeaderDecode(err),
                None => {
                    transaction_error(rlp).unwrap_or(Rejection::Decode(Eip2718Error::RlpError(err)))
                }
            })?;
    let homestead = chain_spec.is_homestead_active_at_block(number);
    if homestead { decoded.try_recover() } else { decoded.try_recover_unchecked() }
        .map_err(|_| Rejection::Recovery(alloy_consensus::crypto::RecoveryError::new()))
}

/// The decoding refusal of the first transaction of the block `rlp` that does not decode: the
/// block's own error does not say what is wrong with it.
fn transaction_error(mut rlp: &[u8]) -> Option<Rejection> {
    use alloy_rlp::Header as Item;
    // The block, its header and its transactions are lists.
    let list = |rlp: &mut &[u8]| Item::decode(rlp).ok().filter(|item| item.list);
    list(&mut rlp)?;
    let header = list(&mut rlp)?;
    rlp = rlp.get(header.payload_length..)?;
    let list = list(&mut rlp)?;
    let mut transactions = rlp.get(..list.payload_length)?;
    while !transactions.is_empty() {
        let start = transactions;
        let item = Item::decode(&mut transactions).ok()?;
        // A legacy transaction is a list, a typed one a string that holds it.
        let bytes = if item.list {
            start.get(..start.len() - transactions.len() + item.payload_length)?
        } else {
            transactions.get(..item.payload_length)?
        };
        transactions = transactions.get(item.payload_length..)?;
        if let Err(rejection @ (Rejection::Decode(_) | Rejection::SetCode { .. })) =
            exec::decode_transaction(bytes)
        {
            return Some(rejection);
        }
    }
    None
}

fn pre_execution_checks(
    consensus: &EtcConsensus<EtcChainSpec>,
    parent: &RecoveredBlock<Block>,
    block: &RecoveredBlock<Block>,
) -> Result<(), ConsensusError> {
    let sealed_header = block.sealed_header();

    <EtcConsensus<EtcChainSpec> as Consensus<Block>>::validate_body_against_header(
        consensus,
        block.body(),
        sealed_header,
    )?;
    consensus.validate_header_against_parent(sealed_header, parent.sealed_header())?;
    consensus.validate_header_ignoring_clock(sealed_header)?;
    consensus.validate_block_pre_execution(block)
}

/// `RocksDB` instance shared by all cases of the process.
///
/// Opening `RocksDB` is expensive and the cases never use it: the storage settings stay at v1, so
/// everything is stored in MDBX and static files. Its directory is leaked, as a static is never
/// dropped.
static SHARED_ROCKSDB: LazyLock<RocksDBProvider> = LazyLock::new(|| {
    RocksDBBuilder::new(reth_db::test_utils::tempdir_path().join("rocksdb"))
        .with_default_tables()
        .build()
        .expect("failed to create shared test RocksDB provider")
});

/// The task runtime shared by all cases of the process: one per case leaves threads behind until
/// a macOS process reaches its limit (16,384) and the run stalls.
static SHARED_RUNTIME: LazyLock<Runtime> = LazyLock::new(Runtime::test);

/// Creates a provider factory for a single case, as
/// `reth_provider::test_utils::create_test_provider_factory_with_chain_spec` does, except that it
/// reuses [`SHARED_ROCKSDB`] and [`SHARED_RUNTIME`].
fn create_test_provider_factory(
    chain_spec: Arc<ChainSpec>,
) -> ProviderFactory<MockNodeTypesWithDB> {
    let genesis_block_number = chain_spec.genesis.number.unwrap_or_default();

    // A single temp directory holds the MDBX and static file dirs. `TempDatabase` removes the
    // entire directory on drop.
    let datadir_path = reth_db::test_utils::tempdir_path();
    let static_files_path = datadir_path.join("static_files");
    fs::create_dir_all(&static_files_path).expect("failed to create static_files dir");

    let db = reth_db::test_utils::create_test_rw_db_with_datadir(&datadir_path);

    let factory = ProviderFactory::new(
        db,
        chain_spec,
        StaticFileProviderBuilder::read_write(static_files_path)
            .with_genesis_block_number(genesis_block_number)
            .build()
            .expect("static file provider"),
        SHARED_ROCKSDB.clone(),
        reth_storage_overlay::OverlayManager::default(),
        SHARED_RUNTIME.clone(),
    )
    .expect("failed to create test provider factory");

    assert!(
        !factory.cached_storage_settings().any_in_rocksdb(),
        "the shared RocksDB is only valid while the cases run with v1 storage settings"
    );

    factory
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_transaction_error_is_read_only_from_a_block_of_lists() {
        // A block with an empty header and a legacy transaction whose nonce has a leading zero.
        let block = [0xc6, 0xc0, 0xc4, 0xc3, 0x82, 0x00, 0x01];
        let err = transaction_error(&block);
        assert!(matches!(
            err,
            Some(Rejection::Decode(Eip2718Error::RlpError(alloy_rlp::Error::LeadingZero)))
        ));
        // The same with a string for the block, the header or the transactions.
        for (index, string) in [(0, 0x86), (1, 0x80), (2, 0x84)] {
            let mut bytes = block;
            bytes[index] = string;
            assert!(transaction_error(&bytes).is_none(), "{bytes:x?}");
        }
    }
}
