//! Helpers shared by the unit tests of `etc-engine`, `etc-network`, `etc-sync` and `etc-node`
//! (feature `test-utils`): a test database with the [`EtcTables`] and a store over it, chains of
//! headers and the canonical blocks written to it. Rule-valid chains are in
//! `etc_consensus::test_utils`.

use crate::td::{EtcTables, TdStore};
use alloy_consensus::{Header, EMPTY_OMMER_ROOT_HASH, EMPTY_ROOT_HASH};
use alloy_eips::eip2124::Head;
use alloy_primitives::{B256, U256};
use reth_ethereum_primitives::Block;
use reth_primitives_traits::{RecoveredBlock, SealedHeader};
use reth_provider::{
    test_utils::{create_test_provider_factory, MockNodeTypesWithDB},
    BlockWriter, ProviderFactory,
};

/// The provider factory the tests build stores over.
pub type TestFactory = ProviderFactory<MockNodeTypesWithDB>;

/// A store over a [`TestFactory`].
pub type TestStore = TdStore<TestFactory>;

/// A fresh test database with Reth's tables and the [`EtcTables`].
pub fn test_factory() -> TestFactory {
    with_etc_tables(create_test_provider_factory())
}

/// `factory` with the [`EtcTables`] created.
pub fn with_etc_tables(factory: TestFactory) -> TestFactory {
    // The clone shares the environment and takes the table handles it tracks with it, so the
    // tests open the table by name, the fallback of Reth's `Tx::get_table_dbi`.
    factory.db_ref().db().clone().create_and_track_tables_for::<EtcTables>().unwrap();
    factory
}

/// A [`TestFactory`] and a store over it.
pub fn test_store() -> (TestFactory, TestStore) {
    let factory = test_factory();
    (factory.clone(), TdStore::new(factory))
}

/// A chain of `difficulties.len()` headers above `parent`, numbered from `parent`'s successor
/// (from 0 without a parent). `salt` distinguishes competing chains. The headers are those of
/// empty blocks, so a default body is valid for them.
pub fn chain(parent: Option<&SealedHeader>, difficulties: &[u64], salt: u64) -> Vec<SealedHeader> {
    let mut headers = Vec::with_capacity(difficulties.len());
    for &difficulty in difficulties {
        let previous = headers.last().or(parent);
        let header = Header {
            number: previous.map_or(0, |h: &SealedHeader| h.number + 1),
            parent_hash: previous.map_or(B256::ZERO, |h| h.hash()),
            ommers_hash: EMPTY_OMMER_ROOT_HASH,
            transactions_root: EMPTY_ROOT_HASH,
            difficulty: U256::from(difficulty),
            nonce: salt.into(),
            ..Default::default()
        };
        headers.push(SealedHeader::seal_slow(header));
    }
    headers
}

/// Inserts `headers` as canonical blocks with empty bodies.
pub fn insert_canonical(factory: &TestFactory, headers: &[SealedHeader]) {
    let provider = factory.provider_rw().unwrap();
    for header in headers {
        let block = Block { header: header.clone_header(), body: Default::default() };
        provider.insert_block(&RecoveredBlock::new_unhashed(block, vec![])).unwrap();
    }
    provider.commit().unwrap();
}

/// Inserts `blocks` as canonical blocks with their bodies, uncles included, for tests that need
/// a block the database holds with ommers ([`insert_canonical`] writes empty bodies).
pub fn insert_canonical_blocks(factory: &TestFactory, blocks: &[Block]) {
    let provider = factory.provider_rw().unwrap();
    for block in blocks {
        provider.insert_block(&RecoveredBlock::new_unhashed(block.clone(), vec![])).unwrap();
    }
    provider.commit().unwrap();
}

/// The [`Head`] Reth's engine sends for `header`: total difficulty zero.
pub fn head(header: &SealedHeader) -> Head {
    Head {
        number: header.number,
        hash: header.hash(),
        difficulty: header.difficulty,
        total_difficulty: U256::ZERO,
        timestamp: header.timestamp,
    }
}
