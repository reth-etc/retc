//! Total difficulty of the proof-of-work chain: [`TdStore`] answers the queries (a block's total
//! difficulty by hash, computed from its parent's when not stored; the chain head with its total
//! difficulty) over the table [`crate::td_table`] defines and fills.
//!
//! Design: `docs/architecture/sync.md`, section "Total difficulty store".

use alloy_consensus::BlockHeader;
use alloy_eips::eip2124::Head;
use alloy_primitives::{BlockHash, U256};
use reth_provider::{
    BlockHashReader, BlockNumReader, DatabaseProviderFactory, HeaderProvider, ProviderResult,
};
use std::fmt;
use tracing::{debug, error};

pub use crate::td_table::EtcTables;

/// Total difficulty of blocks, read through `P`, the node's provider (the `BlockchainProvider`
/// includes the engine's in-memory canonical blocks). No state of its own: every instance over the
/// same database sees the same values. Block 0 is the genesis block, as on both ETC networks.
#[derive(Clone)]
pub struct TdStore<P> {
    pub(crate) provider: P,
}

impl<P> TdStore<P>
where
    P: DatabaseProviderFactory + HeaderProvider + BlockHashReader + BlockNumReader,
{
    /// Creates a store over `provider`, whose database must have the [`EtcTables`].
    pub const fn new(provider: P) -> Self {
        Self { provider }
    }

    /// Computes the total difficulty of `header` without storing it: its difficulty for the
    /// genesis block, the parent's stored total difficulty plus its difficulty otherwise.
    /// Returns `None` when the parent's total difficulty is not stored.
    pub fn compute(&self, header: &P::Header) -> ProviderResult<Option<U256>> {
        if header.number() == 0 {
            return Ok(Some(header.difficulty()));
        }
        Ok(self.header_td(header.parent_hash())?.map(|parent_td| parent_td + header.difficulty()))
    }

    /// Returns `head` with its stored total difficulty, else the one computed from its parent's,
    /// or `None` when neither is available (logged): the caller must not advertise the head with a
    /// made-up zero. The indexer reports the head again once it stores the value.
    pub fn head_with_td(&self, mut head: Head) -> Option<Head> {
        match self.header_td_or_compute(head.hash) {
            Ok(Some(td)) => {
                head.total_difficulty = td;
                Some(head)
            }
            Ok(None) => {
                debug!(
                    target: "etc::td",
                    number = head.number,
                    hash = %head.hash,
                    "total difficulty of the head is not stored yet"
                );
                None
            }
            Err(err) => {
                error!(
                    target: "etc::td",
                    %err,
                    number = head.number,
                    hash = %head.hash,
                    "failed to read the total difficulty of the head"
                );
                None
            }
        }
    }

    /// The stored total difficulty of the block with `hash`, else the one computed from its
    /// parent's when the provider knows the header.
    pub fn header_td_or_compute(&self, hash: BlockHash) -> ProviderResult<Option<U256>> {
        if let Some(td) = self.header_td(hash)? {
            return Ok(Some(td));
        }
        match self.provider.header(hash)? {
            Some(header) => self.compute(&header),
            None => Ok(None),
        }
    }
}

impl<P> fmt::Debug for TdStore<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TdStore").finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        td_table::INDEX_BATCH,
        test_utils::{chain, head, insert_canonical, test_store},
    };

    #[test]
    fn compute_derives_competing_blocks_from_their_parent() {
        let (factory, store) = test_store();
        let canonical = chain(None, &[100; 4], 0);
        insert_canonical(&factory, &canonical);
        assert_eq!(store.index_canonical(INDEX_BATCH).unwrap().map(|i| i.blocks), Some(0..=3));

        // A competing block 3 with a heavier difficulty.
        let competing = chain(Some(&canonical[2]), &[150], 1).remove(0);
        assert_eq!(store.header_td(competing.hash()).unwrap(), None);
        assert_eq!(store.compute(&competing).unwrap(), Some(U256::from(450)));
        // A block whose parent's total difficulty is not stored has none.
        let orphan = chain(Some(&competing), &[150], 2).remove(0);
        assert_eq!(store.compute(&orphan).unwrap(), None);
        // Genesis total difficulty is its own difficulty.
        assert_eq!(store.compute(&canonical[0]).unwrap(), Some(U256::from(100)));

        // Once the driver stores the competing block, its children can be derived, and the
        // canonical chain is unaffected.
        store.insert(competing.hash(), U256::from(450)).unwrap();
        assert_eq!(store.header_td(competing.hash()).unwrap(), Some(U256::from(450)));
        assert_eq!(store.compute(&orphan).unwrap(), Some(U256::from(600)));
        assert_eq!(store.header_td(canonical[3].hash()).unwrap(), Some(U256::from(400)));
        assert_eq!(store.index_canonical(INDEX_BATCH).unwrap(), None);
    }

    #[test]
    fn head_with_td_reads_stored_or_computed_values() {
        let (factory, store) = test_store();
        let headers = chain(None, &[100; 3], 0);
        insert_canonical(&factory, &headers);
        assert_eq!(store.index_canonical(2).unwrap().map(|i| i.blocks), Some(0..=1));

        let with_td = |header, td: u64| Head { total_difficulty: U256::from(td), ..head(header) };
        // Stored.
        assert_eq!(store.head_with_td(head(&headers[1])), Some(with_td(&headers[1], 200)));
        // Not indexed yet, but the parent is: computed.
        assert_eq!(store.head_with_td(head(&headers[2])), Some(with_td(&headers[2], 300)));
        // Unknown block, and a block whose parent's total difficulty is unknown: none.
        let unknown = chain(Some(&headers[2]), &[100; 2], 1).remove(1);
        assert_eq!(store.head_with_td(head(&unknown)), None);
    }
}
