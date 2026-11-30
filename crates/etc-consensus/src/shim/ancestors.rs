//! UPSTREAM SHIM (`docs/UPSTREAM_SHIMS.md`, item 5): Reth's `Consensus` validates a block from
//! the block alone, so the uncle rules, which need up to seven ancestors, get them from a cache of
//! the blocks this consensus validated and from a lookup the node installs.
//!
//! Remove when: Reth passes an ancestor lookup that sees the engine's in-memory side chains to
//! `validate_block_post_execution` (item 5). The uncle rules themselves ([`crate::uncles`]) stay.

use alloy_consensus::Header;
use alloy_primitives::B256;
use reth_primitives_traits::SealedHeader;
use schnellru::{ByLength, LruMap};
use std::fmt::Debug;

/// Number of recently validated blocks [`crate::EtcConsensus`] remembers as uncle ancestors:
/// side branches are a few blocks deep and a check needs seven ancestors, so this is a wide margin.
pub(crate) const RECENT_BLOCKS: usize = 4096;

/// A block as the ancestry walk needs it: its sealed header and its uncle headers.
pub(crate) type AncestorBlock = (SealedHeader<Header>, Vec<Header>);

/// Object-safe lookup of a block (sealed header and uncle headers) by hash, installed with
/// [`crate::EtcConsensus::set_ancestor_lookup`]. The node wires it to its database provider, so it
/// sees the canonical chain only and must not block on anything but the database.
pub struct AncestorLookup(Box<dyn Fn(B256) -> Option<AncestorBlock> + Send + Sync>);

impl AncestorLookup {
    /// Creates a lookup from `lookup`, which returns `None` when the block is not found.
    pub fn new(lookup: impl Fn(B256) -> Option<AncestorBlock> + Send + Sync + 'static) -> Self {
        Self(Box::new(lookup))
    }

    /// Returns the block with `hash`, or `None` if it is not found.
    pub fn get(&self, hash: B256) -> Option<AncestorBlock> {
        (self.0)(hash)
    }
}

impl Debug for AncestorLookup {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("AncestorLookup").finish_non_exhaustive()
    }
}

/// The blocks [`crate::EtcConsensus`] validated most recently, evicting the oldest beyond the
/// capacity, so a side-branch ancestor is found although the database lacks it. Lookups `peek`
/// and a block remembered again keeps its place: the oldest to come in is the first to go.
#[derive(Debug)]
pub(crate) struct RecentBlocks(LruMap<B256, AncestorBlock, ByLength>);

impl RecentBlocks {
    /// An empty cache for `cap` blocks, at least one.
    pub(crate) fn new(cap: usize) -> Self {
        Self(LruMap::new(ByLength::new(u32::try_from(cap).unwrap_or(u32::MAX))))
    }

    /// Remembers `block` under `hash`. A hash that is already present keeps its place.
    pub(crate) fn insert(&mut self, hash: B256, block: AncestorBlock) {
        match self.0.peek_mut(&hash) {
            Some(present) => *present = block,
            None => {
                self.0.insert(hash, block);
            }
        }
    }

    pub(crate) fn get(&self, hash: &B256) -> Option<AncestorBlock> {
        self.0.peek(hash).cloned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_recent_blocks_cache_evicts_the_oldest() {
        let mut recent = RecentBlocks::new(3);
        let entry = |n: u64| {
            let header = SealedHeader::seal_slow(Header { number: n, ..Default::default() });
            (header.hash(), (header, Vec::new()))
        };
        let entries: Vec<_> = (0..5).map(entry).collect();
        for (hash, block) in entries.iter().take(3) {
            recent.insert(*hash, block.clone());
        }
        // Re-inserting a present hash neither duplicates it nor refreshes its place.
        recent.insert(entries[0].0, entries[0].1.clone());
        assert_eq!(recent.0.len(), 3);

        recent.insert(entries[3].0, entries[3].1.clone());
        assert!(recent.get(&entries[0].0).is_none());
        recent.insert(entries[4].0, entries[4].1.clone());
        assert!(recent.get(&entries[1].0).is_none());
        for kept in &entries[2..] {
            assert!(recent.get(&kept.0).is_some());
        }
        assert_eq!(recent.0.len(), 3);
        assert_eq!(RECENT_BLOCKS, 4096);
    }
}
