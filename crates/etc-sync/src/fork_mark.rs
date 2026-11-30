//! The backfill's one persistent record, the [`ForkMark`]: it stays until a fork the backfill
//! unwound the node for has beaten the head it replaced, so a crash in that window is recovered
//! on restart ([`crate::backfill`]).
//!
//! It lives in Reth's `Metadata` table under [`KEY`], written and deleted in a commit of its own,
//! before the `Pipeline::unwind` it protects. Runs are serial, so there is no compare-and-swap. A
//! stored value that does not decode is never read as "no mark" and only the operator's
//! `retc fork-mark clear` deletes it: [`ForkMarkStore::get`] fails with a [`ForkMarkError`].
//!
//! Design: `docs/architecture/sync.md`, section "The fork mark and the crash window".

use alloy_primitives::{BlockNumber, B256};
use reth_provider::{
    providers::ProviderNodeTypes, MetadataProvider, MetadataWriter, ProviderFactory,
    ProviderError, ProviderResult,
};
use thiserror::Error;

/// The `Metadata` key of the mark.
pub const KEY: &str = "etc_fork_mark";

/// What a backfill that unwound the node for a fork leaves behind until the fork has beaten the
/// head it replaced.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ForkMark {
    /// The block the fork leaves the local chain at: where the node rests when the fork fails.
    pub base: BlockNumber,
    /// The hash of the fork's first block, `base + 1`: the database is on the fork when it has
    /// this block at that number.
    pub first: B256,
    /// The first block of the fork that beats the old head. A node at or above it has beaten it.
    pub beats_at: BlockNumber,
}

/// Why the stored fork mark cannot be read. The record is left in the database untouched.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum ForkMarkError {
    /// The first byte is not the version this build writes: another version of the node wrote it.
    #[error(
        "the fork mark (metadata key `{KEY}`) has version {version} and {len} bytes, but this \
         build reads version {expected}: it was written by a different version of the node; the \
         record is kept as it is; start the version of the node that wrote it, or remove it on \
         purpose with `retc fork-mark clear` (same --chain and --datadir; read the warning in its \
         --help first)"
    )]
    UnknownVersion {
        /// The version byte found.
        version: u8,
        /// The length found.
        len: usize,
        /// The version this build reads.
        expected: u8,
    },
    /// The version is this build's but the length is not, or there are no bytes at all.
    #[error(
        "the fork mark (metadata key `{KEY}`) has {len} bytes, but version {expected_version} has \
         {expected_len}: it is corrupt; the record is kept as it is; remove it on purpose with \
         `retc fork-mark clear` (same --chain and --datadir; read the warning in its --help first)"
    )]
    Malformed {
        /// The length found.
        len: usize,
        /// The version this build reads.
        expected_version: u8,
        /// The length of that version.
        expected_len: usize,
    },
}

impl ForkMark {
    const ENCODED: usize = 1 + 8 + 32 + 8;
    const VERSION: u8 = 1;

    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(Self::ENCODED);
        out.push(Self::VERSION);
        out.extend_from_slice(&self.base.to_be_bytes());
        out.extend_from_slice(self.first.as_slice());
        out.extend_from_slice(&self.beats_at.to_be_bytes());
        out
    }

    pub(crate) fn decode(bytes: &[u8]) -> Result<Self, ForkMarkError> {
        let malformed = ForkMarkError::Malformed {
            len: bytes.len(),
            expected_version: Self::VERSION,
            expected_len: Self::ENCODED,
        };
        let Some(&version) = bytes.first() else { return Err(malformed) };
        if version != Self::VERSION {
            return Err(ForkMarkError::UnknownVersion {
                version,
                len: bytes.len(),
                expected: Self::VERSION,
            });
        }
        if bytes.len() != Self::ENCODED {
            return Err(malformed);
        }
        let number = |range: std::ops::Range<usize>| -> Result<u64, ForkMarkError> {
            let array = bytes[range].try_into().map_err(|_| malformed)?;
            Ok(u64::from_be_bytes(array))
        };
        Ok(Self {
            base: number(1..9)?,
            first: B256::from_slice(&bytes[9..41]),
            beats_at: number(41..49)?,
        })
    }
}

/// Reads and writes the [`ForkMark`] of a database.
#[derive(Debug, Clone, Copy)]
pub struct ForkMarkStore;

/// The stored bytes of a mark and what this build reads in them ([`ForkMarkStore::inspect`]).
pub type Inspected = (Vec<u8>, Result<ForkMark, ForkMarkError>);

impl ForkMarkStore {
    /// The mark, if a run left one. A stored value that does not decode is an error
    /// ([`ForkMarkError`], inside [`ProviderError::Other`]) and stays in the database: it is the
    /// record of an unwind that may not have finished, so "cannot read it" is not "none pending".
    pub fn get<N: ProviderNodeTypes>(
        factory: &ProviderFactory<N>,
    ) -> ProviderResult<Option<ForkMark>> {
        let Some(bytes) = factory.get_metadata(KEY)? else { return Ok(None) };
        ForkMark::decode(&bytes).map(Some).map_err(ProviderError::other)
    }

    /// The stored bytes and what this build reads in them; `None` without a mark. Never deletes.
    pub fn inspect<N: ProviderNodeTypes>(
        factory: &ProviderFactory<N>,
    ) -> ProviderResult<Option<Inspected>> {
        let Some(bytes) = factory.get_metadata(KEY)? else { return Ok(None) };
        let decoded = ForkMark::decode(&bytes);
        Ok(Some((bytes, decoded)))
    }

    /// Records that the backfill is about to unwind the node for a fork, in a commit of its own.
    pub fn set<N: ProviderNodeTypes>(
        factory: &ProviderFactory<N>,
        mark: ForkMark,
    ) -> ProviderResult<()> {
        let provider = factory.provider_rw()?;
        provider.write_metadata(KEY, mark.encode())?;
        provider.commit()?;
        Ok(())
    }

    /// Deletes the mark: the fork beat the head it replaced, or the node was brought back to its
    /// base, or the operator removed an unreadable one (`retc fork-mark clear`). A no-op without
    /// one.
    pub fn clear<N: ProviderNodeTypes>(factory: &ProviderFactory<N>) -> ProviderResult<()> {
        let provider = factory.provider_rw()?;
        provider.delete_metadata(KEY)?;
        provider.commit()?;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use etc_consensus::test_utils::{valid_chain, STEADY_BLOCK_TIME};
    use etc_engine::test_utils::test_factory;
    use reth_provider::StorageSettingsCache;
    use std::assert_matches;

    #[test]
    fn the_mark_round_trips_and_is_deleted() {
        let factory = test_factory();
        let chain = valid_chain(None, 12, STEADY_BLOCK_TIME, 0);
        assert_eq!(ForkMarkStore::get(&factory).unwrap(), None);
        let mark = ForkMark { base: 9, first: chain[10].hash(), beats_at: 14 };
        ForkMarkStore::set(&factory, mark).unwrap();
        assert_eq!(ForkMarkStore::get(&factory).unwrap(), Some(mark));
        // A second mark replaces the first.
        let other = ForkMark { base: 3, first: chain[4].hash(), beats_at: 8 };
        ForkMarkStore::set(&factory, other).unwrap();
        assert_eq!(ForkMarkStore::get(&factory).unwrap(), Some(other));
        ForkMarkStore::clear(&factory).unwrap();
        assert_eq!(ForkMarkStore::get(&factory).unwrap(), None);
        // Deleting what is not there is fine.
        ForkMarkStore::clear(&factory).unwrap();
    }

    fn store_raw(factory: &ProviderFactory<impl ProviderNodeTypes>, bytes: Vec<u8>) {
        let provider = factory.provider_rw().unwrap();
        provider.write_metadata(KEY, bytes).unwrap();
        provider.commit().unwrap();
    }

    fn read_error(factory: &ProviderFactory<impl ProviderNodeTypes>) -> ForkMarkError {
        let err = ForkMarkStore::get(factory).unwrap_err();
        *err.downcast_other_ref::<ForkMarkError>().expect("a ForkMarkError")
    }

    #[test]
    fn a_mark_of_an_unknown_version_is_an_error_and_is_kept() {
        let factory = test_factory();
        let mut bytes = vec![2; ForkMark::ENCODED];
        bytes[1] = 7;
        store_raw(&factory, bytes.clone());
        assert_eq!(
            read_error(&factory),
            ForkMarkError::UnknownVersion { version: 2, len: ForkMark::ENCODED, expected: 1 }
        );
        // Whatever its length: a different version may encode differently.
        store_raw(&factory, vec![9; 3]);
        assert_matches!(read_error(&factory), ForkMarkError::UnknownVersion { version: 9, .. });
        store_raw(&factory, bytes.clone());
        let _ = ForkMarkStore::get(&factory).unwrap_err();
        // The record is where it was, byte for byte, however many times it is read.
        assert_eq!(factory.get_metadata(KEY).unwrap(), Some(bytes));
    }

    #[test]
    fn a_truncated_or_overlong_mark_is_an_error_and_is_kept() {
        let factory = test_factory();
        let encoded = ForkMark::ENCODED;
        let valid = ForkMark { base: 1, first: B256::repeat_byte(3), beats_at: 2 }.encode();
        for bytes in [vec![], vec![1; 10], valid[..encoded - 1].to_vec(), vec![1; encoded + 1]] {
            store_raw(&factory, bytes.clone());
            assert_eq!(
                read_error(&factory),
                ForkMarkError::Malformed {
                    len: bytes.len(),
                    expected_version: 1,
                    expected_len: encoded
                }
            );
            assert_eq!(factory.get_metadata(KEY).unwrap(), Some(bytes));
        }
    }

    #[test]
    fn the_error_names_the_record_and_its_likely_cause() {
        let factory = test_factory();
        store_raw(&factory, vec![2; ForkMark::ENCODED]);
        let text = ForkMarkStore::get(&factory).unwrap_err().to_string();
        assert!(text.contains(KEY) && text.contains("different version"), "{text}");
        assert!(text.contains("retc fork-mark clear"), "{text}");
        assert!(text.contains("version of the node that wrote it"), "{text}");
        store_raw(&factory, vec![1; 5]);
        let text = ForkMarkStore::get(&factory).unwrap_err().to_string();
        assert!(text.contains("corrupt") && text.contains("5 bytes"), "{text}");
        assert!(text.contains("retc fork-mark clear"), "{text}");
    }

    #[test]
    fn inspect_returns_the_bytes_and_the_decode_without_deleting() {
        let factory = test_factory();
        assert_eq!(ForkMarkStore::inspect(&factory).unwrap(), None);
        let mark = ForkMark { base: 9, first: B256::repeat_byte(3), beats_at: 14 };
        ForkMarkStore::set(&factory, mark).unwrap();
        assert_eq!(ForkMarkStore::inspect(&factory).unwrap(), Some((mark.encode(), Ok(mark))));
        let bytes = vec![2; ForkMark::ENCODED];
        store_raw(&factory, bytes.clone());
        let (stored, decoded) = ForkMarkStore::inspect(&factory).unwrap().unwrap();
        assert_eq!(stored, bytes);
        assert_matches!(decoded, Err(ForkMarkError::UnknownVersion { version: 2, .. }));
        assert_eq!(factory.get_metadata(KEY).unwrap(), Some(bytes));
    }

    #[test]
    fn a_valid_mark_is_read_after_the_deliberate_clear_of_an_unreadable_one() {
        let factory = test_factory();
        store_raw(&factory, vec![2; ForkMark::ENCODED]);
        let _ = ForkMarkStore::get(&factory).unwrap_err();
        // Only `clear` removes it.
        ForkMarkStore::clear(&factory).unwrap();
        assert_eq!(factory.get_metadata(KEY).unwrap(), None);
        assert_eq!(ForkMarkStore::get(&factory).unwrap(), None);
        let mark = ForkMark { base: 1, first: B256::repeat_byte(3), beats_at: 2 };
        ForkMarkStore::set(&factory, mark).unwrap();
        assert_eq!(ForkMarkStore::get(&factory).unwrap(), Some(mark));
    }

    #[test]
    fn the_mark_does_not_disturb_what_reth_keeps_in_the_same_table() {
        let factory = test_factory();
        let settings = factory.cached_storage_settings();
        let mark = ForkMark { base: 1, first: B256::repeat_byte(3), beats_at: 2 };
        ForkMarkStore::set(&factory, mark).unwrap();
        ForkMarkStore::clear(&factory).unwrap();
        assert_eq!(factory.cached_storage_settings(), settings);
        assert!(factory.provider().unwrap().pipeline_unwind().unwrap().is_none());
    }
}
