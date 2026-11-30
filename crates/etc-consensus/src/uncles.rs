//! Uncle (ommer) validation rules of the ethash engine, split in the context-free rules
//! ([`validate_uncles_basic`]) and the ones that need the block's ancestry ([`validate_uncles`]),
//! both checked after execution. The specification is the Yellow Paper; ECIP-1017 only
//! sets what uncles are paid.

use alloy_consensus::Header;
use alloy_primitives::B256;
use reth_primitives_traits::SealedHeader;
use std::collections::HashSet;

/// Maximum number of uncles per block.
pub const MAX_UNCLES: usize = 2;

/// Deepest allowed uncle: an uncle's parent must be one of the block's seven most recent
/// ancestors and may not be the block's own parent, so the uncle is at most six blocks behind.
pub const MAX_UNCLE_DEPTH: u64 = 6;

/// Uncle validation failure.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum UncleError {
    /// More than [`MAX_UNCLES`] uncles.
    #[error("too many uncles: {count} > {MAX_UNCLES}")]
    TooMany {
        /// Number of uncles in the block.
        count: usize,
    },
    /// The uncle is not strictly older than the block or deeper than [`MAX_UNCLE_DEPTH`].
    #[error("uncle {uncle_number} is at an invalid depth for block {block_number}")]
    InvalidDepth {
        /// Uncle number.
        uncle_number: u64,
        /// Including block number.
        block_number: u64,
    },
    /// The uncle was already included, or is the block itself.
    #[error("duplicate uncle {hash}")]
    Duplicate {
        /// Uncle hash.
        hash: B256,
    },
    /// The uncle is a canonical ancestor of the block.
    #[error("uncle {hash} is an ancestor")]
    IsAncestor {
        /// Uncle hash.
        hash: B256,
    },
    /// The uncle's parent is unknown or is the block's own parent.
    #[error("uncle {hash} has a dangling parent {parent}")]
    Dangling {
        /// Uncle hash.
        hash: B256,
        /// Uncle parent hash.
        parent: B256,
    },
}

/// Recent ancestry of a block, needed for the context-dependent uncle rules.
#[derive(Debug, Clone, Default)]
pub struct UncleAncestry {
    /// Up to seven most recent ancestors of the block, most recent first.
    pub ancestors: Vec<SealedHeader>,
    /// Hashes of the uncles those ancestors included.
    pub included_uncles: HashSet<B256>,
}

/// Validates the uncle rules that need no chain context: count, depth and duplicates within the
/// block. Returns the uncle hashes in body order so callers do not hash the headers again.
pub fn validate_uncles_basic(header: &Header, uncles: &[Header]) -> Result<Vec<B256>, UncleError> {
    if uncles.len() > MAX_UNCLES {
        return Err(UncleError::TooMany { count: uncles.len() });
    }
    let mut hashes = Vec::with_capacity(uncles.len());
    for uncle in uncles {
        let depth = header.number.saturating_sub(uncle.number);
        if uncle.number >= header.number || depth > MAX_UNCLE_DEPTH {
            return Err(UncleError::InvalidDepth {
                uncle_number: uncle.number,
                block_number: header.number,
            });
        }
        let hash = uncle.hash_slow();
        if hashes.contains(&hash) {
            return Err(UncleError::Duplicate { hash });
        }
        hashes.push(hash);
    }
    Ok(hashes)
}

/// Validates every uncle rule, including those that need the block's ancestry: rewarded once, not
/// an ancestor, parent among the recent ancestors but not the block's own parent. The uncle's own
/// header rules (difficulty, seal) are the caller's job: they need the uncle's parent.
pub fn validate_uncles(
    block: &SealedHeader,
    uncles: &[Header],
    ancestry: &UncleAncestry,
) -> Result<(), UncleError> {
    let hashes = validate_uncles_basic(block.header(), uncles)?;

    let ancestor_hashes: HashSet<B256> = ancestry.ancestors.iter().map(|h| h.hash()).collect();
    let mut rewarded = ancestry.included_uncles.clone();
    rewarded.insert(block.hash());

    for (uncle, hash) in uncles.iter().zip(hashes) {
        if !rewarded.insert(hash) {
            return Err(UncleError::Duplicate { hash });
        }
        if ancestor_hashes.contains(&hash) {
            return Err(UncleError::IsAncestor { hash });
        }
        if !ancestor_hashes.contains(&uncle.parent_hash) || uncle.parent_hash == block.parent_hash {
            return Err(UncleError::Dangling { hash, parent: uncle.parent_hash });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::U256;
    use std::slice::from_ref;

    fn header(number: u64, parent: B256, salt: u64) -> Header {
        Header { number, parent_hash: parent, difficulty: U256::from(salt), ..Default::default() }
    }

    /// Builds a canonical chain `0..=len` and returns the sealed headers, most recent first.
    fn chain(len: u64) -> Vec<SealedHeader> {
        let mut out = Vec::new();
        let mut parent = B256::ZERO;
        for n in 0..=len {
            let sealed = SealedHeader::seal_slow(header(n, parent, 1));
            parent = sealed.hash();
            out.push(sealed);
        }
        out.reverse();
        out
    }

    fn child_of(parent: &SealedHeader) -> SealedHeader {
        SealedHeader::seal_slow(header(parent.number + 1, parent.hash(), 7))
    }

    #[test]
    fn basic_rules() {
        let block = Header { number: 10, ..Default::default() };
        assert_eq!(validate_uncles_basic(&block, &[]), Ok(Vec::new()));

        let u1 = header(9, B256::repeat_byte(1), 1);
        let u2 = header(4, B256::repeat_byte(2), 2);
        assert_eq!(
            validate_uncles_basic(&block, &[u1.clone(), u2.clone()]),
            Ok(vec![u1.hash_slow(), u2.hash_slow()])
        );
        // Too many.
        let three = [u1.clone(), u2, header(8, B256::repeat_byte(3), 3)];
        assert_eq!(validate_uncles_basic(&block, &three), Err(UncleError::TooMany { count: 3 }));
        // Too deep (depth 7) and not older.
        for bad in [header(3, B256::ZERO, 1), header(10, B256::ZERO, 1), header(11, B256::ZERO, 1)]
        {
            assert_eq!(
                validate_uncles_basic(&block, from_ref(&bad)),
                Err(UncleError::InvalidDepth { uncle_number: bad.number, block_number: 10 })
            );
        }
        // Duplicate inside the block.
        assert_eq!(
            validate_uncles_basic(&block, &[u1.clone(), u1.clone()]),
            Err(UncleError::Duplicate { hash: u1.hash_slow() })
        );
    }

    #[test]
    fn context_rules() {
        let canonical = chain(10);
        let tip = &canonical[0];
        let block = child_of(tip);
        let ancestry =
            UncleAncestry { ancestors: canonical[..7].to_vec(), included_uncles: HashSet::new() };

        // A sibling of block 8 (child of block 7) is a valid uncle of block 11.
        let block7 = &canonical[3];
        let good = header(8, block7.hash(), 99);
        validate_uncles(&block, from_ref(&good), &ancestry).unwrap();

        // A sibling of the block itself (child of block 10) fails the depth rule first.
        let sibling = header(11, tip.hash(), 99);
        assert_eq!(
            validate_uncles(&block, &[sibling], &ancestry),
            Err(UncleError::InvalidDepth { uncle_number: 11, block_number: 11 })
        );

        // An uncle that passes the depth rule but claims the block's parent as its own parent
        // is dangling.
        let claims_parent = header(10, tip.hash(), 99);
        assert_eq!(
            validate_uncles(&block, from_ref(&claims_parent), &ancestry),
            Err(UncleError::Dangling { hash: claims_parent.hash_slow(), parent: tip.hash() })
        );

        // A canonical ancestor is not an uncle.
        let ancestor = &canonical[2];
        assert_eq!(
            validate_uncles(&block, from_ref(ancestor.header()), &ancestry),
            Err(UncleError::IsAncestor { hash: ancestor.hash() })
        );

        // An unknown parent is dangling.
        let orphan = header(8, B256::repeat_byte(0xee), 1);
        assert_eq!(
            validate_uncles(&block, from_ref(&orphan), &ancestry),
            Err(UncleError::Dangling { hash: orphan.hash_slow(), parent: orphan.parent_hash })
        );

        // An uncle already rewarded by an ancestor is a duplicate.
        let mut rewarded = ancestry;
        rewarded.included_uncles.insert(good.hash_slow());
        assert_eq!(
            validate_uncles(&block, from_ref(&good), &rewarded),
            Err(UncleError::Duplicate { hash: good.hash_slow() })
        );
    }
}
