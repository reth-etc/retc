//! The hashimoto function: dataset items derived from the cache, the light and full evaluations
//! and the interleaved lanes.

use alloy_primitives::{keccak256, B256};
use sha3::{Digest, Keccak512};

/// Hash length in bytes.
pub(crate) const HASH_BYTES: usize = 64;
/// Number of 32-bit words in a hash.
pub(crate) const HASH_WORDS: usize = HASH_BYTES / 4;
/// Width of the mix in bytes.
pub(crate) const MIX_BYTES: usize = 128;
/// Number of 32-bit words in the mix.
pub(crate) const MIX_WORDS: usize = MIX_BYTES / 4;
/// Number of parents of each dataset element.
pub(crate) const DATASET_PARENTS: u32 = 256;
/// Number of accesses in the hashimoto loop.
pub(crate) const LOOP_ACCESSES: usize = 64;
/// FNV prime.
const FNV_PRIME: u32 = 0x0100_0193;

#[inline]
pub(crate) const fn read_u32(bytes: &[u8], offset: usize) -> u32 {
    u32::from_le_bytes([bytes[offset], bytes[offset + 1], bytes[offset + 2], bytes[offset + 3]])
}

#[inline]
pub(crate) const fn fnv(a: u32, b: u32) -> u32 {
    a.wrapping_mul(FNV_PRIME) ^ b
}

/// Derives dataset item `index` from the cache (light evaluation).
pub(crate) fn dataset_item(cache: &[u8], index: u32) -> [u32; HASH_WORDS] {
    let rows = (cache.len() / HASH_BYTES) as u32;
    let offset = (index % rows) as usize * HASH_BYTES;

    let mut mix = [0u8; HASH_BYTES];
    mix.copy_from_slice(&cache[offset..offset + HASH_BYTES]);
    let first = read_u32(&mix, 0) ^ index;
    mix[..4].copy_from_slice(&first.to_le_bytes());
    let mix: [u8; HASH_BYTES] = Keccak512::digest(mix).into();

    let mut words = [0u32; HASH_WORDS];
    for (i, word) in words.iter_mut().enumerate() {
        *word = read_u32(&mix, i * 4);
    }

    for parent in 0..DATASET_PARENTS {
        let parent_row =
            (fnv(index ^ parent, words[parent as usize % HASH_WORDS]) % rows) as usize * HASH_BYTES;
        for (i, word) in words.iter_mut().enumerate() {
            *word = fnv(*word, read_u32(cache, parent_row + i * 4));
        }
    }

    let mut bytes = [0u8; HASH_BYTES];
    for (i, word) in words.iter().enumerate() {
        bytes[i * 4..(i + 1) * 4].copy_from_slice(&word.to_le_bytes());
    }
    let hash: [u8; HASH_BYTES] = Keccak512::digest(bytes).into();
    let mut out = [0u32; HASH_WORDS];
    for (i, word) in out.iter_mut().enumerate() {
        *word = read_u32(&hash, i * 4);
    }
    out
}

/// Hashimoto light evaluation, returning `(mix_hash, result)`. A seal is valid when `mix_hash`
/// equals the header's and `result` as a big-endian number is at most `2^256 / difficulty`.
pub fn hashimoto_light(
    seal_hash: B256,
    nonce: u64,
    full_size: usize,
    cache: &[u8],
) -> (B256, B256) {
    hashimoto_full(seal_hash, nonce, full_size, &CacheLookup(cache))
}

/// Source of full-dataset items: item `index` as 16 `u32` words.
pub trait DatasetLookup {
    /// Returns dataset item `index`; `index` is below `full_size / 64`.
    fn item(&self, index: u32) -> [u32; 16];
}

/// Dataset items derived from the verification cache on each lookup (the light evaluation).
#[derive(Debug, Clone, Copy)]
pub struct CacheLookup<'a>(pub &'a [u8]);

impl DatasetLookup for CacheLookup<'_> {
    #[inline]
    fn item(&self, index: u32) -> [u32; 16] {
        dataset_item(self.0, index)
    }
}

/// In-memory items, item `i` at position `i`.
impl DatasetLookup for [[u32; 16]] {
    #[inline]
    fn item(&self, index: u32) -> [u32; 16] {
        self[index as usize]
    }
}

impl<D: DatasetLookup + ?Sized> DatasetLookup for &D {
    #[inline]
    fn item(&self, index: u32) -> [u32; 16] {
        (**self).item(index)
    }
}

/// Hashimoto over a full dataset of `full_size` bytes, returning `(mix_hash, result)` as
/// [`hashimoto_light`] does.
pub fn hashimoto_full<D: DatasetLookup + ?Sized>(
    seal_hash: B256,
    nonce: u64,
    full_size: usize,
    dataset: &D,
) -> (B256, B256) {
    let [out] = hashimoto_full_lanes::<1, D>(seal_hash, nonce, full_size, dataset);
    out
}

/// [`hashimoto_full`] for the `N` nonces `nonce, nonce + 1, ..` (wrapping), hashed in lockstep so
/// the lanes' dependent dataset reads overlap in the memory system.
pub fn hashimoto_full_lanes<const N: usize, D: DatasetLookup + ?Sized>(
    seal_hash: B256,
    nonce: u64,
    full_size: usize,
    dataset: &D,
) -> [(B256, B256); N] {
    let rows = (full_size / MIX_BYTES) as u32;

    let mut seeds = [[0u8; HASH_BYTES]; N];
    let mut heads = [0u32; N];
    let mut mix = [[0u32; MIX_WORDS]; N];
    for lane in 0..N {
        let mut seed_input = [0u8; 40];
        seed_input[..32].copy_from_slice(seal_hash.as_slice());
        seed_input[32..].copy_from_slice(&nonce.wrapping_add(lane as u64).to_le_bytes());
        seeds[lane] = Keccak512::digest(seed_input).into();
        heads[lane] = read_u32(&seeds[lane], 0);
        for (i, word) in mix[lane].iter_mut().enumerate() {
            *word = read_u32(&seeds[lane], (i % HASH_WORDS) * 4);
        }
    }

    for i in 0..LOOP_ACCESSES {
        // Every lane's parent first, then the reads, so no lane's read waits on another's mixing.
        let mut parents = [0u32; N];
        for lane in 0..N {
            parents[lane] = fnv(i as u32 ^ heads[lane], mix[lane][i % MIX_WORDS]) % rows;
        }
        for lane in 0..N {
            for j in 0..MIX_BYTES / HASH_BYTES {
                let item = dataset.item(2 * parents[lane] + j as u32);
                for (k, word) in item.iter().enumerate() {
                    let idx = j * HASH_WORDS + k;
                    mix[lane][idx] = fnv(mix[lane][idx], *word);
                }
            }
        }
    }

    core::array::from_fn(|lane| {
        let m = &mix[lane];
        let mut digest = [0u8; 32];
        for i in 0..MIX_WORDS / 4 {
            let compressed = fnv(fnv(fnv(m[i * 4], m[i * 4 + 1]), m[i * 4 + 2]), m[i * 4 + 3]);
            digest[i * 4..(i + 1) * 4].copy_from_slice(&compressed.to_le_bytes());
        }
        let mut result_input = [0u8; HASH_BYTES + 32];
        result_input[..HASH_BYTES].copy_from_slice(&seeds[lane]);
        result_input[HASH_BYTES..].copy_from_slice(&digest);
        (B256::from(digest), keccak256(result_input))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        cache::{generate_cache, make_cache},
        epoch::{dataset_size, CacheEpoch},
    };
    use alloy_primitives::b256;
    use etc_chainspec::ETHASH_EPOCH_LENGTH;

    const HEADER_HASH: B256 =
        b256!("0xc9149cc0386e689d789a1c2f3d5d169a61a6218ed30e74414dc736e442ef3d1f");

    fn items(cache: &[u8], full_size: usize) -> Vec<[u32; 16]> {
        (0..(full_size / HASH_BYTES) as u32).map(|i| dataset_item(cache, i)).collect()
    }

    #[test]
    fn full_equals_light_for_200_nonces_over_an_epoch_0_dataset_prefix() {
        // The real epoch-0 cache over a 1 MiB prefix of its dataset: hashimoto reads only rows
        // below `full_size`, so the prefix's items stand in for the 1 GiB dataset.
        let cache = make_cache(CacheEpoch { epoch: 0, epoch_length: ETHASH_EPOCH_LENGTH });
        let full_size = 1 << 20;
        assert!(full_size < dataset_size(0));
        let items = items(&cache, full_size);
        for i in 0..200u64 {
            let nonce = i.wrapping_mul(0x9e37_79b9_7f4a_7c15);
            assert_eq!(
                hashimoto_full(HEADER_HASH, nonce, full_size, items.as_slice()),
                hashimoto_light(HEADER_HASH, nonce, full_size, &cache),
                "nonce {nonce:#x}"
            );
        }
    }

    fn assert_lanes_equal_single_nonces<const N: usize>(nonce: u64) {
        let cache = generate_cache(1024, B256::ZERO);
        let full_size = 32 * 1024;
        let items = items(&cache, full_size);
        let lanes = hashimoto_full_lanes::<N, _>(HEADER_HASH, nonce, full_size, items.as_slice());
        for (lane, out) in lanes.iter().enumerate() {
            let single = nonce.wrapping_add(lane as u64);
            assert_eq!(*out, hashimoto_full(HEADER_HASH, single, full_size, items.as_slice()));
            assert_eq!(*out, hashimoto_light(HEADER_HASH, single, full_size, &cache));
        }
    }

    #[test]
    fn lanes_equal_single_nonce_output() {
        assert_lanes_equal_single_nonces::<4>(1000);
        assert_lanes_equal_single_nonces::<8>(1000);
        // Lanes wrap past `u64::MAX` as the nonce counter does.
        assert_lanes_equal_single_nonces::<8>(u64::MAX - 3);
    }

    #[test]
    fn hashimoto_light_matches_the_reference_vector() {
        // A 1024-byte cache and a 32 KiB dataset.
        let cache = generate_cache(1024, B256::ZERO);
        let hash = b256!("0xc9149cc0386e689d789a1c2f3d5d169a61a6218ed30e74414dc736e442ef3d1f");
        let (digest, result) = hashimoto_light(hash, 0, 32 * 1024, &cache);
        assert_eq!(
            digest,
            b256!("0xe4073cffaef931d37117cefd9afd27ea0f1cad6a981dd2605c4a1ac97c519800")
        );
        assert_eq!(
            result,
            b256!("0xd3539235ee2e6f8db665c0a72169f55b7f6c605712330b778ec3944f0eb5a557")
        );
    }
}
