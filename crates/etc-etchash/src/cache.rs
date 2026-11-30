//! Verification caches: generation of the epoch cache from its seed.

use crate::{
    epoch::{cache_size, seed_hash, CacheEpoch},
    hashimoto::{read_u32, HASH_BYTES},
};
use alloy_primitives::B256;
use sha3::{Digest, Keccak512};

/// Number of rounds in cache production.
const CACHE_ROUNDS: usize = 3;

/// Generates the verification cache of an epoch.
pub fn make_cache(cache_epoch: CacheEpoch) -> Vec<u8> {
    let CacheEpoch { epoch, epoch_length } = cache_epoch;
    generate_cache(cache_size(epoch), seed_hash(epoch, epoch_length))
}

/// Generates a verification cache of `size` bytes from `seed`: keccak512 fill, then
/// `CACHE_ROUNDS` passes of `RandMemoHash`.
pub fn generate_cache(size: usize, seed: B256) -> Vec<u8> {
    let rows = size / HASH_BYTES;
    let mut cache = vec![0u8; size];

    cache[..HASH_BYTES].copy_from_slice(&Keccak512::digest(seed.as_slice()));
    for i in 1..rows {
        let hash: [u8; HASH_BYTES] =
            Keccak512::digest(&cache[(i - 1) * HASH_BYTES..i * HASH_BYTES]).into();
        cache[i * HASH_BYTES..(i + 1) * HASH_BYTES].copy_from_slice(&hash);
    }

    let mut xored = [0u8; HASH_BYTES];
    for _ in 0..CACHE_ROUNDS {
        for i in 0..rows {
            let src = (i + rows - 1) % rows;
            let dst = i * HASH_BYTES;
            let xor = read_u32(&cache, dst) as usize % rows;
            for j in 0..HASH_BYTES {
                xored[j] = cache[src * HASH_BYTES + j] ^ cache[xor * HASH_BYTES + j];
            }
            let hash: [u8; HASH_BYTES] = Keccak512::digest(xored).into();
            cache[dst..dst + HASH_BYTES].copy_from_slice(&hash);
        }
    }
    cache
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::hex;
    use etc_chainspec::ETHASH_EPOCH_LENGTH;

    #[test]
    fn small_cache_matches_the_reference_vector() {
        // A 1024-byte cache of epoch 0.
        let cache = generate_cache(1024, seed_hash(0, ETHASH_EPOCH_LENGTH));
        let want = hex!(
            "7ce2991c951f7bf4c4c1bb119887ee07871eb5339d7b97b8588e85c742de90e5bafd5bbe6ce93a134fb6be9ad3e30db99d9528a2ea7846833f52e9ca119b6b54"
            "8979480c46e19972bd0738779c932c1b43e665a2fd3122fc3ddb2691f353ceb0ed3e38b8f51fd55b6940290743563c9f8fa8822e611924657501a12aafab8a8d"
            "88fb5fbae3a99d14792406672e783a06940a42799b1c38bc28715db6d37cb11f9f6b24e386dc52dd8c286bd8c36fa813dffe4448a9f56ebcbeea866b42f68d22"
            "6c32aae4d695a23cab28fd74af53b0c2efcc180ceaaccc0b2e280103d097a03c1d1b0f0f26ce5f32a90238f9bc49f645db001ef9cd3d13d44743f841fad11a37"
            "fa290c62c16042f703578921f30b9951465aae2af4a5dad43a7341d7b4a62750954965a47a1c3af638dc3495c4d62a9bab843168c9fc0114e79cffd1b2827b01"
            "75d30ba054658f214e946cf24c43b40d3383fbb0493408e5c5392434ca21bbcf43200dfb876c713d201813934fa485f48767c5915745cf0986b1dc0f33e57748"
            "bf483ee2aff4248dfe461ec0504a13628401020fc22638584a8f2f5206a13b2f233898c78359b21c8226024d0a7a93df5eb6c282bdbf005a4aab497e096f2847"
            "76c71cee57932a8fb89f6d6b8743b60a4ea374899a94a2e0f218d5c55818cefb1790c8529a76dba31ebb0f4592d709b49587d2317970d39c086f18dd244291d9"
            "eedb16705e53e3350591bd4ff4566a3595ac0f0ce24b5e112a3d033bc51b6fea0a92296dea7f5e20bf6ee6bc347d868fda193c395b9bb147e55e5a9f67cfe741"
            "7eea7d699b155bd13804204df7ea91fa9249e4474dddf35188f77019c67d201e4c10d7079c5ad492a71afff9a23ca7e900ba7d1bdeaf3270514d8eb35eab8a0a"
            "718bb7273aeb37768fa589ed8ab01fbf4027f4ebdbbae128d21e485f061c20183a9bc2e31edbda0727442e9d58eb0fe198440fe199e02e77c0f7b99973f1f74c"
            "c9089a51ab96c94a84d66e6aa48b2d0a4543adb5a789039a2aa7b335ca85c91026c7d3c894da53ae364188c3fd92f78e01d080399884a47385aa792e38150cda"
            "a8620b2ebeca41fbc773bb837b5e724d6eb2de570d99858df0d7d97067fb8103b21757873b735097b35d3bea8fd1c359a9e8a63c1540c76c9784cf8d975e995c"
            "778401b94a2e66e6993ad67ad3ecdc2acb17779f1ea8606827ec92b11c728f8c3b6d3f04a3e6ed05ff81dd76d5dc5695a50377bc135aaf1671cf68b750315493"
            "6c64510164d53312bf3c41740c7a237b05faf4a191bd8a95dafa068dbcf370255c725900ce5c934f36feadcfe55b687c440574c1f06f39d207a8553d39156a24"
            "845f64fd8324bb85312979dead74f764c9677aab89801ad4f927f1c00f12e28f22422bb44200d1969d9ab377dd6b099dc6dbc3222e9321b2c1e84f8e2f07731c"
        );
        assert_eq!(cache.as_slice(), want.as_slice());
    }
}
