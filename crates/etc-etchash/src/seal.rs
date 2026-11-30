//! The seal: the hash a miner searches a nonce for, the target check and the failure type.

use alloy_consensus::Header;
use alloy_primitives::{keccak256, B256, U256};
use alloy_rlp::Encodable;

/// Proof-of-work target for `difficulty`: `floor(2^256 / difficulty)`, the value `eth_getWork`
/// hands out and miners compare against. A difficulty of 0 or 1 saturates to `U256::MAX`, the one
/// deviation, as `2^256` does not fit a word.
pub fn difficulty_to_target(difficulty: U256) -> U256 {
    if difficulty <= U256::ONE {
        U256::MAX
    } else {
        // `floor((2^256 - d) / d) + 1`, with `2^256 - d = MAX - (d - 1)` so nothing overflows.
        (U256::MAX - (difficulty - U256::ONE)) / difficulty + U256::ONE
    }
}

/// The yellow-paper check `result * difficulty <= 2^256`, computed without division so the
/// boundary is exact (the product is exactly `2^256` only for two powers of two).
pub const fn meets_target(result: U256, difficulty: U256) -> bool {
    result.checked_mul(difficulty).is_some()
        || (result.is_power_of_two()
            && difficulty.is_power_of_two()
            && result.trailing_zeros() + difficulty.trailing_zeros() == 256)
}

/// Checks a hashimoto evaluation of `header` (its `mix_hash` and `result`) against the header:
/// the mix hash must equal `header.mix_hash` and the result must meet the difficulty. The one
/// check behind the light verifier and the full-dataset path.
pub fn check_seal(header: &Header, mix_hash: B256, result: B256) -> Result<(), SealError> {
    if mix_hash != header.mix_hash {
        return Err(SealError::MixHashMismatch { expected: header.mix_hash, computed: mix_hash });
    }
    let result = U256::from_be_bytes(result.0);
    if !meets_target(result, header.difficulty) {
        let target = difficulty_to_target(header.difficulty);
        return Err(SealError::DifficultyNotMet { target, result });
    }
    Ok(())
}

/// Hash of the header without `mix_hash` and `nonce`: the value miners search a nonce for. A base
/// fee is encoded when present, for test chains that enable EIP-1559.
pub fn seal_hash(header: &Header) -> B256 {
    let base_fee_len = header.base_fee_per_gas.map_or(0, |fee| fee.length());
    let payload_length = header.parent_hash.length()
        + header.ommers_hash.length()
        + header.beneficiary.length()
        + header.state_root.length()
        + header.transactions_root.length()
        + header.receipts_root.length()
        + header.logs_bloom.length()
        + header.difficulty.length()
        + header.number.length()
        + header.gas_limit.length()
        + header.gas_used.length()
        + header.timestamp.length()
        + header.extra_data.length()
        + base_fee_len;

    let mut buf = Vec::with_capacity(payload_length + 3);
    alloy_rlp::Header { list: true, payload_length }.encode(&mut buf);
    header.parent_hash.encode(&mut buf);
    header.ommers_hash.encode(&mut buf);
    header.beneficiary.encode(&mut buf);
    header.state_root.encode(&mut buf);
    header.transactions_root.encode(&mut buf);
    header.receipts_root.encode(&mut buf);
    header.logs_bloom.encode(&mut buf);
    header.difficulty.encode(&mut buf);
    header.number.encode(&mut buf);
    header.gas_limit.encode(&mut buf);
    header.gas_used.encode(&mut buf);
    header.timestamp.encode(&mut buf);
    header.extra_data.encode(&mut buf);
    if let Some(fee) = header.base_fee_per_gas {
        fee.encode(&mut buf);
    }
    keccak256(buf)
}

/// Seal verification failure.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SealError {
    /// The header's difficulty is zero, which no proof-of-work header can have.
    #[error("header difficulty is zero")]
    ZeroDifficulty,
    /// The header's number is beyond the highest epoch accepted (`MAX_EPOCH`).
    #[error("header is beyond the maximum etchash epoch")]
    EpochOutOfRange,
    /// The recomputed mix hash does not match the header.
    #[error("invalid mix hash: expected {expected}, computed {computed}")]
    MixHashMismatch {
        /// Mix hash in the header.
        expected: B256,
        /// Mix hash computed from the header and nonce.
        computed: B256,
    },
    /// The proof-of-work result exceeds the difficulty target.
    #[error("proof of work result {result} exceeds target {target}")]
    DifficultyNotMet {
        /// Allowed maximum.
        target: U256,
        /// Computed result.
        result: U256,
    },
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::test_vectors::{etc_block_1, etc_block_11700000};
    use alloy_primitives::{b256, B64};

    #[test]
    fn block_1_header_hash_and_seal_hash() {
        let header = etc_block_1();
        assert_eq!(
            header.hash_slow(),
            b256!("0x88e96d4537bea4d9c05d12549907b32561d3bf31f45aae734cdc119f13406cb6")
        );
        // The seal hash leaves out the mix hash and nonce, so it differs from the block hash
        // and does not change when the nonce changes.
        let mut unsealed = header.clone();
        unsealed.nonce = B64::ZERO;
        unsealed.mix_hash = B256::ZERO;
        assert_ne!(seal_hash(&header), header.hash_slow());
        assert_eq!(seal_hash(&header), seal_hash(&unsealed));
        assert_eq!(
            etc_block_11700000().hash_slow(),
            b256!("0x3cdbd6d80f7fd983ac2a6b13230f56c61dc58cef3deeaeaffda36ca5efc6cb31")
        );
    }

    #[test]
    fn target_from_difficulty() {
        // 2^256 / d, rounded down; d <= 1 saturates.
        assert_eq!(difficulty_to_target(U256::ZERO), U256::MAX);
        assert_eq!(difficulty_to_target(U256::from(1)), U256::MAX);
        assert_eq!(difficulty_to_target(U256::from(2)), U256::from(1) << 255);
        assert_eq!(difficulty_to_target(U256::from(131_072)), U256::from(1) << 239);
        assert_eq!(difficulty_to_target(U256::from(16)), U256::from(1) << 252);
        // Not a power of two: the floor, here `2^256 / 3 = 0x5555...5555`.
        assert_eq!(difficulty_to_target(U256::from(3)), U256::MAX / U256::from(3));
        assert_eq!(
            difficulty_to_target(U256::from(1000)),
            U256::from_str_radix(
                "004189374bc6a7ef9db22d0e5604189374bc6a7ef9db22d0e5604189374bc6a7",
                16
            )
            .unwrap()
        );
        assert_eq!(difficulty_to_target(U256::MAX), U256::from(1));
    }

    #[test]
    fn power_of_two_difficulty_accepts_the_exact_boundary() {
        // result * difficulty == 2^256 exactly: valid, and the target of a power-of-two
        // difficulty is that exact boundary.
        let boundary = U256::from(1) << 255;
        assert_eq!(difficulty_to_target(U256::from(2)), boundary);
        assert!(meets_target(boundary, U256::from(2)));
        assert!(meets_target(boundary - U256::from(1), U256::from(2)));
        assert!(!meets_target(boundary + U256::from(1), U256::from(2)));
        // A non-power-of-two difficulty has no exact boundary.
        assert!(meets_target(difficulty_to_target(U256::from(3)), U256::from(3)));
        assert!(!meets_target(difficulty_to_target(U256::from(3)) + U256::from(1), U256::from(3)));
    }

    #[test]
    fn check_seal_orders_the_mix_before_the_target() {
        let header = Header {
            difficulty: U256::from(2),
            mix_hash: B256::repeat_byte(1),
            ..Default::default()
        };
        let boundary: U256 = U256::from(1) << 255;
        let at_target = B256::from(boundary.to_be_bytes::<32>());
        let above = B256::from((boundary + U256::from(1)).to_be_bytes::<32>());
        let mix = header.mix_hash;

        assert_eq!(check_seal(&header, mix, at_target), Ok(()));
        assert_eq!(
            check_seal(&header, mix, above),
            Err(SealError::DifficultyNotMet { target: boundary, result: boundary + U256::from(1) })
        );
        // A wrong mix is reported even when the target is also missed.
        let wrong = B256::repeat_byte(2);
        assert_eq!(
            check_seal(&header, wrong, above),
            Err(SealError::MixHashMismatch { expected: mix, computed: wrong })
        );
    }
}
