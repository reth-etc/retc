//! Ethereum Classic difficulty adjustment from the parent header and the child's timestamp: the
//! Frontier, Homestead (EIP-2) and Atlantis (EIP-100) steps, the chain's minimum, and the bomb
//! with its ECIP-1010 pause and ECIP-1041 removal.

use alloy_consensus::{Header, EMPTY_OMMER_ROOT_HASH};
use alloy_primitives::U256;
use crate::{EtcHardfork, EtcHardforks};
use reth_chainspec::EthereumHardfork;

/// Minimum difficulty of any block on Classic mainnet, Mordor and a genesis without
/// `minimumDifficulty`.
pub const DEFAULT_MINIMUM_DIFFICULTY: u64 = 131_072;


/// Divisor of the parent difficulty for one adjustment step.
pub const DIFFICULTY_BOUND_DIVISOR: u64 = 2048;

/// Frontier block time threshold in seconds.
pub const DURATION_LIMIT: u64 = 13;

/// Number of blocks per difficulty bomb period.
pub const EXP_DIFF_PERIOD: u64 = 100_000;

/// Activation blocks and the floor that drive the difficulty formula of one network.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DifficultyParams {
    /// Homestead (EIP-2) block.
    pub homestead_block: Option<u64>,
    /// EIP-100 block (Atlantis on ETC).
    pub eip100_block: Option<u64>,
    /// ECIP-1010 pause block.
    pub ecip1010_pause_block: Option<u64>,
    /// ECIP-1010 continue block (pause block plus pause length).
    pub ecip1010_continue_block: Option<u64>,
    /// ECIP-1041 bomb removal block.
    pub ecip1041_block: Option<u64>,
    /// Lowest difficulty a block may have.
    pub minimum_difficulty: U256,
}

impl Default for DifficultyParams {
    // A derived default would give a floor of zero.
    fn default() -> Self {
        Self {
            homestead_block: None,
            eip100_block: None,
            ecip1010_pause_block: None,
            ecip1010_continue_block: None,
            ecip1041_block: None,
            minimum_difficulty: U256::from(DEFAULT_MINIMUM_DIFFICULTY),
        }
    }
}

impl DifficultyParams {
    /// Reads the parameters from a chain spec.
    pub fn from_chain_spec<C: EtcHardforks>(spec: &C) -> Self {
        let pause = spec.ecip1010_pause_block();
        Self {
            homestead_block: spec
                .ethereum_fork_activation(EthereumHardfork::Homestead)
                .block_number(),
            eip100_block: spec.etc_fork_activation(EtcHardfork::Atlantis).block_number(),
            ecip1010_pause_block: pause,
            ecip1010_continue_block: pause.zip(spec.ecip1010_length()).map(|(p, l)| p + l),
            ecip1041_block: spec.ecip1041_block(),
            minimum_difficulty: U256::from(spec.minimum_difficulty()),
        }
    }

    const fn active(block: Option<u64>, number: u64) -> bool {
        matches!(block, Some(b) if number >= b)
    }
}

/// Computes the difficulty of the block following `parent` with the given timestamp.
pub fn calculate_difficulty(params: &DifficultyParams, parent: &Header, timestamp: u64) -> U256 {
    let next = parent.number + 1;
    let parent_diff = parent.difficulty;
    let step = parent_diff / U256::from(DIFFICULTY_BOUND_DIVISOR);
    let dt = timestamp.saturating_sub(parent.timestamp);

    let sigma: i64 = if DifficultyParams::active(params.eip100_block, next) {
        let y = if parent.ommers_hash == EMPTY_OMMER_ROOT_HASH { 1 } else { 2 };
        (y - i64::try_from(dt / 9).unwrap_or(i64::MAX)).max(-99)
    } else if DifficultyParams::active(params.homestead_block, next) {
        (1 - i64::try_from(dt / 10).unwrap_or(i64::MAX)).max(-99)
    } else if dt < DURATION_LIMIT {
        1
    } else {
        -1
    };

    let adjusted = if sigma >= 0 {
        parent_diff + step * U256::from(sigma.unsigned_abs())
    } else {
        parent_diff.saturating_sub(step * U256::from(sigma.unsigned_abs()))
    };
    let mut difficulty = adjusted.max(params.minimum_difficulty);

    if DifficultyParams::active(params.ecip1041_block, next) {
        return difficulty;
    }

    // ECIP-1010: the bomb reference is frozen at the pause block and, once the pause ends,
    // shifted back by the pause length.
    let reference = match params.ecip1010_pause_block {
        Some(pause) if next >= pause => {
            let resume = params.ecip1010_continue_block.unwrap_or(u64::MAX);
            if next < resume {
                pause
            } else {
                next - (resume - pause)
            }
        }
        _ => next,
    };
    let period = reference / EXP_DIFF_PERIOD;
    if period > 1 {
        difficulty += U256::from(1u8) << (period - 2);
    }
    difficulty
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_primitives::B256;

    /// Difficulty bomb component for a block.
    fn bomb(params: &DifficultyParams, next: u64) -> U256 {
        let parent = Header {
            number: next - 1,
            difficulty: U256::from(DEFAULT_MINIMUM_DIFFICULTY),
            ..Default::default()
        };
        // A block time of 13 seconds leaves the Homestead and EIP-100 adjustment at zero and
        // makes the Frontier step negative, which the minimum difficulty absorbs, so the bomb is
        // the only remaining term.
        let minimum = U256::from(DEFAULT_MINIMUM_DIFFICULTY);
        calculate_difficulty(params, &parent, DURATION_LIMIT) - minimum
    }

    fn classic() -> DifficultyParams {
        DifficultyParams::from_chain_spec(&*crate::CLASSIC)
    }

    fn mordor() -> DifficultyParams {
        DifficultyParams::from_chain_spec(&*crate::MORDOR)
    }

    fn parent(number: u64, timestamp: u64, difficulty: u64) -> Header {
        Header {
            number,
            timestamp,
            difficulty: U256::from(difficulty),
            ommers_hash: EMPTY_OMMER_ROOT_HASH,
            ..Default::default()
        }
    }

    fn diff(params: &DifficultyParams, number: u64, ts: u64, d: u64, child_ts: u64) -> U256 {
        calculate_difficulty(params, &parent(number, ts, d), child_ts)
    }

    /// `(current block, parent difficulty, parent timestamp, current timestamp, expected)` from
    /// ethereum/tests `DifficultyTests/dfFrontier/difficultyFrontier.json`, restricted to blocks
    /// below Homestead, where ETC and Ethereum rules coincide.
    const FRONTIER_VECTORS: &[(u64, u64, u64, u64, u64)] = &[
        (0x0f4240, 0x7076d40121a11b7b, 0x64b72c737, 0x64b72c757, 0x7068c526a17ce858),
        (0x0493e0, 0x6c70485b0a7a562d, 0x1aff798aa, 0x1aff798bc, 0x6c62ba51ff1906e5),
        (0x0f4240, 0x420bc9f963d89a1b, 0x551b92ad2, 0x551b92aec, 0x4203888024ac2008),
        (0x0493e0, 0x6e0b90e27bef92c6, 0x54de60d84, 0x54de60da8, 0x6dfdcf705fa014d6),
        (0x10c8e0, 0x673ac3b695e58185, 0x7197d1880, 0x7197d1886, 0x6747ab0f0cb84035),
        (0x0493e0, 0x685cc839b2001310, 0x32b393e25, 0x32b393e3b, 0x684fbca0aac9d310),
        (0x0493e0, 0x7bee3ac242c9c296, 0x1f85bcdc2, 0x1f85bcdd8, 0x7bdebcfaea816960),
        (0x0aae60, 0x313adb48f149d0f6, 0x79b384a3f, 0x79b384a4b, 0x314102a45a67fa50),
        (0x0dbba0, 0x7ccea8dd8a48c8ba, 0x487ee7b01, 0x487ee7b2b, 0x7cbf0f086e978021),
        (0x0493e0, 0x1b92918939c094a5, 0x3c4dd2fd3, 0x3c4dd2feb, 0x1b8f1f3708995c95),
    ];

    /// Same source, `dfHomestead/difficultyHomestead.json`, blocks in `[1_150_000, 3_000_000)`.
    const HOMESTEAD_VECTORS: &[(u64, u64, u64, u64, u64)] = &[
        (0x2932e0, 0x7a51d83f6ee4c151, 0x19a78303f, 0x19a783065, 0x7a3343c961090821),
        (0x2191c0, 0x6e1a2e69ebdafa82, 0x3b50fdc92, 0x3b50fdc9a, 0x6e27f1afb92875e1),
        (0x1e8480, 0x29381146b5729723, 0x42d57b00b, 0x42d57b021, 0x2932ea448c9fe8d1),
        (0x27ac40, 0x316ed14065dc63b4, 0x25a2c9c16, 0x25a2c9c42, 0x315c47b1eeb63110),
        (0x1cfde0, 0x6ed531a225a73c7f, 0x19fef959d, 0x19fef95bb, 0x6eb97c55bd1fd2b1),
        (0x124f80, 0x2ae502b51b8a9a31, 0x666212fe, 0x66621300, 0x2aea5f55722e0f84),
        (0x249f00, 0x0984708ae5b69918, 0x3769304b7, 0x3769304cf, 0x09833ffcd499e245),
        (0x2191c0, 0x0e22834af5817cec, 0x6176636dd, 0x617663707, 0x0e1d3659b9756c5f),
        (0x2625a0, 0x0c58dc4d74059f7e, 0x4eeecbc9c, 0x4eeecbcc4, 0x0c543afad77a1d65),
        (0x1cfde0, 0x4a72e4c239ab16b9, 0x1d695e798, 0x1d695e79a, 0x4a7c331ed1f44c1b),
    ];

    #[test]
    fn ethereum_test_vectors_before_die_hard() {
        let classic = classic();
        for &(number, parent_diff, parent_ts, ts, expected) in
            FRONTIER_VECTORS.iter().chain(HOMESTEAD_VECTORS)
        {
            assert_eq!(
                diff(&classic, number - 1, parent_ts, parent_diff, ts),
                U256::from(expected),
                "block {number:#x}"
            );
        }
    }

    #[test]
    fn frontier_rules() {
        let classic = classic();
        // Block 101: no bomb yet (period 1).
        assert_eq!(diff(&classic, 100, 1000, 1_000_000, 1010), U256::from(1_000_488u64));
        assert_eq!(diff(&classic, 100, 1000, 1_000_000, 1013), U256::from(999_512u64));
        // Block 200,001: period 2, bomb 2^0.
        assert_eq!(diff(&classic, 200_000, 1000, 1_000_000, 1010), U256::from(1_000_489u64));
    }

    #[test]
    fn homestead_rules() {
        let classic = classic();
        // Block 1,200,001: period 12, bomb 2^10.
        assert_eq!(
            diff(&classic, 1_200_000, 1000, 1_000_000, 1005),
            U256::from(1_000_488u64 + 1024)
        );
        assert_eq!(diff(&classic, 1_200_000, 1000, 1_000_000, 1030), U256::from(999_024u64 + 1024));
        // Clamped to the minimum before the bomb is added.
        assert_eq!(
            diff(&classic, 1_200_000, 1000, DEFAULT_MINIMUM_DIFFICULTY, 2000),
            U256::from(DEFAULT_MINIMUM_DIFFICULTY + 1024)
        );
        // Sigma is capped at -99.
        let base = U256::from(10_000_000u64) - U256::from(10_000_000u64 / 2048 * 99);
        assert_eq!(diff(&classic, 1_200_000, 1000, 10_000_000, 2000), base + U256::from(1024));
    }

    #[test]
    fn ecip1010_pauses_and_delays_the_bomb() {
        let classic = classic();
        // Period 30 frozen from Die Hard to Gotham.
        assert_eq!(bomb(&classic, 3_000_000), U256::from(1u64) << 28);
        assert_eq!(bomb(&classic, 4_000_000), U256::from(1u64) << 28);
        assert_eq!(bomb(&classic, 4_999_999), U256::from(1u64) << 28);
        // Gotham resumes with a 20-period delay: 5,000,000 - 2,000,000 = period 30.
        assert_eq!(bomb(&classic, 5_000_000), U256::from(1u64) << 28);
        assert_eq!(bomb(&classic, 5_100_000), U256::from(1u64) << 29);
        assert_eq!(bomb(&classic, 5_899_999), U256::from(1u64) << 36);
        // Just before the pause the bomb was 2^(29 - 2).
        assert_eq!(bomb(&classic, 2_999_999), U256::from(1u64) << 27);
        // Pre-bomb blocks and the first period.
        assert_eq!(bomb(&classic, 100_000), U256::ZERO);
        assert_eq!(bomb(&classic, 300_000), U256::from(2u64));
        assert_eq!(bomb(&classic, 400_000), U256::from(4u64));
    }

    #[test]
    fn ecip1041_removes_the_bomb() {
        let classic = classic();
        assert!(bomb(&classic, 5_899_999) > U256::ZERO);
        assert_eq!(bomb(&classic, 5_900_000), U256::ZERO);
        assert_eq!(bomb(&classic, 100_000_000), U256::ZERO);
        assert_eq!(diff(&classic, 5_900_000, 1000, 10_000_000, 1015), U256::from(10_000_000u64));
    }

    #[test]
    fn mordor_never_has_a_bomb() {
        let mordor = mordor();
        assert_eq!(bomb(&mordor, 1), U256::ZERO);
        assert_eq!(bomb(&mordor, 50_000_000), U256::ZERO);
    }

    #[test]
    fn eip100_uses_uncles_and_nine_second_steps() {
        let classic = classic();
        let no_uncles = parent(8_772_000, 1000, 10_000_000);
        let with_uncles = Header { ommers_hash: B256::repeat_byte(0xaa), ..no_uncles.clone() };
        let step = 10_000_000u64 / 2048;
        assert_eq!(calculate_difficulty(&classic, &no_uncles, 1005), U256::from(10_000_000 + step));
        assert_eq!(calculate_difficulty(&classic, &no_uncles, 1020), U256::from(10_000_000 - step));
        assert_eq!(
            calculate_difficulty(&classic, &with_uncles, 1005),
            U256::from(10_000_000 + 2 * step)
        );
        assert_eq!(
            calculate_difficulty(&classic, &with_uncles, 1015),
            U256::from(10_000_000 + step)
        );
        assert_eq!(
            calculate_difficulty(&classic, &with_uncles, 1030),
            U256::from(10_000_000 - step)
        );
        assert_eq!(
            calculate_difficulty(&classic, &no_uncles, 2000),
            U256::from(10_000_000 - step * 99)
        );
        // Mordor applies EIP-100 from genesis and has no bomb at all.
        assert_eq!(diff(&mordor(), 1, 1000, 10_000_000, 1005), U256::from(10_000_000 + step));
    }

    #[test]
    fn minimum_difficulty_is_enforced() {
        let mordor = mordor();
        assert_eq!(
            diff(&mordor, 100, 1000, DEFAULT_MINIMUM_DIFFICULTY, 5000),
            U256::from(DEFAULT_MINIMUM_DIFFICULTY)
        );
        assert_eq!(diff(&mordor, 100, 1000, 1, 1001), U256::from(DEFAULT_MINIMUM_DIFFICULTY));
    }

    #[test]
    fn params_from_chain_spec() {
        // The difficulty parameters of Classic mainnet and Mordor.
        assert_eq!(
            classic(),
            DifficultyParams {
                homestead_block: Some(1_150_000),
                eip100_block: Some(8_772_000),
                ecip1010_pause_block: Some(3_000_000),
                ecip1010_continue_block: Some(5_000_000),
                ecip1041_block: Some(5_900_000),
                minimum_difficulty: U256::from(131_072u64),
            }
        );
        assert_eq!(
            mordor(),
            DifficultyParams {
                homestead_block: Some(0),
                eip100_block: Some(0),
                ecip1010_pause_block: None,
                ecip1010_continue_block: None,
                ecip1041_block: Some(0),
                minimum_difficulty: U256::from(131_072u64),
            }
        );
    }

    #[test]
    fn default_params_floor_is_131072() {
        let params = DifficultyParams::default();
        assert_eq!(params.minimum_difficulty, U256::from(131_072u64));
        assert_eq!(diff(&params, 100, 1000, 1, 1001), U256::from(131_072u64));
    }

    #[test]
    fn late_block_at_a_custom_floor_stays_at_the_floor() {
        // Below 2,048 the step is zero, so the difficulty never leaves the floor.
        let params = DifficultyParams { minimum_difficulty: U256::from(16u8), ..mordor() };
        assert_eq!(diff(&params, 100, 1000, 16, 2000), U256::from(16u8));
        assert_eq!(diff(&params, 100, 1000, 16, 1001), U256::from(16u8));
    }
}
