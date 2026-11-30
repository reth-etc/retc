//! ECIP-1017 monetary policy (<https://ecips.ethereumclassic.org/ECIPs/ecip-1017>): block and
//! uncle rewards as pure functions. [`reward_era`] picks the era (0 until ECIP-1017 activates,
//! counted from block 1). ECIP-1039 says where the rewards are rounded.

use alloy_primitives::U256;

/// Base block reward, 5 ETC in wei.
pub const BASE_BLOCK_REWARD: u128 = 5_000_000_000_000_000_000;

/// ECIP-1017 disinflation rate numerator.
pub const DISINFLATION_RATE_QUOTIENT: u64 = 4;

/// ECIP-1017 disinflation rate denominator.
pub const DISINFLATION_RATE_DIVISOR: u64 = 5;

/// Rewards credited after executing a block.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BlockRewards {
    /// Reward of the block's beneficiary, including the uncle inclusion bonus.
    pub miner: U256,
    /// Reward of each uncle's beneficiary, in uncle order.
    pub uncles: Vec<U256>,
}

/// Zero-indexed era of `block_number` for an era length of `era_rounds` blocks. An era length of
/// 1 gives the block number itself, as the reference computes it (`era_rounds` is never zero).
pub const fn block_era(block_number: u64, era_rounds: u64) -> u64 {
    if block_number == 0 {
        0
    } else if era_rounds == 1 {
        block_number
    } else {
        (block_number - 1) / era_rounds
    }
}

/// Era whose formulas reward `block_number`: 0 until ECIP-1017 activates at `ecip1017_block`
/// (`None` means never), the zero-indexed era of the block from then on.
pub const fn reward_era(block_number: u64, era_rounds: u64, ecip1017_block: Option<u64>) -> u64 {
    match ecip1017_block {
        Some(activation) if activation <= block_number => block_era(block_number, era_rounds),
        _ => 0,
    }
}

/// Winner reward of `era`, `5 ETC * 4^era / 5^era` in 256-bit arithmetic that wraps like the
/// reference: the power of 4 and the product wrap from era 97, so the reward is not the
/// mathematical value there (zero from era 119).
pub fn winner_reward_by_era(era: u64) -> U256 {
    let base = U256::from(BASE_BLOCK_REWARD);
    if era == 0 {
        return base;
    }
    let exponent = U256::from(era);
    let quotient = U256::from(DISINFLATION_RATE_QUOTIENT).wrapping_pow(exponent);
    let divisor = U256::from(DISINFLATION_RATE_DIVISOR).wrapping_pow(exponent);
    // An odd base never wraps to zero, so the divisor is never zero.
    base.wrapping_mul(quotient) / divisor
}

/// Bonus the winner receives for each included uncle: a 32nd of the era's winner reward.
pub fn uncle_inclusion_bonus(era: u64) -> U256 {
    winner_reward_by_era(era) / U256::from(32)
}

/// Reward of an uncle's miner: `(uncle_number + 8 - block_number) * 5 ETC / 8` in era 0, a flat
/// `winner_reward / 32` from era 1. A block executes before consensus checks its uncles, so any
/// depth and any count reach here; a deeper uncle wraps in 256 bits like the reference.
pub fn uncle_reward(era: u64, block_number: u64, uncle_number: u64) -> U256 {
    if era == 0 {
        U256::from(uncle_number)
            .wrapping_add(U256::from(8))
            .wrapping_sub(U256::from(block_number))
            .wrapping_mul(U256::from(BASE_BLOCK_REWARD))
            / U256::from(8)
    } else {
        uncle_inclusion_bonus(era)
    }
}

/// Computes the rewards of block `block_number` in `era` (see [`reward_era`]) with the given
/// uncle numbers.
pub fn block_rewards(
    block_number: u64,
    era: u64,
    uncle_numbers: impl IntoIterator<Item = u64>,
) -> BlockRewards {
    let uncles: Vec<U256> =
        uncle_numbers.into_iter().map(|uncle| uncle_reward(era, block_number, uncle)).collect();
    let miner = winner_reward_by_era(era)
        .wrapping_add(uncle_inclusion_bonus(era).wrapping_mul(U256::from(uncles.len() as u64)));
    BlockRewards { miner, uncles }
}

#[cfg(test)]
mod tests {
    use super::*;

    const ERA_ROUNDS: u64 = 5_000_000;
    const ETC: u128 = 1_000_000_000_000_000_000;

    #[test]
    fn eras_match_the_reference_vectors() {
        // Eras with the mainnet era length.
        for (block, era) in [
            (0, 0),
            (1, 0),
            (1_914_999, 0),
            (1_915_000, 0),
            (4_999_999, 0),
            (5_000_000, 0),
            (5_000_001, 1),
            (9_999_999, 1),
            (10_000_000, 1),
            (10_000_001, 2),
            (14_999_999, 2),
            (15_000_000, 2),
            (15_000_001, 3),
            (100_000_001, 20),
            (123_456_789, 24),
        ] {
            assert_eq!(block_era(block, ERA_ROUNDS), era, "block {block}");
        }
        // Eras with an era length of 2.
        for (block, era) in [
            (0, 0),
            (1, 0),
            (2, 0),
            (3, 1),
            (4, 1),
            (5, 2),
            (6, 2),
            (7, 3),
            (8, 3),
            (9, 4),
            (12, 5),
        ] {
            assert_eq!(block_era(block, 2), era, "block {block}");
        }
        // An era length of 1 gives the block number, as the reference computes it.
        for block in [0, 1, 2, 3, 1_000, (1 << 63) + 1, u64::MAX] {
            assert_eq!(block_era(block, 1), block, "block {block}");
        }
        // More values printed by the reference.
        for (block, rounds, era) in [
            (5, 5, 0),
            (6, 5, 1),
            (10, 5, 1),
            (11, 5, 2),
            (u64::MAX, 2, (1 << 63) - 1),
            (u64::MAX, u64::MAX, 0),
            (5_000_001, 5_000_000, 1),
        ] {
            assert_eq!(block_era(block, rounds), era, "block {block}, rounds {rounds}");
        }
        // Mordor eras are 2,000,000 blocks long.
        assert_eq!(block_era(2_000_000, 2_000_000), 0);
        assert_eq!(block_era(2_000_001, 2_000_000), 1);
    }

    #[test]
    fn reward_era_is_zero_until_ecip1017_activates() {
        // Mainnet and Mordor: the activation falls on an era boundary.
        assert_eq!(reward_era(5_000_000, ERA_ROUNDS, Some(5_000_000)), 0);
        assert_eq!(reward_era(5_000_001, ERA_ROUNDS, Some(5_000_000)), 1);
        assert_eq!(reward_era(1, 2_000_000, Some(0)), 0);
        assert_eq!(reward_era(2_000_001, 2_000_000, Some(0)), 1);
        // A late activation pays the Frontier reward through the first era boundary and then
        // the era counted from block 1.
        assert_eq!(reward_era(5_000_001, ERA_ROUNDS, Some(7_000_000)), 0);
        assert_eq!(reward_era(6_999_999, ERA_ROUNDS, Some(7_000_000)), 0);
        assert_eq!(reward_era(7_000_000, ERA_ROUNDS, Some(7_000_000)), 1);
        assert_eq!(reward_era(10_000_001, ERA_ROUNDS, Some(7_000_000)), 2);
        // Without ECIP-1017 the Frontier reward never decays.
        assert_eq!(reward_era(123_456_789, ERA_ROUNDS, None), 0);
    }

    #[test]
    fn winner_rewards_match_the_reference_vectors() {
        // The winner reward at era boundaries.
        for (block, reward) in [
            (0, 5 * ETC),
            (1, 5 * ETC),
            (4_999_999, 5 * ETC),
            (5_000_000, 5 * ETC),
            (5_000_001, 4 * ETC),
            (9_999_999, 4 * ETC),
            (10_000_000, 4 * ETC),
            (10_000_001, 3_200_000_000_000_000_000),
            (14_999_999, 3_200_000_000_000_000_000),
            (15_000_000, 3_200_000_000_000_000_000),
            (15_000_001, 2_560_000_000_000_000_000),
        ] {
            assert_eq!(
                winner_reward_by_era(block_era(block, ERA_ROUNDS)),
                U256::from(reward),
                "block {block}"
            );
        }
        // Era 4 of the era-length-2 test chain: 5 * (4/5)^4 = 2.048 ETC.
        assert_eq!(winner_reward_by_era(4), U256::from(2_048_000_000_000_000_000u128));
    }

    #[test]
    fn winner_rewards_of_deep_eras_wrap_like_the_reference() {
        // Winner, uncle and two-uncle inclusion rewards printed by the reference: `5e18 * 4^era`
        // wraps in 256 bits from era 97, so these differ from `5e18 * 4^era / 5^era`.
        for (era, winner, uncle, two_uncles) in [
            (0u64, 5 * ETC, 4_375_000_000_000_000_000u128, 312_500_000_000_000_000u128),
            (1, 4 * ETC, 125_000_000_000_000_000, 250_000_000_000_000_000),
            (2, 3_200_000_000_000_000_000, 100_000_000_000_000_000, 200_000_000_000_000_000),
            (95, 3_108_270_227, 97_133_444, 194_266_888),
            (96, 2_486_616_182, 77_706_755, 155_413_510),
            (97, 154_494_052, 4_827_939, 9_655_878),
            (98, 123_595_242, 3_862_351, 7_724_702),
            (99, 25_484_238, 796_382, 1_592_764),
            (100, 5_708_999, 178_406, 356_812),
            (105, 1_285, 40, 80),
            (110, 0, 0, 0),
            (115, 2, 0, 0),
            (116, 2, 0, 0),
            (117, 16, 0, 0),
            (118, 1, 0, 0),
            (119, 0, 0, 0),
            (127, 0, 0, 0),
            (128, 0, 0, 0),
            (192, 0, 0, 0),
            (193, 0, 0, 0),
            (1_000, 0, 0, 0),
            (1 << 40, 0, 0, 0),
            (u64::MAX, 0, 0, 0),
        ] {
            assert_eq!(winner_reward_by_era(era), U256::from(winner), "winner, era {era}");
            // Block 1000 with an uncle at 999, so era 0 pays the depth-1 Frontier reward.
            assert_eq!(uncle_reward(era, 1_000, 999), U256::from(uncle), "uncle, era {era}");
            let miner = block_rewards(1_000, era, [999, 999]).miner;
            let expected = U256::from(winner) + U256::from(two_uncles);
            assert_eq!(miner, expected, "winner with two uncles, era {era}");
        }
    }

    #[test]
    fn deep_uncles_wrap_in_era_zero_like_the_reference() {
        // The reference's era 0 uncle formula for uncle 50 in block 100 wraps `50 + 8 - 100`.
        let expected = U256::from_str_radix(
            "14474011154664524427946373126085988481658748083205070504905948000989141204992",
            10,
        )
        .unwrap();
        assert_eq!(uncle_reward(0, 100, 50), expected);
    }

    #[test]
    fn uncles_consensus_rejects_after_execution_are_paid_without_a_panic() {
        // Depth 9, an uncle above its block and three uncles: post-execution rejects the block.
        for era in [0, 1, 200] {
            let rewards = block_rewards(100, era, [91, 150, u64::MAX]);
            assert_eq!(rewards.uncles.len(), 3);
            let bonus = uncle_inclusion_bonus(era).wrapping_mul(U256::from(3));
            assert_eq!(rewards.miner, winner_reward_by_era(era).wrapping_add(bonus));
        }
        assert_eq!(uncle_reward(0, 100, 150), U256::from(58 * 5 * ETC / 8));
        assert_eq!(block_rewards(u64::MAX, 0, [0, u64::MAX]).uncles.len(), 2);
    }

    #[test]
    fn uncle_rewards_match_the_reference_vectors() {
        // Era 0: (uncle + 8 - block) / 8 of 5 ETC, as in the Frontier rules.
        assert_eq!(
            uncle_reward(0, 2_534_999, 2_534_998),
            U256::from(4_375_000_000_000_000_000u128)
        );
        assert_eq!(uncle_reward(0, 100, 94), U256::from(2 * 5 * ETC / 8));
        // Era 1 and later: a flat 1/32 of the era's winner reward.
        for (block, uncle_depth) in
            [(5_000_001, 1), (9_999_999, 6), (10_000_001, 2), (15_000_001, 1)]
        {
            let era = block_era(block, ERA_ROUNDS);
            assert_eq!(
                uncle_reward(era, block, block - uncle_depth),
                winner_reward_by_era(era) / U256::from(32),
                "block {block}"
            );
        }
        assert_eq!(uncle_reward(1, 5_000_001, 5_000_000), U256::from(125_000_000_000_000_000u128));
    }

    #[test]
    fn inclusion_bonus_matches_the_reference_vectors() {
        // The inclusion bonus per uncle at era boundaries.
        for (block, bonus) in [
            (0, 5 * ETC / 32),
            (4_999_999, 5 * ETC / 32),
            (5_000_000, 5 * ETC / 32),
            (5_000_001, 4 * ETC / 32),
            (10_000_000, 4 * ETC / 32),
            (10_000_001, 3_200_000_000_000_000_000 / 32),
            (15_000_001, 2_560_000_000_000_000_000 / 32),
        ] {
            let era = block_era(block, ERA_ROUNDS);
            assert_eq!(uncle_inclusion_bonus(era), U256::from(bonus), "block {block}");
            let rewards =
                block_rewards(block, era, [block.saturating_sub(1), block.saturating_sub(2)]);
            assert_eq!(rewards.miner, winner_reward_by_era(era) + U256::from(2 * bonus));
            assert_eq!(rewards.uncles.len(), 2);
        }
        assert_eq!(uncle_inclusion_bonus(0), U256::from(156_250_000_000_000_000u128));
    }

    #[test]
    fn block_rewards_without_uncles() {
        let rewards = block_rewards(1, 0, []);
        assert_eq!(rewards.miner, U256::from(5 * ETC));
        assert!(rewards.uncles.is_empty());
        let rewards = block_rewards(7_000_000, 1, [6_999_999]);
        assert_eq!(rewards.miner, U256::from(4 * ETC + 4 * ETC / 32));
        assert_eq!(rewards.uncles, vec![U256::from(4 * ETC / 32)]);
    }
}
