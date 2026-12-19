//! Ethereum Classic hardforks: the `EtcHardfork` enum, the activation-block table `EtcForkBlocks`
//! (which builds Reth's `ChainHardforks`, with Ethereum aliases where a fork is identical to an
//! Ethereum one) and the `EtcHardforks` trait for what Reth's chain spec does not model.

use alloy_genesis::{ChainConfig, EthashConfig};
use alloy_primitives::B256;
use reth_ethereum_forks::{
    hardfork, ChainHardforks, EthereumHardfork, EthereumHardforks, ForkCondition,
};

hardfork!(
    /// Ethereum Classic hardforks. Variant names must not collide with [`EthereumHardfork`]
    /// names because [`ChainHardforks`] keys forks by name.
    EtcHardfork {
        /// Die Hard (ECIP-1010): EIP-155 replay protection, EIP-160 EXP repricing and the
        /// difficulty bomb pause. EIP-161 and EIP-170 are *not* part of this fork on ETC (they
        /// arrive with Atlantis).
        DieHard,
        /// Gotham: ECIP-1017 monetary policy and the end of the ECIP-1010 bomb pause.
        Gotham,
        /// ECIP-1041: permanent removal of the difficulty bomb.
        Defuse,
        /// The ECIP-1010 bomb pause and its end (the pause block plus its length): fork blocks of
        /// the fork id only, set from [`crate::EtcParams`], which the rules read instead.
        BombPause,
        /// See [`Self::BombPause`].
        BombContinue,
        /// Atlantis (ECIP-1054): Spurious Dragon (EIP-161, EIP-170) plus Byzantium EIPs.
        Atlantis,
        /// Agharta (ECIP-1056): Constantinople and Petersburg EIPs.
        Agharta,
        /// Phoenix (ECIP-1088): Istanbul EIPs.
        Phoenix,
        /// Thanos (ECIP-1099): Etchash, the ethash epoch length doubles to 60,000 blocks.
        Thanos,
        /// Magneto (ECIP-1103): Berlin EIPs.
        Magneto,
        /// Mystique (ECIP-1104): EIP-3529 and EIP-3541 only, no EIP-1559 and no EIP-3198.
        Mystique,
        /// Spiral (ECIP-1109): EIP-3651, EIP-3855, EIP-3860 and EIP-6049, no EIP-4399 and no
        /// EIP-4895.
        Spiral,
        /// Wasp (ECIP-1132): EIP-1153, EIP-5656, EIP-6780, EIP-7702 and EIP-1559 with the base fee
        /// pinned to zero (ECIP-1131). No `BASEFEE` opcode, blobs, beacon root or BLS precompiles.
        Wasp,
    }
);

/// Default ethash epoch length in blocks.
pub const ETHASH_EPOCH_LENGTH: u64 = 30_000;

/// Etchash (ECIP-1099) epoch length in blocks.
pub const ETCHASH_EPOCH_LENGTH: u64 = 60_000;

/// Activation blocks of every fork on an Ethereum Classic network; `None` means the fork never
/// activates. Stored by fork rather than by EIP because the fork id, the EVM spec selection and
/// the consensus rules all key on the fork.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct EtcForkBlocks {
    /// Homestead (EIP-2, EIP-7).
    pub homestead: Option<u64>,
    /// Gas reprice (ECIP-1015, EIP-150 only).
    pub gas_reprice: Option<u64>,
    /// Die Hard (ECIP-1010 pause, EIP-155, EIP-160).
    pub die_hard: Option<u64>,
    /// Gotham (ECIP-1017, ECIP-1010 continue).
    pub gotham: Option<u64>,
    /// ECIP-1041 bomb removal.
    pub defuse: Option<u64>,
    /// Atlantis (ECIP-1054).
    pub atlantis: Option<u64>,
    /// Agharta (ECIP-1056).
    pub agharta: Option<u64>,
    /// Phoenix (ECIP-1088).
    pub phoenix: Option<u64>,
    /// Thanos (ECIP-1099).
    pub thanos: Option<u64>,
    /// Magneto (ECIP-1103).
    pub magneto: Option<u64>,
    /// Mystique (ECIP-1104).
    pub mystique: Option<u64>,
    /// Spiral (ECIP-1109).
    pub spiral: Option<u64>,
    /// Wasp (ECIP-1132); not scheduled on any public network yet.
    pub wasp: Option<u64>,
}

impl EtcForkBlocks {
    /// Ethereum Classic mainnet (chain id 61).
    pub const fn classic() -> Self {
        Self {
            homestead: Some(1_150_000),
            gas_reprice: Some(2_500_000),
            die_hard: Some(3_000_000),
            gotham: Some(5_000_000),
            defuse: Some(5_900_000),
            atlantis: Some(8_772_000),
            agharta: Some(9_573_000),
            phoenix: Some(10_500_839),
            thanos: Some(11_700_000),
            magneto: Some(13_189_133),
            mystique: Some(14_525_000),
            spiral: Some(19_250_000),
            wasp: None,
        }
    }

    /// Mordor testnet (chain id 63). Everything up to Atlantis is active at genesis; the bomb is
    /// disposed at genesis and ECIP-1010 never applies.
    pub const fn mordor() -> Self {
        Self {
            homestead: Some(0),
            gas_reprice: Some(0),
            die_hard: Some(0),
            gotham: Some(0),
            defuse: Some(0),
            atlantis: Some(0),
            agharta: Some(301_243),
            phoenix: Some(999_983),
            thanos: Some(2_520_000),
            magneto: Some(3_985_893),
            mystique: Some(5_520_000),
            spiral: Some(9_957_000),
            wasp: None,
        }
    }

    /// The genesis `config` of a network with these forks, as the built-in networks write it: the
    /// Ethereum keys of the aliased forks and an empty `ethash`.
    pub fn chain_config(&self, chain_id: u64) -> ChainConfig {
        ChainConfig {
            chain_id,
            homestead_block: self.homestead,
            eip150_block: self.gas_reprice,
            eip155_block: self.die_hard,
            eip158_block: self.atlantis,
            byzantium_block: self.atlantis,
            constantinople_block: self.agharta,
            petersburg_block: self.agharta,
            istanbul_block: self.phoenix,
            berlin_block: self.magneto,
            london_block: self.wasp,
            ethash: Some(EthashConfig {}),
            ..Default::default()
        }
    }

    /// The ECIP-1010 pause block and length: from `pause` (else Die Hard, unless the bomb is
    /// removed by then, as on Mordor) to Gotham; no length without Gotham, 0 when Gotham is not
    /// after it.
    pub fn ecip1010_pause(&self, pause: Option<u64>) -> (Option<u64>, Option<u64>) {
        let pause = pause
            .or_else(|| self.die_hard.filter(|&die_hard| self.defuse.is_none_or(|d| die_hard < d)));
        (pause, pause.zip(self.gotham).map(|(pause, gotham)| gotham.saturating_sub(pause)))
    }

    /// Builds the ordered Reth hardfork list, including the Ethereum aliases. London is aliased at
    /// Wasp, whose header has the base fee field; Paris and the timestamp forks are absent (ETC has
    /// no merge or timestamp forks), and `Dao` because ETC rejected the DAO fork.
    pub fn into_hardforks(self) -> ChainHardforks {
        let mut forks = ChainHardforks::default();
        forks.insert(EthereumHardfork::Frontier, ForkCondition::Block(0));

        let mut insert_eth = |fork: EthereumHardfork, block: Option<u64>| {
            if let Some(block) = block {
                forks.insert(fork, ForkCondition::Block(block));
            }
        };
        insert_eth(EthereumHardfork::Homestead, self.homestead);
        insert_eth(EthereumHardfork::Tangerine, self.gas_reprice);
        // Aliased at Die Hard although ETC enables EIP-161/170 only at Atlantis: Reth's RPC chain
        // config needs `eip155Block` from this fork (`correct_chain_config` fixes `eip158Block`);
        // execution never reads it, `etc_evm::spec` does.
        insert_eth(EthereumHardfork::SpuriousDragon, self.die_hard);
        insert_eth(EthereumHardfork::Byzantium, self.atlantis);
        insert_eth(EthereumHardfork::Constantinople, self.agharta);
        insert_eth(EthereumHardfork::Petersburg, self.agharta);
        insert_eth(EthereumHardfork::Istanbul, self.phoenix);
        insert_eth(EthereumHardfork::Berlin, self.magneto);
        // Reth reads London for the base fee field; its fee rules are `EtcChainSpec`'s.
        insert_eth(EthereumHardfork::London, self.wasp);

        let mut insert_etc = |fork: EtcHardfork, block: Option<u64>| {
            if let Some(block) = block {
                forks.insert(fork, ForkCondition::Block(block));
            }
        };
        insert_etc(EtcHardfork::DieHard, self.die_hard);
        insert_etc(EtcHardfork::Gotham, self.gotham);
        insert_etc(EtcHardfork::Defuse, self.defuse);
        insert_etc(EtcHardfork::Atlantis, self.atlantis);
        insert_etc(EtcHardfork::Agharta, self.agharta);
        insert_etc(EtcHardfork::Phoenix, self.phoenix);
        insert_etc(EtcHardfork::Thanos, self.thanos);
        insert_etc(EtcHardfork::Magneto, self.magneto);
        insert_etc(EtcHardfork::Mystique, self.mystique);
        insert_etc(EtcHardfork::Spiral, self.spiral);
        insert_etc(EtcHardfork::Wasp, self.wasp);

        forks
    }
}

/// Ethereum Classic specific chain queries on top of [`EthereumHardforks`]: every value the ETC
/// consensus, EVM and networking need that Reth's chain spec does not model.
#[auto_impl::auto_impl(&, Arc)]
pub trait EtcHardforks: EthereumHardforks {
    /// Returns the activation condition of an ETC fork, [`ForkCondition::Never`] if unknown.
    fn etc_fork_activation(&self, fork: EtcHardfork) -> ForkCondition;

    /// Network id announced in the `eth` `Status` handshake. It differs from the chain id on
    /// both ETC networks (mainnet 1 / chain 61, Mordor 7 / chain 63).
    fn network_id(&self) -> u64;

    /// ECIP-1017 era length in blocks (5,000,000 on mainnet, 2,000,000 on Mordor).
    fn ecip1017_era_rounds(&self) -> u64;

    /// Lowest difficulty a block may have: 131,072 unless a custom genesis sets
    /// `minimumDifficulty`.
    fn minimum_difficulty(&self) -> u64;

    /// First block at which the ECIP-1010 bomb pause applies, if the network had a bomb.
    fn ecip1010_pause_block(&self) -> Option<u64>;

    /// Number of blocks the ECIP-1010 pause lasts; the bomb resumes delayed by this length.
    fn ecip1010_length(&self) -> Option<u64>;

    /// Canonical hash a header at `number` must have (a pin of the chain spec), if any.
    fn required_block_hash(&self, number: u64) -> Option<B256>;

    /// Every chain pin `(number, hash)`, ascending by number: the blocks `required_block_hash`
    /// answers for.
    fn required_block_pins(&self) -> Vec<(u64, B256)>;

    /// The release checkpoint `(number, hash)` built into the binary for this chain, if any. The
    /// node holds the chain to it like to a pin unless the operator disables it.
    fn release_checkpoint(&self) -> Option<(u64, B256)>;

    /// The ladder of the release checkpoint: ancestors `(number, hash)` of it, ascending by
    /// number, held as required blocks with it. Empty for a chain without a checkpoint.
    fn release_checkpoint_ladder(&self) -> Vec<(u64, B256)> {
        Vec::new()
    }

    /// Convenience method to check if an ETC fork is active at a block.
    fn is_etc_fork_active_at_block(&self, fork: EtcHardfork, block_number: u64) -> bool {
        self.etc_fork_activation(fork).active_at_block(block_number)
    }

    /// Block at which the ECIP-1017 monetary policy activates (Gotham), if scheduled. Blocks
    /// before it are rewarded by the Frontier rules.
    fn ecip1017_block(&self) -> Option<u64> {
        self.etc_fork_activation(EtcHardfork::Gotham).block_number()
    }

    /// Block at which the difficulty bomb is removed (ECIP-1041), if scheduled.
    fn ecip1041_block(&self) -> Option<u64> {
        self.etc_fork_activation(EtcHardfork::Defuse).block_number()
    }

    /// Block at which the ethash epoch length doubles (ECIP-1099), if scheduled.
    fn ecip1099_block(&self) -> Option<u64> {
        self.etc_fork_activation(EtcHardfork::Thanos).block_number()
    }

    /// Ethash epoch length in blocks for `block_number`.
    fn ethash_epoch_length(&self, block_number: u64) -> u64 {
        if self.is_etc_fork_active_at_block(EtcHardfork::Thanos, block_number) {
            ETCHASH_EPOCH_LENGTH
        } else {
            ETHASH_EPOCH_LENGTH
        }
    }

    /// Returns `true` if Wasp (ECIP-1132) is active at `block_number`: the header carries a base
    /// fee pinned to zero (ECIP-1131).
    fn is_wasp_active_at_block(&self, block_number: u64) -> bool {
        self.is_etc_fork_active_at_block(EtcHardfork::Wasp, block_number)
    }

    /// Returns `true` if EIP-100 (uncle-aware difficulty adjustment) applies to `block_number`.
    fn is_eip100_active_at_block(&self, block_number: u64) -> bool {
        self.is_etc_fork_active_at_block(EtcHardfork::Atlantis, block_number)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use reth_ethereum_forks::Hardfork;

    #[test]
    fn etc_names_do_not_collide_with_ethereum_names() {
        for etc in EtcHardfork::VARIANTS {
            for eth in EthereumHardfork::VARIANTS {
                assert_ne!(Hardfork::name(etc), Hardfork::name(eth));
            }
        }
    }

    #[test]
    fn classic_hardforks_are_ordered_and_aliased() {
        let forks = EtcForkBlocks::classic().into_hardforks();
        let mut last = 0;
        for (_, cond) in forks.forks_iter() {
            let ForkCondition::Block(block) = cond else { panic!("ETC forks are block based") };
            assert!(block >= last);
            last = block;
        }
        assert_eq!(forks.fork(EthereumHardfork::Byzantium), ForkCondition::Block(8_772_000));
        assert_eq!(forks.fork(EthereumHardfork::SpuriousDragon), ForkCondition::Block(3_000_000));
        assert_eq!(forks.fork(EthereumHardfork::Berlin), ForkCondition::Block(13_189_133));
        assert_eq!(forks.fork(EthereumHardfork::London), ForkCondition::Never);
        assert_eq!(forks.fork(EthereumHardfork::Paris), ForkCondition::Never);
        assert_eq!(forks.fork(EthereumHardfork::Shanghai), ForkCondition::Never);
        assert_eq!(forks.fork(EthereumHardfork::Dao), ForkCondition::Never);
        assert_eq!(forks.fork(EtcHardfork::Spiral), ForkCondition::Block(19_250_000));
        assert_eq!(forks.fork(EtcHardfork::Wasp), ForkCondition::Never);
    }

    #[test]
    fn wasp_aliases_london_at_its_block() {
        let blocks = EtcForkBlocks { wasp: Some(25_000_000), ..EtcForkBlocks::classic() };
        let forks = blocks.into_hardforks();
        assert_eq!(forks.fork(EtcHardfork::Wasp), ForkCondition::Block(25_000_000));
        assert_eq!(forks.fork(EthereumHardfork::London), ForkCondition::Block(25_000_000));
        assert_eq!(blocks.chain_config(61).london_block, Some(25_000_000));
        let last = forks.forks_iter().last().map(|(_, condition)| condition);
        assert_eq!(last, Some(ForkCondition::Block(25_000_000)));
    }

    #[test]
    fn the_ecip1010_pause_runs_from_die_hard_to_gotham() {
        let blocks = |die_hard, gotham, defuse| EtcForkBlocks {
            die_hard,
            gotham,
            defuse,
            ..Default::default()
        };
        assert_eq!(blocks(Some(30), Some(50), None).ecip1010_pause(None), (Some(30), Some(20)));
        assert_eq!(blocks(Some(30), Some(50), None).ecip1010_pause(Some(40)), (Some(40), Some(10)));
        // Without Gotham the pause never ends; with Gotham at or before Die Hard there is none.
        assert_eq!(blocks(Some(30), None, None).ecip1010_pause(None), (Some(30), None));
        assert_eq!(blocks(Some(30), Some(30), None).ecip1010_pause(None), (Some(30), Some(0)));
        assert_eq!(blocks(Some(30), Some(10), None).ecip1010_pause(None), (Some(30), Some(0)));
        // A bomb removed by Die Hard, as on Mordor, is never paused.
        assert_eq!(blocks(Some(0), Some(0), Some(0)).ecip1010_pause(None), (None, None));
    }

    #[test]
    fn mordor_activates_everything_up_to_atlantis_at_genesis() {
        let forks = EtcForkBlocks::mordor().into_hardforks();
        assert_eq!(forks.fork(EthereumHardfork::Byzantium), ForkCondition::Block(0));
        assert_eq!(forks.fork(EtcHardfork::Defuse), ForkCondition::Block(0));
        assert_eq!(forks.fork(EtcHardfork::Agharta), ForkCondition::Block(301_243));
    }
}
