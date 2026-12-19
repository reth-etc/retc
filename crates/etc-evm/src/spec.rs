//! Mapping of Ethereum Classic forks onto evm2 specs: forks that bundle the EIPs of an Ethereum
//! fork map to its base spec; the partial forks ([`DIE_HARD`], [`MYSTIQUE`], [`SPIRAL`], [`WASP`])
//! are a base spec plus runtime [`EvmFeatures`] edits, because evm2 has one opcode table and
//! `Version` per Ethereum fork and none matches them. [`etc_spec_at_block`] picks the spec.

use etc_chainspec::{EtcHardfork, EtcHardforks};
use evm2::{version::GasId, EvmFeatures, SpecId, Version};

/// EIP-3529 `SSTORE_CLEARS_SCHEDULE`: `ACCESS_LIST_STORAGE_KEY_COST + COLD_SLOAD_COST`.
const EIP3529_SSTORE_CLEARS_SCHEDULE: u32 = 4800;

/// EIP-3529 maximum refund quotient.
const EIP3529_MAX_REFUND_QUOTIENT: u32 = 5;

/// Die Hard: EIP-155 and EIP-160 without EIP-161 state clearing and the EIP-170 code size limit,
/// until Atlantis activates both with the Byzantium set.
pub const DIE_HARD: EtcEvmSpec = EtcEvmSpec {
    base: SpecId::SPURIOUS_DRAGON,
    remove: &[EvmFeatures::EIP161, EvmFeatures::CODE_SIZE_CHECK],
    add: &[],
    eip3529_refunds: false,
};

/// Mystique: Berlin plus EIP-3529 and EIP-3541, without the fee market and the `BASEFEE` opcode.
pub const MYSTIQUE: EtcEvmSpec = EtcEvmSpec {
    base: SpecId::BERLIN,
    remove: &[],
    add: &[EvmFeatures::EIP3529, EvmFeatures::EIP3541],
    eip3529_refunds: true,
};

/// Spiral: Shanghai without EIP-4399, so `DIFFICULTY` keeps returning the real difficulty;
/// `BASEFEE` is removed from the opcode table by [`crate::EtcEvmFactory`].
pub const SPIRAL: EtcEvmSpec = EtcEvmSpec {
    base: SpecId::SHANGHAI,
    remove: &[EvmFeatures::EIP4399],
    add: &[],
    eip3529_refunds: false,
};

/// Wasp (ECIP-1132): Prague without EIP-4399 and EIP-7623, so it adds EIP-1153, EIP-5656,
/// EIP-6780 and EIP-7702 to Spiral. [`crate::EtcEvmFactory`] removes `BASEFEE`, `BLOBHASH` and
/// `BLOBBASEFEE` from the opcode table and keeps the precompiles of Spiral.
pub const WASP: EtcEvmSpec = EtcEvmSpec {
    base: SpecId::PRAGUE,
    remove: &[EvmFeatures::EIP4399, EvmFeatures::EIP7623],
    add: &[],
    eip3529_refunds: false,
};

/// An ETC execution spec: an evm2 base spec plus runtime feature edits.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EtcEvmSpec {
    /// The evm2 base spec that provides the opcode table and gas schedule.
    pub base: SpecId,
    /// Features of the base spec that ETC does not activate.
    pub remove: &'static [EvmFeatures],
    /// Features ETC activates on top of the base spec.
    pub add: &'static [EvmFeatures],
    /// Whether the EIP-3529 refund parameters must be applied on top of the base spec.
    pub eip3529_refunds: bool,
}

impl EtcEvmSpec {
    /// A base spec without edits.
    pub const fn plain(base: SpecId) -> Self {
        Self { base, remove: &[], add: &[], eip3529_refunds: false }
    }
}

/// Returns the execution spec of block `block_number` on `chain`.
pub fn etc_spec_at_block<C: EtcHardforks>(chain: &C, block_number: u64) -> EtcEvmSpec {
    let etc = |fork| chain.is_etc_fork_active_at_block(fork, block_number);
    let plain = EtcEvmSpec::plain;

    if etc(EtcHardfork::Wasp) {
        WASP
    } else if etc(EtcHardfork::Spiral) {
        SPIRAL
    } else if etc(EtcHardfork::Mystique) {
        MYSTIQUE
    } else if chain.is_berlin_active_at_block(block_number) {
        plain(SpecId::BERLIN)
    } else if chain.is_istanbul_active_at_block(block_number) {
        plain(SpecId::ISTANBUL)
    } else if chain.is_petersburg_active_at_block(block_number) {
        plain(SpecId::PETERSBURG)
    } else if chain.is_byzantium_active_at_block(block_number) {
        // Atlantis registers Spurious Dragon and Byzantium at the same block.
        plain(SpecId::BYZANTIUM)
    } else if etc(EtcHardfork::DieHard) {
        DIE_HARD
    } else if chain.is_tangerine_whistle_active_at_block(block_number) {
        plain(SpecId::TANGERINE)
    } else if chain.is_homestead_active_at_block(block_number) {
        plain(SpecId::HOMESTEAD)
    } else {
        plain(SpecId::FRONTIER)
    }
}

/// The fork whose block-level rules evm2's executor applies to a block of base spec `spec`. Wasp
/// takes no system call of Cancun or Prague (EIP-4788, EIP-2935, EIP-7685), so its blocks follow
/// Shanghai's, which have none either.
pub const fn block_system_spec(spec: SpecId) -> SpecId {
    if spec.enables(SpecId::CANCUN) {
        SpecId::SHANGHAI
    } else {
        spec
    }
}

/// Builds the runtime [`Version`] for `spec` with the given chain id.
pub fn etc_version(spec: EtcEvmSpec, chain_id: u64) -> Version {
    let mut version = Version::new(spec.base);
    version.chain_id = chain_id;
    for feature in spec.remove {
        version.features.remove(*feature);
    }
    for feature in spec.add {
        version.features.insert(*feature);
    }
    if spec.eip3529_refunds {
        version.gas_params.set(GasId::SstoreClearingSlotRefund, EIP3529_SSTORE_CLEARS_SCHEDULE);
        version.gas_params.set(GasId::SelfdestructRefund, 0);
        version.gas_params.set(GasId::MaxRefundQuotient, EIP3529_MAX_REFUND_QUOTIENT);
    }
    version
}

/// Returns the runtime [`Version`] of block `block_number` on `chain`.
pub fn etc_version_at_block<C: EtcHardforks>(
    chain: &C,
    block_number: u64,
    chain_id: u64,
) -> Version {
    etc_version(etc_spec_at_block(chain, block_number), chain_id)
}

#[cfg(test)]
mod tests {
    use super::*;
    use etc_chainspec::{CLASSIC, MORDOR};

    #[test]
    fn classic_base_specs() {
        let base = |n| etc_spec_at_block(&*CLASSIC, n).base;
        assert_eq!(base(0), SpecId::FRONTIER);
        assert_eq!(base(1_149_999), SpecId::FRONTIER);
        assert_eq!(base(1_150_000), SpecId::HOMESTEAD);
        assert_eq!(base(2_500_000), SpecId::TANGERINE);
        assert_eq!(base(2_999_999), SpecId::TANGERINE);
        assert_eq!(base(3_000_000), SpecId::SPURIOUS_DRAGON);
        assert_eq!(base(8_771_999), SpecId::SPURIOUS_DRAGON);
        assert_eq!(base(8_772_000), SpecId::BYZANTIUM);
        assert_eq!(base(9_573_000), SpecId::PETERSBURG);
        assert_eq!(base(10_500_839), SpecId::ISTANBUL);
        assert_eq!(base(13_189_133), SpecId::BERLIN);
        assert_eq!(base(14_525_000), SpecId::BERLIN);
        assert_eq!(base(19_250_000), SpecId::SHANGHAI);
        assert_eq!(etc_spec_at_block(&*CLASSIC, 3_000_000), DIE_HARD);
        assert_eq!(etc_spec_at_block(&*CLASSIC, 14_525_000), MYSTIQUE);
        assert_eq!(etc_spec_at_block(&*CLASSIC, 19_250_000), SPIRAL);
        // Mordor starts at Atlantis.
        assert_eq!(etc_spec_at_block(&*MORDOR, 0).base, SpecId::BYZANTIUM);
        assert_eq!(etc_spec_at_block(&*MORDOR, 301_243).base, SpecId::PETERSBURG);
        assert_eq!(etc_spec_at_block(&*MORDOR, 5_520_000), MYSTIQUE);
        assert_eq!(etc_spec_at_block(&*MORDOR, 9_957_000), SPIRAL);
    }

    #[test]
    fn die_hard_has_no_state_clearing_or_code_size_limit() {
        let version = etc_version_at_block(&*CLASSIC, 3_000_000, 61);
        assert_eq!(version.chain_id, 61);
        assert!(!version.features.contains(EvmFeatures::EIP161));
        assert!(!version.features.contains(EvmFeatures::CODE_SIZE_CHECK));
        assert!(version.features.contains(EvmFeatures::EIP150));
        // The EIP-160 EXP repricing is part of the Spurious Dragon gas schedule and stays.
        assert_eq!(
            version.gas_params.get(GasId::ExpByte),
            Version::new(SpecId::SPURIOUS_DRAGON).gas_params.get(GasId::ExpByte)
        );
        // Atlantis restores both.
        let atlantis = etc_version_at_block(&*CLASSIC, 8_772_000, 61);
        assert!(atlantis.features.contains(EvmFeatures::EIP161));
        assert!(atlantis.features.contains(EvmFeatures::CODE_SIZE_CHECK));
        // Plain Tangerine never had them.
        let tangerine = etc_version_at_block(&*CLASSIC, 2_999_999, 61);
        assert!(!tangerine.features.contains(EvmFeatures::EIP161));
    }

    #[test]
    fn mystique_is_berlin_plus_refund_changes() {
        let magneto = etc_version_at_block(&*CLASSIC, 14_524_999, 61);
        let mystique = etc_version_at_block(&*CLASSIC, 14_525_000, 61);
        assert!(!magneto.features.contains(EvmFeatures::EIP3541));
        assert!(mystique.features.contains(EvmFeatures::EIP3529));
        assert!(mystique.features.contains(EvmFeatures::EIP3541));
        assert_eq!(mystique.gas_params.get(GasId::MaxRefundQuotient), 5);
        assert_eq!(mystique.gas_params.get(GasId::SelfdestructRefund), 0);
        assert_eq!(mystique.gas_params.get(GasId::SstoreClearingSlotRefund), 4800);
        assert_eq!(magneto.gas_params.get(GasId::MaxRefundQuotient), 2);
        // Same values London itself uses.
        let london = Version::new(SpecId::LONDON);
        assert_eq!(
            mystique.gas_params.get(GasId::SstoreClearingSlotRefund),
            london.gas_params.get(GasId::SstoreClearingSlotRefund)
        );
        assert_eq!(
            mystique.gas_params.get(GasId::SelfdestructRefund),
            london.gas_params.get(GasId::SelfdestructRefund)
        );
    }

    #[test]
    fn spiral_keeps_real_difficulty() {
        let spiral = etc_version_at_block(&*CLASSIC, 19_250_000, 61);
        assert!(!spiral.features.contains(EvmFeatures::EIP4399));
        assert!(spiral.features.contains(EvmFeatures::EIP3651));
        assert!(spiral.features.contains(EvmFeatures::EIP3860));
        assert!(spiral.features.contains(EvmFeatures::EIP3529));
        assert!(Version::new(SpecId::SHANGHAI).features.contains(EvmFeatures::EIP4399));
        assert_eq!(etc_version_at_block(&*MORDOR, 9_957_000, 63).chain_id, 63);
    }

    #[test]
    fn wasp_is_prague_without_prevrandao_and_the_calldata_floor() {
        let blocks = etc_chainspec::EtcForkBlocks {
            wasp: Some(30_000_000),
            ..etc_chainspec::EtcForkBlocks::classic()
        };
        let chain = etc_chainspec::EtcChainSpec::new(
            CLASSIC.inner.chain,
            CLASSIC.inner.genesis.clone(),
            blocks,
            CLASSIC.params.clone(),
        );
        assert_eq!(etc_spec_at_block(&chain, 29_999_999), SPIRAL);
        assert_eq!(etc_spec_at_block(&chain, 30_000_000), WASP);
        let wasp = etc_version_at_block(&chain, 30_000_000, 61);
        for feature in [
            EvmFeatures::EIP3529,
            EvmFeatures::EIP3541,
            EvmFeatures::EIP3651,
            EvmFeatures::EIP3860,
            EvmFeatures::EIP6780,
            EvmFeatures::EIP7702,
            EvmFeatures::PRIORITY_FEE_CHECK,
        ] {
            assert!(wasp.features.contains(feature), "{feature:?}");
        }
        assert!(!wasp.features.contains(EvmFeatures::EIP4399));
        assert!(!wasp.features.contains(EvmFeatures::EIP7623));
        // The refunds of London, as Mystique has them.
        assert_eq!(wasp.gas_params.get(GasId::MaxRefundQuotient), 5);
        // Nothing is scheduled on the public networks.
        assert_eq!(etc_spec_at_block(&*CLASSIC, u64::MAX), SPIRAL);
        assert_eq!(etc_spec_at_block(&*MORDOR, u64::MAX), SPIRAL);
    }

    #[test]
    fn eip3607_applies_to_every_block() {
        // Senders with code are rejected unconditionally; evm2 enables the check from Frontier,
        // so no spec edit is needed and none removes it.
        for block in [0, 1_150_000, 3_000_000, 8_772_000, 14_525_000, 19_250_000] {
            assert!(
                etc_version_at_block(&*CLASSIC, block, 61).features.contains(EvmFeatures::EIP3607),
                "block {block}"
            );
        }
    }
}
