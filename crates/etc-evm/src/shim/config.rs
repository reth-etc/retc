//! UPSTREAM SHIM (`docs/UPSTREAM_SHIMS.md`, item 2): `EthEvmConfig` maps hardforks to specs
//! with a hardcoded ladder and `EvmFactory` never sees the header, so Retc re-implements
//! `ConfigureEvm` to select the ETC spec and runtime version of every block.
//!
//! Remove when: `EthEvmConfig` lets the factory choose the spec and version per block (item 2).
//!
//! Copied from Reth's `EthEvmConfig` (`reth/crates/ethereum/evm/src/lib.rs`): the struct, `new`,
//! `chain_spec`, `block_executor_factory` and the two context builders, with `evm_env_at`
//! selecting the ETC spec instead of the ladder, and `evm_env`, `next_evm_env` and `block_env`
//! without base fee and blob parameters, which ETC headers never carry.
//!
//! Not copies: the block assembler is `EtcBlockAssembler` (Reth's writes empty ommers), and
//! `next_evm_env` fills the next block's difficulty from `etc_chainspec::difficulty`. Missing from
//! `EthEvmConfig`: the sender recovery cache, JIT, the precompile cache, prewarm reuse and the
//! `ExecutionData` engine conversions.

use super::executor::EtcBlockExecutorFactory;
use crate::spec::{etc_spec_at_block, etc_version};
use alloy_consensus::Header;
use alloy_primitives::U256;
use etc_chainspec::{
    difficulty::{calculate_difficulty, DifficultyParams},
    EtcChainSpec,
};
use evm2::env::{BlockEnv, BlockEnvExt};
use reth_chainspec::EthChainSpec;
use reth_ethereum_primitives::{Block, EthPrimitives};
use reth_evm::{ConfigureEvm, NextBlockEnvAttributes};
use reth_evm_ethereum::{EthBlockExecutionCtx, EthEvmEnv};
use reth_primitives_traits::{SealedBlock, SealedHeader};
use std::{borrow::Cow, convert::Infallible, sync::Arc};

/// EVM configuration for Ethereum Classic: selects the base spec and runtime [`evm2::Version`] of
/// every block from the ETC fork schedule (`crate::spec`). [`Self::next_evm_env`] fills the next
/// block's difficulty from the ETC formula.
#[derive(Debug, Clone)]
pub struct EtcEvmConfig {
    executor_factory: EtcBlockExecutorFactory,
    block_assembler: crate::EtcBlockAssembler,
    difficulty: DifficultyParams,
}

impl EtcEvmConfig {
    /// Creates the configuration for `chain_spec`.
    pub fn new(chain_spec: Arc<EtcChainSpec>) -> Self {
        Self {
            difficulty: DifficultyParams::from_chain_spec(chain_spec.as_ref()),
            block_assembler: crate::EtcBlockAssembler::new(chain_spec.clone()),
            executor_factory: EtcBlockExecutorFactory::new(chain_spec),
        }
    }

    /// Returns the chain spec.
    pub const fn chain_spec(&self) -> &Arc<EtcChainSpec> {
        self.executor_factory.chain_spec()
    }

    /// Builds the environment of block `block_number` from the ETC fork schedule.
    fn evm_env_at(&self, block_number: u64, block: BlockEnv) -> EthEvmEnv {
        let chain_spec = self.chain_spec();
        let spec = etc_spec_at_block(chain_spec.as_ref(), block_number);
        EthEvmEnv::new_with_version(spec.base, block, etc_version(spec, chain_spec.chain_id()))
    }
}

impl ConfigureEvm for EtcEvmConfig {
    type Primitives = EthPrimitives;
    type Error = Infallible;
    type NextBlockEnvCtx = NextBlockEnvAttributes;
    type BlockExecutorFactory = EtcBlockExecutorFactory;
    type BlockAssembler = crate::EtcBlockAssembler;

    fn block_executor_factory(&self) -> &EtcBlockExecutorFactory {
        &self.executor_factory
    }

    fn block_assembler(&self) -> &Self::BlockAssembler {
        &self.block_assembler
    }

    fn evm_env(&self, header: &Header) -> Result<EthEvmEnv, Infallible> {
        Ok(self.evm_env_at(header.number, block_env(header)))
    }

    fn next_evm_env(
        &self,
        parent: &Header,
        attributes: &NextBlockEnvAttributes,
    ) -> Result<EthEvmEnv, Infallible> {
        let header = Header {
            beneficiary: attributes.suggested_fee_recipient,
            timestamp: attributes.timestamp,
            number: parent.number + 1,
            difficulty: calculate_difficulty(&self.difficulty, parent, attributes.timestamp),
            gas_limit: attributes.gas_limit,
            mix_hash: attributes.prev_randao,
            ..Default::default()
        };
        Ok(self.evm_env_at(header.number, block_env(&header)))
    }

    fn context_for_block<'a>(
        &self,
        block: &'a SealedBlock<Block>,
    ) -> Result<EthBlockExecutionCtx<'a>, Infallible>
    where
        Self: 'a,
    {
        Ok(EthBlockExecutionCtx {
            tx_count_hint: Some(block.transaction_count()),
            parent_hash: block.header().parent_hash,
            parent_beacon_block_root: block.header().parent_beacon_block_root,
            ommers: &block.body().ommers,
            withdrawals: block.body().withdrawals.as_ref().map(|w| Cow::Borrowed(w.as_slice())),
            extra_data: block.header().extra_data.clone(),
            slot_number: block.header().slot_number,
        })
    }

    fn context_for_next_block(
        &self,
        parent: &SealedHeader,
        attributes: NextBlockEnvAttributes,
    ) -> Result<EthBlockExecutionCtx<'_>, Infallible> {
        Ok(EthBlockExecutionCtx {
            tx_count_hint: None,
            parent_hash: parent.hash(),
            parent_beacon_block_root: attributes.parent_beacon_block_root,
            ommers: &[],
            withdrawals: attributes.withdrawals.map(|w| Cow::Owned(w.into_inner())),
            extra_data: attributes.extra_data,
            slot_number: attributes.slot_number,
        })
    }
}

/// The block environment of an ETC header: no base fee, blob fee or slot number, and the real
/// difficulty.
fn block_env(header: &Header) -> BlockEnv {
    BlockEnvExt {
        number: U256::from(header.number),
        beneficiary: header.beneficiary,
        timestamp: U256::from(header.timestamp),
        gas_limit: U256::from(header.gas_limit),
        basefee: U256::ZERO,
        difficulty: header.difficulty,
        prevrandao: U256::from_be_bytes(header.mix_hash.0),
        blob_basefee: U256::ZERO,
        slot_num: U256::ZERO,
        ext: (),
        _non_exhaustive: (),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::spec::{DIE_HARD, MYSTIQUE, SPIRAL};
    use alloy_primitives::{address, b256, Bytes};
    use etc_chainspec::{CLASSIC, MORDOR};
    use evm2::{version::GasId, EvmFeatures, SpecId};
    use reth_evm::EvmEnv;

    fn env(chain: &Arc<EtcChainSpec>, number: u64) -> EthEvmEnv {
        EtcEvmConfig::new(chain.clone()).evm_env(&Header { number, ..Default::default() }).unwrap()
    }

    #[test]
    fn evm_env_follows_the_etc_schedule() {
        let die_hard = env(&CLASSIC, 3_000_000);
        assert_eq!(die_hard.spec, DIE_HARD.base);
        assert_eq!(die_hard.chain_id(), 61);
        assert!(!die_hard.version.features.contains(EvmFeatures::EIP161));
        assert!(!die_hard.version.features.contains(EvmFeatures::CODE_SIZE_CHECK));

        let atlantis = env(&CLASSIC, 8_772_000);
        assert_eq!(atlantis.spec, SpecId::BYZANTIUM);
        assert!(atlantis.version.features.contains(EvmFeatures::EIP161));

        let magneto = env(&CLASSIC, 14_524_999);
        assert_eq!(magneto.spec, SpecId::BERLIN);
        assert!(!magneto.version.features.contains(EvmFeatures::EIP3541));
        assert_eq!(magneto.version.gas_params.get(GasId::MaxRefundQuotient), 2);

        let mystique = env(&CLASSIC, 14_525_000);
        assert_eq!(mystique.spec, MYSTIQUE.base);
        assert!(mystique.version.features.contains(EvmFeatures::EIP3529));
        assert!(mystique.version.features.contains(EvmFeatures::EIP3541));
        assert_eq!(mystique.version.gas_params.get(GasId::MaxRefundQuotient), 5);

        let spiral = env(&CLASSIC, 19_250_000);
        assert_eq!(spiral.spec, SPIRAL.base);
        assert!(!spiral.version.features.contains(EvmFeatures::EIP4399));
        assert!(spiral.version.features.contains(EvmFeatures::EIP3651));
        assert!(spiral.version.features.contains(EvmFeatures::EIP3860));
        assert!(spiral.version.features.contains(EvmFeatures::EIP3607));

        let mordor = env(&MORDOR, 0);
        assert_eq!(mordor.spec, SpecId::BYZANTIUM);
        assert_eq!(mordor.chain_id(), 63);
        assert_eq!(env(&MORDOR, 9_957_000).spec, SPIRAL.base);
    }

    #[test]
    fn block_env_keeps_the_difficulty_and_has_no_fee_market() {
        let header = Header {
            number: 19_250_000,
            beneficiary: address!("0x893defcfe8dc3b7fe2b95c2ddd6415ac2f1eb582"),
            difficulty: U256::from(0x20000),
            gas_limit: 8_000_000,
            timestamp: 1_000,
            mix_hash: b256!("0x985654caaff6e4b1a2b1e78bdd4f9d3a2e482e4f7dbcb29371fefe61a1751975"),
            ..Default::default()
        };
        let env = EtcEvmConfig::new(CLASSIC.clone()).evm_env(&header).unwrap();
        assert_eq!(env.block.number, U256::from(19_250_000));
        assert_eq!(env.block.beneficiary, header.beneficiary);
        assert_eq!(env.block.difficulty, U256::from(0x20000));
        assert_eq!(env.block.prevrandao, U256::from_be_bytes(header.mix_hash.0));
        assert_eq!(env.block.gas_limit, U256::from(8_000_000));
        assert_eq!(env.block.timestamp, U256::from(1_000));
        assert_eq!(env.block.basefee, U256::ZERO);
        assert_eq!(env.block.blob_basefee, U256::ZERO);
        assert_eq!(env.block_base_fee(), 0);
    }

    #[test]
    fn next_evm_env_selects_the_spec_of_the_next_block() {
        let parent = Header { number: 14_524_999, ..Default::default() };
        let attributes = NextBlockEnvAttributes {
            timestamp: 1_000,
            suggested_fee_recipient: address!("0x893defcfe8dc3b7fe2b95c2ddd6415ac2f1eb582"),
            prev_randao: Default::default(),
            gas_limit: 8_000_000,
            parent_beacon_block_root: None,
            withdrawals: None,
            extra_data: Bytes::new(),
            slot_number: None,
        };
        let env = EtcEvmConfig::new(CLASSIC.clone()).next_evm_env(&parent, &attributes).unwrap();
        assert_eq!(env.block.number, U256::from(14_525_000));
        assert_eq!(env.block.beneficiary, attributes.suggested_fee_recipient);
        assert_eq!(env.spec, MYSTIQUE.base);
        assert!(env.version.features.contains(EvmFeatures::EIP3541));
    }

    fn next_env_difficulty(config: &EtcEvmConfig, parent: &Header, dt: u64) -> U256 {
        let attributes = NextBlockEnvAttributes {
            timestamp: parent.timestamp + dt,
            suggested_fee_recipient: Default::default(),
            prev_randao: Default::default(),
            gas_limit: 8_000_000,
            parent_beacon_block_root: None,
            withdrawals: None,
            extra_data: Bytes::new(),
            slot_number: None,
        };
        config.next_evm_env(parent, &attributes).unwrap().block.difficulty
    }

    #[test]
    fn next_evm_env_has_the_real_difficulty() {
        let parent = Header {
            number: 14_524_999,
            difficulty: U256::from(131_072),
            timestamp: 1_000,
            ..Default::default()
        };
        let config = EtcEvmConfig::new(CLASSIC.clone());
        assert_eq!(next_env_difficulty(&config, &parent, 1), U256::from(131_136));
        for dt in [9, 12, 30, 1000] {
            assert_eq!(next_env_difficulty(&config, &parent, dt), U256::from(131_072), "dt = {dt}");
        }
    }

    #[test]
    fn next_evm_env_difficulty_matches_the_formula_away_from_the_floor() {
        let config = EtcEvmConfig::new(CLASSIC.clone());
        let params = DifficultyParams::from_chain_spec(&*CLASSIC);
        let parent = Header {
            number: 14_524_999,
            difficulty: U256::from(10_000_000),
            timestamp: 1_000,
            ..Default::default()
        };
        let uncled = Header {
            ommers_hash: b256!(
                "0x1111111111111111111111111111111111111111111111111111111111111111"
            ),
            ..parent.clone()
        };
        for parent in [&parent, &uncled] {
            for dt in [1, 9, 30, 1000] {
                let got = next_env_difficulty(&config, parent, dt);
                assert_eq!(got, calculate_difficulty(&params, parent, parent.timestamp + dt));
            }
        }
        assert!(next_env_difficulty(&config, &parent, 30) < parent.difficulty);
        assert!(
            next_env_difficulty(&config, &uncled, 9) > next_env_difficulty(&config, &parent, 9)
        );
    }
}
