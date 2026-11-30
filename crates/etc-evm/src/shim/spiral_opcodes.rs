//! UPSTREAM SHIM (`docs/UPSTREAM_SHIMS.md`, item 7): evm2 gates the `BASEFEE` opcode on the base
//! spec alone (no feature bit), so a Shanghai-based fork without EIP-3198 needs its own opcode
//! table.
//!
//! Remove when: evm2 gates `BASEFEE` behind `EvmFeatures::EIP3198`, or offers
//! `OpcodeConfig::unset(opcode)` (item 7). The transaction registry stays in `factory.rs`.

use crate::spec::SPIRAL;
use evm2::{
    interpreter::{instructions, op},
    BaseEvmConfig, BaseEvmTypes, EvmConfig, ExecutionConfig, OpcodeConfig, SpecId, Version,
};

/// The Spiral opcode table: Shanghai with `BASEFEE` (0x48) undefined, because ECIP-1104 omitted
/// EIP-3198 together with EIP-1559.
struct SpiralEvmConfig;

impl EvmConfig<BaseEvmTypes> for SpiralEvmConfig {
    const BASE_SPEC_ID: SpecId = SPIRAL.base;
    const OPCODE_CONFIG: &'static OpcodeConfig<BaseEvmTypes> = &{
        let mut config =
            OpcodeConfig::<BaseEvmTypes>::base::<BaseEvmConfig<{ SPIRAL.base as u32 }>>();
        config.set_instruction::<instructions::invalid<BaseEvmTypes>>(op::BASEFEE, 0);
        config
    };
}

/// The execution configuration of a [`SPIRAL`] block: the overlay table with the `version` the
/// block's environment selected.
pub(crate) const fn spiral_execution_config(version: Version) -> ExecutionConfig<BaseEvmTypes> {
    ExecutionConfig::for_config::<SpiralEvmConfig>().with_version(version)
}
