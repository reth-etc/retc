//! The Ethereum Classic [`EvmFactory`]: the transaction handlers ETC accepts and the Spiral opcode
//! table.

use crate::{shim::spiral_opcodes::spiral_execution_config, spec::SPIRAL};
use evm2::{
    ethereum::{eip2930, legacy, TxEnvelope},
    handler::DefaultTxHandlerHooks,
    registry::{handler, TxRegistry},
    BaseEvmTypes, EvmTypes, ExecutionConfig, SpecId, TxResult, Version,
};
use reth_evm_ethereum::EvmFactory;

/// EVM factory for Ethereum Classic: registers only legacy and, from Magneto, EIP-2930
/// transaction handlers (a type 2, 3 or 4 transaction makes the block invalid) and runs
/// [`SPIRAL`] on a Shanghai opcode table without `BASEFEE`. Spec and `Version` come from
/// [`crate::EtcEvmConfig`].
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct EtcEvmFactory;

impl EvmFactory for EtcEvmFactory {
    type Types = BaseEvmTypes;
    type SpecId = SpecId;

    fn spec_id(&self, spec: SpecId) -> SpecId {
        spec
    }

    fn execution_config(&self, spec: SpecId, version: Version) -> ExecutionConfig<BaseEvmTypes> {
        if spec == SPIRAL.base {
            spiral_execution_config(version)
        } else {
            ExecutionConfig::for_spec_and_version(spec, version)
        }
    }

    fn tx_registry(&self, spec: SpecId) -> TxRegistry<BaseEvmTypes, TxResult<BaseEvmTypes>> {
        etc_tx_registry(spec)
    }
}

/// Transaction handlers accepted on Ethereum Classic: legacy always, EIP-2930 from Berlin
/// (Magneto); EIP-1559, EIP-4844 and EIP-7702 transactions are never valid.
///
/// A protected legacy transaction before Die Hard is not refused here (`eth_call` requests
/// carry a chain id); `EtcConsensus` refuses it in blocks.
pub fn etc_tx_registry<T: EvmTypes<Tx = TxEnvelope>>(
    spec_id: SpecId,
) -> TxRegistry<T, TxResult<T>> {
    let mut registry = TxRegistry::new().with_handler(
        0,
        TxEnvelope::as_legacy,
        handler(
            legacy::prepare_with_hooks::<T, DefaultTxHandlerHooks>,
            legacy::execute_prepared::<T, DefaultTxHandlerHooks>,
        ),
    );
    if spec_id.enables(SpecId::BERLIN) {
        registry.register(
            1,
            TxEnvelope::as_eip2930,
            handler(
                eip2930::prepare_with_hooks::<T, DefaultTxHandlerHooks>,
                eip2930::execute_prepared::<T, DefaultTxHandlerHooks>,
            ),
        );
    }
    registry
}

#[cfg(test)]
mod tests {
    use super::*;
    use evm2::{interpreter::op, OpcodeChange};

    #[test]
    fn registry_only_knows_legacy_and_access_list_transactions() {
        let frontier = etc_tx_registry::<BaseEvmTypes>(SpecId::FRONTIER);
        assert!(frontier.contains(0));
        assert!(!frontier.contains(1));

        let shanghai = etc_tx_registry::<BaseEvmTypes>(SpecId::SHANGHAI);
        assert!(shanghai.contains(0));
        assert!(shanghai.contains(1));
        assert!(!shanghai.contains(2));
        assert!(!shanghai.contains(3));
        assert!(!shanghai.contains(4));
    }

    #[test]
    fn spiral_table_has_no_basefee() {
        let mut version = Version::new(SPIRAL.base);
        version.chain_id = 61;
        let spiral = EtcEvmFactory.execution_config(SPIRAL.base, version);
        assert_eq!(spiral.base_spec_id(), SpecId::SHANGHAI);
        // The overlay keeps the version `EtcEvmConfig` selected for the block.
        assert_eq!(spiral.version().chain_id, 61);
        assert!(!spiral.has_base_opcode_table());
        let view = spiral.opcode_view();
        assert_eq!(view.change(op::BASEFEE), OpcodeChange::Instruction);
        assert_eq!(view.static_gas(op::BASEFEE), 0);
        assert_eq!(view.change(op::PUSH0), OpcodeChange::Unchanged);
        assert_eq!(view.change(op::DIFFICULTY), OpcodeChange::Unchanged);

        // Every other ETC base spec predates London, where evm2 leaves BASEFEE undefined.
        for spec in [SpecId::FRONTIER, SpecId::SPURIOUS_DRAGON, SpecId::ISTANBUL, SpecId::BERLIN] {
            let config = EtcEvmFactory.execution_config(spec, Version::new(spec));
            assert!(config.has_base_opcode_table(), "{spec:?}");
            assert_eq!(config.opcode_view().change(op::BASEFEE), OpcodeChange::Undefined);
        }
    }
}
