//! The block assembler of ETC: Reth's [`EthBlockAssembler`] writes an empty ommers list and
//! `EMPTY_OMMER_ROOT_HASH`, while an ETC block keeps the ommers its execution rewarded.

use crate::EtcBlockExecutorFactory;
use alloy_consensus::{proofs::calculate_ommers_root, Block, Header};
use etc_chainspec::EtcChainSpec;
use reth_ethereum_primitives::TransactionSigned;
use reth_evm::{BlockAssembler, BlockAssemblerInput, BlockExecutionError};
use reth_evm_ethereum::EthBlockAssembler;
use std::sync::Arc;

/// Reth's Ethereum assembler with the ommers of the execution context kept in the header and the
/// body, so the ommers hash commits to the uncles whose rewards are in the state root.
#[derive(Debug, Clone)]
pub struct EtcBlockAssembler {
    inner: EthBlockAssembler<EtcChainSpec>,
}

impl EtcBlockAssembler {
    /// Creates the assembler for `chain_spec`.
    pub const fn new(chain_spec: Arc<EtcChainSpec>) -> Self {
        Self { inner: EthBlockAssembler::new(chain_spec) }
    }
}

impl BlockAssembler<EtcBlockExecutorFactory> for EtcBlockAssembler {
    type Block = Block<TransactionSigned>;

    fn assemble_block(
        &self,
        input: BlockAssemblerInput<'_, '_, EtcBlockExecutorFactory, Header>,
    ) -> Result<Self::Block, BlockExecutionError> {
        // The context only borrows the ommers; copy them before `input` moves into the inner call.
        let ommers = input.execution_ctx.ommers.to_vec();
        let mut block = self.inner.assemble_block(input, None, None, None)?;
        block.header.ommers_hash = calculate_ommers_root(&ommers);
        block.body.ommers = ommers;
        Ok(block)
    }
}

#[cfg(test)]
mod tests {
    use crate::EtcEvmConfig;
    use alloy_consensus::{Block, Header, EMPTY_OMMER_ROOT_HASH};
    use alloy_primitives::{keccak256, Bytes, B256, U256};
    use alloy_rlp::{Decodable, Encodable};
    use etc_chainspec::CLASSIC;
    use evm2::block::{BlockExecutionResult, BundleState};
    use reth_ethereum_primitives::TransactionSigned;
    use reth_evm::{BlockAssembler, BlockAssemblerInput, ConfigureEvm};
    use reth_evm_ethereum::EthBlockExecutionCtx;
    use reth_primitives_traits::SealedHeader;
    use reth_storage_api::noop::NoopProvider;

    /// Assembles an empty child of a Classic block through `EtcEvmConfig`, with `ommers` in the
    /// execution context as the executor saw them.
    fn assemble(ommers: &[Header]) -> Block<TransactionSigned> {
        let config = EtcEvmConfig::new(CLASSIC.clone());
        let parent = SealedHeader::seal_slow(Header {
            number: 9,
            gas_limit: 8_000_000,
            difficulty: U256::from(131_072),
            ..Default::default()
        });
        let header = Header {
            parent_hash: parent.hash(),
            number: 10,
            timestamp: 1,
            gas_limit: 8_000_000,
            difficulty: U256::from(131_072),
            ..Default::default()
        };
        let ctx = EthBlockExecutionCtx {
            tx_count_hint: None,
            parent_hash: parent.hash(),
            parent_beacon_block_root: None,
            ommers,
            withdrawals: None,
            extra_data: Bytes::new(),
            slot_number: None,
        };
        let output = BlockExecutionResult::default();
        let state = BundleState::default();
        let provider = NoopProvider::default();
        let input = BlockAssemblerInput::new(
            config.evm_env(&header).unwrap(),
            ctx,
            &parent,
            Vec::new(),
            &output,
            &state,
            &provider,
            B256::repeat_byte(0x55),
            None,
        );
        config.block_assembler().assemble_block(input).unwrap()
    }

    fn uncle(number: u64, byte: u8) -> Header {
        Header {
            number,
            beneficiary: [byte; 20].into(),
            difficulty: U256::from(131_072),
            parent_hash: B256::repeat_byte(byte),
            ..Default::default()
        }
    }

    #[test]
    fn assembled_block_carries_its_ommers_and_their_hash() {
        let uncles = vec![uncle(9, 0xaa), uncle(8, 0xbb)];
        let block = assemble(&uncles);

        assert_eq!(block.body.ommers, uncles);
        // keccak of the RLP list of the uncle headers, in body order.
        let mut rlp = Vec::new();
        alloy_rlp::encode_list::<Header, Header>(&uncles, &mut rlp);
        assert_eq!(block.header.ommers_hash, keccak256(&rlp));
        assert_ne!(block.header.ommers_hash, EMPTY_OMMER_ROOT_HASH);
        assert_eq!(block.header.number, 10);
        assert_eq!(block.header.state_root, B256::repeat_byte(0x55));

        // Header and body still agree after a round trip through the wire format.
        let mut encoded = Vec::new();
        block.encode(&mut encoded);
        let decoded = Block::<TransactionSigned>::decode(&mut encoded.as_slice()).unwrap();
        assert_eq!(decoded.body.ommers, uncles);
        assert_eq!(decoded.header.ommers_hash, decoded.body.calculate_ommers_root());
    }

    #[test]
    fn no_ommers_gives_the_empty_ommers_root() {
        let block = assemble(&[]);

        assert!(block.body.ommers.is_empty());
        assert_eq!(block.header.ommers_hash, EMPTY_OMMER_ROOT_HASH);
    }
}
