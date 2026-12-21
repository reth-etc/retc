//! Proof-of-work payload types for Reth's engine tree: [`EtcExecutionData`] carries the sealed
//! `PoW` block itself (ommers included), [`EtcPayloadValidator`] hands it to the tree unchanged
//! and [`EtcEvmConfig`] executes it like a pipeline block. The in-process driver is the only
//! producer of engine messages. Reth's payload service is a no-op: mining templates are built in
//! `etc-mining`.
//!
//! Design: `docs/architecture/README.md`, section "The life of a block".

use alloy_eips::eip4895::Withdrawal;
use alloy_primitives::{Bytes, B256};
use alloy_rpc_types_engine::PayloadAttributes;
use etc_evm::EtcEvmConfig;
use reth_chainspec::EthereumHardforks;
use reth_engine_primitives::PayloadValidator;
use reth_ethereum_engine_primitives::EthBuiltPayload;
use reth_ethereum_primitives::{Block, EthPrimitives, TransactionSigned};
use reth_evm::{
    ConfigureEngineEvm, ConfigureEvm, EvmEnvFor, ExecutableTxIterator, ExecutionCtxFor,
};
use reth_evm_ethereum::ExecutableRecoveredTx;
use reth_node_api::{AddOnsContext, FullNodeComponents, NewPayloadError, NodeTypes};
use reth_node_builder::rpc::PayloadValidatorBuilder;
use reth_payload_primitives::{ExecutionPayload, PayloadTypes};
use reth_primitives_traits::{SealedBlock, SignedTransaction};
use reth_storage_errors::any::AnyError;
use serde::{Deserialize, Serialize};
use std::{convert::Infallible, sync::Arc};

/// A proof-of-work block as the engine tree receives it: the sealed block with its ommers. Not
/// Reth's Engine API payload, which has no difficulty, nonce, mix hash or ommers and would be
/// rebuilt into a post-merge header, changing the block hash.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EtcExecutionData {
    /// The block, sealed with its hash.
    pub block: SealedBlock<Block>,
}

impl EtcExecutionData {
    /// Wraps `block`. The hash it is sealed with is what the tree validates and indexes.
    pub const fn new(block: SealedBlock<Block>) -> Self {
        Self { block }
    }
}

impl From<EthBuiltPayload> for EtcExecutionData {
    fn from(payload: EthBuiltPayload) -> Self {
        Self::new(payload.block().clone())
    }
}

impl ExecutionPayload for EtcExecutionData {
    fn parent_hash(&self) -> B256 {
        self.block.parent_hash
    }

    fn block_hash(&self) -> B256 {
        self.block.hash()
    }

    fn block_number(&self) -> u64 {
        self.block.number
    }

    fn withdrawals(&self) -> Option<&Vec<Withdrawal>> {
        self.block.body().withdrawals.as_deref()
    }

    fn block_access_list(&self) -> Option<&Bytes> {
        None
    }

    fn parent_beacon_block_root(&self) -> Option<B256> {
        self.block.parent_beacon_block_root
    }

    fn timestamp(&self) -> u64 {
        self.block.timestamp
    }

    fn gas_used(&self) -> u64 {
        self.block.gas_used
    }

    fn gas_limit(&self) -> u64 {
        self.block.gas_limit
    }

    fn transaction_count(&self) -> usize {
        self.block.body().transactions.len()
    }

    fn slot_number(&self) -> Option<u64> {
        self.block.slot_number
    }
}

/// The payload types of the ETC node: proof-of-work blocks in, Ethereum built payloads out.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct EtcPayloadTypes;

impl PayloadTypes for EtcPayloadTypes {
    type ExecutionData = EtcExecutionData;
    // Never produced: nothing sends payload attributes, so Ethereum's type is enough.
    type BuiltPayload = EthBuiltPayload;
    type PayloadAttributes = PayloadAttributes;

    fn block_to_payload(
        block: SealedBlock<Block>,
        _block_access_list: Option<Bytes>,
    ) -> Self::ExecutionData {
        EtcExecutionData::new(block)
    }
}

/// Converts an [`EtcExecutionData`] into the block it carries. The tree then validates the block
/// with the node's `EtcConsensus` and executes it, as it does with every other block.
#[derive(Debug, Clone, Copy, Default)]
#[non_exhaustive]
pub struct EtcPayloadValidator;

impl PayloadValidator<EtcPayloadTypes> for EtcPayloadValidator {
    type Block = Block;

    fn convert_payload_to_block(
        &self,
        payload: EtcExecutionData,
    ) -> Result<Arc<SealedBlock<Block>>, NewPayloadError> {
        Ok(Arc::new(payload.block))
    }
}

/// Builds the [`EtcPayloadValidator`] for `RpcAddOns` (as the Engine API payload validator) and
/// for `BasicEngineValidatorBuilder` (as the engine tree's).
#[derive(Debug, Clone, Copy, Default)]
#[non_exhaustive]
pub struct EtcPayloadValidatorBuilder;

impl<N> PayloadValidatorBuilder<N> for EtcPayloadValidatorBuilder
where
    N: FullNodeComponents<Types: NodeTypes<Payload = EtcPayloadTypes, Primitives = EthPrimitives>>,
{
    type Validator = EtcPayloadValidator;

    async fn build(self, _ctx: &AddOnsContext<'_, N>) -> eyre::Result<Self::Validator> {
        Ok(EtcPayloadValidator)
    }
}

/// Executes [`EtcExecutionData`] through the engine tree exactly as [`ConfigureEvm`] executes
/// the same block from the pipeline: the environment comes from the header (real difficulty,
/// no base fee) and the execution context carries the ommers for the ECIP-1017 rewards.
impl ConfigureEngineEvm<EtcExecutionData> for EtcEvmConfig {
    fn evm_env_for_payload(
        &self,
        payload: &EtcExecutionData,
    ) -> Result<EvmEnvFor<Self>, Infallible> {
        self.evm_env(payload.block.header())
    }

    fn context_for_payload<'a>(
        &self,
        payload: &'a EtcExecutionData,
    ) -> Result<ExecutionCtxFor<'a, Self>, Infallible> {
        self.context_for_block(&payload.block)
    }

    fn tx_iterator_for_payload(
        &self,
        payload: &EtcExecutionData,
    ) -> Result<impl ExecutableTxIterator<Self>, Infallible> {
        let transactions = payload.block.body().transactions.clone();
        // Before Homestead any s is valid (Frontier rules); from then on `try_recover` rejects
        // s above secp256k1n/2, as consensus does.
        let homestead = self.chain_spec().is_homestead_active_at_block(payload.block.number);
        Ok((transactions, move |tx: TransactionSigned| {
            let signer = if homestead { tx.try_recover() } else { tx.try_recover_unchecked() }
                .map_err(AnyError::new)?;
            Ok::<_, AnyError>(ExecutableRecoveredTx::new(tx.with_signer(signer)))
        }))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_consensus::{Header, EMPTY_OMMER_ROOT_HASH};
    use alloy_primitives::{address, U256};
    use etc_chainspec::CLASSIC;
    use reth_ethereum_primitives::BlockBody;
    use reth_evm::{ConvertTx, ExecutableTxTuple, RecoveredTx};

    /// A Spiral block with one ommer, sealed with its real hash.
    fn block_with_ommer() -> SealedBlock<Block> {
        let ommer = Header { number: 19_250_000, difficulty: U256::from(1), ..Default::default() };
        let header = Header {
            number: 19_250_001,
            beneficiary: address!("0x893defcfe8dc3b7fe2b95c2ddd6415ac2f1eb582"),
            difficulty: U256::from(0x20000),
            gas_limit: 8_000_000,
            gas_used: 21_000,
            timestamp: 1_000,
            ommers_hash: alloy_consensus::proofs::calculate_ommers_root(std::slice::from_ref(
                &ommer,
            )),
            ..Default::default()
        };
        SealedBlock::seal_slow(Block {
            header,
            body: BlockBody { transactions: Vec::new(), ommers: vec![ommer], withdrawals: None },
        })
    }

    #[test]
    fn execution_data_exposes_the_sealed_block() {
        let block = block_with_ommer();
        let payload = EtcPayloadTypes::block_to_payload(block.clone(), None);
        assert_eq!(payload.block_hash(), block.hash());
        assert_eq!(payload.parent_hash(), block.parent_hash);
        assert_eq!(payload.block_number(), 19_250_001);
        assert_eq!(payload.timestamp(), 1_000);
        assert_eq!(payload.gas_used(), 21_000);
        assert_eq!(payload.gas_limit(), 8_000_000);
        assert_eq!(payload.transaction_count(), 0);
        assert_eq!(payload.withdrawals(), None);
        assert_eq!(payload.block_access_list(), None);
        assert_eq!(payload.parent_beacon_block_root(), None);
        assert_eq!(payload.slot_number(), None);
        // The validator hands the block to the tree unchanged, ommer and hash included.
        let converted = EtcPayloadValidator.convert_payload_to_block(payload.clone()).unwrap();
        assert_eq!(*converted, block);
        assert_ne!(converted.ommers_hash, EMPTY_OMMER_ROOT_HASH);
        // Serde round trip, required of every `ExecutionPayload`.
        let json = serde_json::to_string(&payload).unwrap();
        assert_eq!(serde_json::from_str::<EtcExecutionData>(&json).unwrap(), payload);
    }

    #[test]
    fn engine_execution_matches_block_execution() {
        let config = EtcEvmConfig::new(CLASSIC.clone());
        let block = block_with_ommer();
        let payload = EtcExecutionData::new(block.clone());

        let env = config.evm_env_for_payload(&payload).unwrap();
        let expected = config.evm_env(block.header()).unwrap();
        assert_eq!(env.spec, expected.spec);
        assert_eq!(env.block, expected.block);
        assert_eq!(env.version.features, expected.version.features);
        assert_eq!(env.block.difficulty, U256::from(0x20000));
        assert_eq!(env.block.basefee, U256::ZERO);

        let ctx = config.context_for_payload(&payload).unwrap();
        let expected = config.context_for_block(&block).unwrap();
        assert_eq!(ctx.parent_hash, expected.parent_hash);
        assert_eq!(ctx.ommers, expected.ommers);
        assert_eq!(ctx.ommers.len(), 1);
        assert_eq!(ctx.tx_count_hint, Some(0));
        assert!(ctx.withdrawals.is_none());

        let (transactions, _convert) =
            config.tx_iterator_for_payload(&payload).unwrap().into_parts();
        assert_eq!(transactions.into_iter().count(), 0);
    }

    /// A block at `number` carrying one legacy transaction, signed with the high-s mirror of
    /// the test signature: it recovers to the same signer as the low-s original.
    fn high_s_block(number: u64) -> (SealedBlock<Block>, TransactionSigned) {
        use alloy_consensus::{crypto::SECP256K1N_HALF, SignableTransaction, TxLegacy};
        use alloy_primitives::Signature;

        let low = Signature::test_signature();
        let n = SECP256K1N_HALF * U256::from(2) + U256::from(1);
        let high = Signature::new(low.r(), n - low.s(), !low.v());
        let tx = TxLegacy { gas_limit: 21_000, ..Default::default() };
        let low_tx = TransactionSigned::Legacy(tx.clone().into_signed(low));
        let high_tx = TransactionSigned::Legacy(tx.into_signed(high));
        let header = Header { number, difficulty: U256::from(1), ..Default::default() };
        let body = BlockBody { transactions: vec![high_tx], ommers: Vec::new(), withdrawals: None };
        (SealedBlock::seal_slow(Block { header, body }), low_tx)
    }

    #[test]
    fn high_s_senders_are_recovered_only_before_homestead() {
        let config = EtcEvmConfig::new(CLASSIC.clone());
        let convert = |number| {
            let (block, low_tx) = high_s_block(number);
            let payload = EtcExecutionData::new(block);
            let (transactions, convert) =
                config.tx_iterator_for_payload(&payload).unwrap().into_parts();
            let tx = transactions.into_iter().next().unwrap();
            (convert.convert(tx).ok().map(|tx| *tx.signer()), low_tx.try_recover().unwrap())
        };
        // Frontier: any s below the curve order is valid.
        let (recovered, expected) = convert(1_149_999);
        assert_eq!(recovered, Some(expected));
        // Homestead on: the engine path refuses it, as consensus does.
        let (recovered, _) = convert(1_150_000);
        assert_eq!(recovered, None);
    }

    #[test]
    fn the_trees_own_recovery_refuses_high_s_at_any_height() {
        // A block the tree downloads itself has its senders recovered with `try_into_recovered`,
        // not with `tx_iterator_for_payload`: Homestead's rule holds below Homestead too.
        let (block, low_tx) = high_s_block(1_149_999);
        let tx = block.body().transactions[0].clone();
        assert_eq!(tx.try_recover_unchecked().unwrap(), low_tx.try_recover().unwrap());
        assert!(tx.try_into_recovered().is_err());
    }
}
