//! The pending block: `eth_getBlockByNumber("pending")` and `eth_getHeaderByNumber("pending")`
//! answer the block the node is building on its head, the template in the
//! [`CurrentTemplate`](crate::work::WorkRegistry::subscribe_template) slot, unsealed.

use crate::work::Template;
use alloy_eips::BlockNumberOrTag;
use alloy_rpc_types_eth::BlockTransactionsKind;
use jsonrpsee::{
    core::{server::MethodsError, traits::ToRpcParams},
    types::{error::INTERNAL_ERROR_CODE, ErrorObjectOwned, Params},
    Methods, RpcModule,
};
use reth_ethereum_primitives::EthPrimitives;
use reth_rpc_convert::RpcConvert;
use serde_json::{value::RawValue, Value};
use tokio::sync::watch;

/// The block method this module wraps.
pub const GET_BLOCK_BY_NUMBER: &str = "eth_getBlockByNumber";
/// The header method this module wraps.
pub const GET_HEADER_BY_NUMBER: &str = "eth_getHeaderByNumber";

/// Header fields an unsealed block cannot have yet; they answer `null`.
const UNSEALED_FIELDS: [&str; 4] = ["hash", "nonce", "miner", "totalDifficulty"];

/// Replaces `eth_getBlockByNumber`/`eth_getHeaderByNumber`: `"pending"` answers the `template`
/// with the unsealed fields null (`converter` is the `eth` API's); anything else, or no template,
/// goes untouched to Reth's own method in `reth`, captured before the replacement.
pub fn pending_block_module<C>(
    reth: Methods,
    template: watch::Receiver<Option<Template>>,
    converter: C,
) -> RpcModule<()>
where
    C: RpcConvert<Primitives = EthPrimitives>,
{
    let mut module = RpcModule::new(Pending { reth, template, converter });
    module
        .register_async_method(GET_BLOCK_BY_NUMBER, |params, pending, _| async move {
            let mut seq = params.sequence();
            let pending_full = match (seq.next::<BlockNumberOrTag>(), seq.next::<bool>()) {
                (Ok(BlockNumberOrTag::Pending), Ok(full)) => Some(full),
                _ => None,
            };
            if let (Some(full), Some(block)) = (pending_full, pending.template()) {
                let converter = &pending.converter;
                let block = block
                    .clone_into_rpc_block(
                        BlockTransactionsKind::from(full),
                        |tx, info| converter.fill(tx, info),
                        |header, size| converter.convert_header(header, Some(size)),
                    )
                    .map_err(Into::into)?;
                return unsealed(serde_json::to_value(block).map_err(internal)?);
            }
            pending.forward(GET_BLOCK_BY_NUMBER, &params).await
        })
        .expect("a method registered once in a new module");
    module
        .register_async_method(GET_HEADER_BY_NUMBER, |params, pending, _| async move {
            let is_pending = matches!(
                params.sequence().next::<BlockNumberOrTag>(),
                Ok(BlockNumberOrTag::Pending)
            );
            if let Some(block) = pending.template().filter(|_| is_pending) {
                // Header answers carry no size, as Reth's own.
                let header = pending
                    .converter
                    .convert_header(block.clone_sealed_header(), None)
                    .map_err(Into::into)?;
                return unsealed(serde_json::to_value(header).map_err(internal)?);
            }
            pending.forward(GET_HEADER_BY_NUMBER, &params).await
        })
        .expect("a method registered once in a new module");
    module.remove_context()
}

/// The state the two methods share.
struct Pending<C> {
    reth: Methods,
    template: watch::Receiver<Option<Template>>,
    converter: C,
}

impl<C> Pending<C> {
    fn template(&self) -> Option<Template> {
        self.template.borrow().clone()
    }

    /// Reth's answer to `method` with the caller's parameters, byte for byte.
    async fn forward(
        &self,
        method: &'static str,
        params: &Params<'static>,
    ) -> Result<Box<RawValue>, ErrorObjectOwned> {
        let raw = params.as_str().map(|json| RawValue::from_string(json.to_owned()));
        let raw = RawParams(raw.transpose().map_err(internal)?);
        self.reth.call(method, raw).await.map_err(|err| match err {
            MethodsError::JsonRpc(err) => err,
            err => internal(err),
        })
    }
}

/// Parameters passed on as they arrived.
struct RawParams(Option<Box<RawValue>>);

impl ToRpcParams for RawParams {
    fn to_rpc_params(self) -> Result<Option<Box<RawValue>>, serde_json::Error> {
        Ok(self.0)
    }
}

/// `value` with the fields of [`UNSEALED_FIELDS`] set to null; the typed RPC header
/// cannot hold a null hash. Hashes inside full transactions keep the computed block hash.
fn unsealed(mut value: Value) -> Result<Box<RawValue>, ErrorObjectOwned> {
    if let Some(object) = value.as_object_mut() {
        for field in UNSEALED_FIELDS {
            object.insert(field.to_owned(), Value::Null);
        }
    }
    serde_json::value::to_raw_value(&value).map_err(internal)
}

fn internal(err: impl ToString) -> ErrorObjectOwned {
    ErrorObjectOwned::owned(INTERNAL_ERROR_CODE, err.to_string(), None::<()>)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::work::WorkRegistry;
    use alloy_consensus::{Header, SignableTransaction, TxLegacy};
    use alloy_network::{Ethereum, TxSignerSync};
    use alloy_primitives::{address, Address, Bytes, TxKind, B256, U256};
    use alloy_rpc_types_eth::{Log, TransactionInfo};
    use etc_etchash::EpochSchedule;
    use etc_evm::EtcEvmConfig;
    use reth_e2e_test_utils::wallet::test_signer;
    use reth_ethereum_primitives::{Block, BlockBody, Receipt, TransactionSigned};
    use reth_evm::{EvmEnvFor, TxEnvFor};
    use reth_primitives_traits::{Recovered, RecoveredBlock, SealedBlock, SealedHeader};
    use reth_rpc_convert::{
        transaction::ConvertReceiptInput, FromConsensusHeader, FromConsensusTx, RpcHeader, RpcLog,
        RpcReceipt, RpcTransaction, RpcTxReq,
    };
    use serde_json::json;
    use std::sync::Arc;

    const HEAD: u64 = 5;
    const MINER: Address = address!("0x00000000000000000000000000000000000000aa");

    /// A converter with Reth's default transaction and header conversion; the rest is unused.
    #[derive(Debug, Clone)]
    struct TestConverter;

    #[derive(Debug, thiserror::Error)]
    #[error("unused in these tests")]
    struct TestError;

    impl From<TestError> for ErrorObjectOwned {
        fn from(err: TestError) -> Self {
            internal(err)
        }
    }

    impl RpcConvert for TestConverter {
        type Primitives = EthPrimitives;
        type Evm = EtcEvmConfig;
        type Network = Ethereum;
        type Error = TestError;

        fn fill(
            &self,
            tx: Recovered<TransactionSigned>,
            tx_info: TransactionInfo,
        ) -> Result<RpcTransaction<Ethereum>, TestError> {
            let (tx, signer) = tx.into_parts();
            Ok(FromConsensusTx::from_consensus_tx(tx, signer, tx_info).unwrap())
        }

        fn build_simulate_v1_transaction(
            &self,
            _: RpcTxReq<Ethereum>,
        ) -> Result<TransactionSigned, TestError> {
            Err(TestError)
        }

        fn tx_env(
            &self,
            _: RpcTxReq<Ethereum>,
            _: &EvmEnvFor<EtcEvmConfig>,
        ) -> Result<TxEnvFor<EtcEvmConfig>, TestError> {
            Err(TestError)
        }

        fn convert_log(
            &self,
            _: Log,
            _: &Receipt,
            _: &SealedHeader,
        ) -> Result<RpcLog<Ethereum>, TestError> {
            Err(TestError)
        }

        fn convert_receipts(
            &self,
            _: Vec<ConvertReceiptInput<'_, EthPrimitives>>,
        ) -> Result<Vec<RpcReceipt<Ethereum>>, TestError> {
            Err(TestError)
        }

        fn convert_receipts_with_block(
            &self,
            _: Vec<ConvertReceiptInput<'_, EthPrimitives>>,
            _: &SealedBlock<Block>,
        ) -> Result<Vec<RpcReceipt<Ethereum>>, TestError> {
            Err(TestError)
        }

        fn convert_header(
            &self,
            header: SealedHeader,
            block_size: Option<usize>,
        ) -> Result<RpcHeader<Ethereum>, TestError> {
            Ok(FromConsensusHeader::from_consensus_header(header, block_size))
        }
    }

    /// Stands in for Reth: echoes the method and parameters, with a sealed-looking header.
    fn reth() -> Methods {
        let mut module = RpcModule::new(());
        for method in [GET_BLOCK_BY_NUMBER, GET_HEADER_BY_NUMBER] {
            module
                .register_method(method, move |params, _, _| {
                    let params: Value = params.parse().unwrap();
                    json!({
                        "method": method,
                        "params": params,
                        "number": format!("{HEAD:#x}"),
                        "hash": B256::repeat_byte(1),
                        "totalDifficulty": "0x10",
                    })
                })
                .unwrap();
        }
        module.into()
    }

    fn transfer(nonce: u64) -> Recovered<TransactionSigned> {
        let signer = test_signer(0);
        let mut tx = TxLegacy {
            chain_id: Some(63),
            nonce,
            gas_price: 1_000_000_000,
            gas_limit: 21_000,
            to: TxKind::Call(address!("0x00000000000000000000000000000000000000bb")),
            value: U256::from(1),
            input: Bytes::new(),
        };
        let signature = signer.sign_transaction_sync(&mut tx).unwrap();
        Recovered::new_unchecked(
            TransactionSigned::Legacy(tx.into_signed(signature)),
            signer.address(),
        )
    }

    fn uncle(extra: u8) -> Header {
        Header { number: HEAD - 1, extra_data: Bytes::from(vec![extra]), ..Default::default() }
    }

    /// A template on head [`HEAD`] with two transactions and two uncles.
    fn template() -> Template {
        let (transactions, senders): (Vec<_>, Vec<_>) =
            [transfer(0), transfer(1)].into_iter().map(Recovered::into_parts).unzip();
        let header = Header {
            number: HEAD + 1,
            difficulty: U256::from(131_072),
            beneficiary: MINER,
            ..Default::default()
        };
        let body = BlockBody { transactions, ommers: vec![uncle(1), uncle(2)], withdrawals: None };
        Arc::new(RecoveredBlock::new_unhashed(Block { header, body }, senders))
    }

    fn module_with(template: Option<Template>) -> RpcModule<()> {
        pending_block_module(reth(), watch::channel(template).1, TestConverter)
    }

    async fn call(module: &RpcModule<()>, method: &str, params: Value) -> Value {
        let params = params.as_array().unwrap().clone();
        module.call::<_, Value>(method, params).await.unwrap()
    }

    #[tokio::test]
    async fn pending_with_a_template_has_null_hash_nonce_miner_and_total_difficulty() {
        let module = module_with(Some(template()));
        let block = call(&module, GET_BLOCK_BY_NUMBER, json!(["pending", false])).await;
        for field in UNSEALED_FIELDS {
            assert_eq!(block.get(field), Some(&Value::Null), "{field}");
        }
    }

    #[tokio::test]
    async fn pending_has_the_real_difficulty_and_number_head_plus_one() {
        let module = module_with(Some(template()));
        let latest = call(&module, GET_BLOCK_BY_NUMBER, json!(["latest", false])).await;
        let pending = call(&module, GET_BLOCK_BY_NUMBER, json!(["pending", false])).await;
        assert_eq!(latest["number"], json!(format!("{HEAD:#x}")));
        assert_eq!(pending["number"], json!(format!("{:#x}", HEAD + 1)));
        assert_eq!(pending["difficulty"], json!("0x20000"));
    }

    #[tokio::test]
    async fn pending_lists_the_templates_transactions_and_uncles() {
        let template = template();
        let module = module_with(Some(template.clone()));
        let block = call(&module, GET_BLOCK_BY_NUMBER, json!(["pending", false])).await;
        let transactions: Vec<_> =
            template.body().transactions.iter().map(|tx| *tx.hash()).collect();
        let uncles: Vec<_> = template.body().ommers.iter().map(Header::hash_slow).collect();
        assert_eq!(block["transactions"], json!(transactions));
        assert_eq!(block["uncles"], json!(uncles));
        assert_eq!(uncles.len(), 2);
    }

    #[tokio::test]
    async fn pending_without_a_template_is_forwarded() {
        let module = module_with(None);
        let block = call(&module, GET_BLOCK_BY_NUMBER, json!(["pending", true])).await;
        assert_eq!(block["method"], json!(GET_BLOCK_BY_NUMBER));
        assert_eq!(block["params"], json!(["pending", true]));
        assert_eq!(block["hash"], json!(B256::repeat_byte(1)));
    }

    #[tokio::test]
    async fn latest_is_forwarded_untouched() {
        let module = module_with(Some(template()));
        let params = vec![json!("latest"), json!(false)];
        let wrapped = module.call::<_, Box<RawValue>>(GET_BLOCK_BY_NUMBER, params.clone()).await;
        let direct = reth().call::<_, Box<RawValue>>(GET_BLOCK_BY_NUMBER, params).await;
        assert_eq!(wrapped.unwrap().get(), direct.unwrap().get());
    }

    #[tokio::test]
    async fn header_by_number_pending_follows_the_same_rule() {
        let module = module_with(Some(template()));
        let header = call(&module, GET_HEADER_BY_NUMBER, json!(["pending"])).await;
        for field in UNSEALED_FIELDS {
            assert_eq!(header.get(field), Some(&Value::Null), "{field}");
        }
        assert_eq!(header["number"], json!(format!("{:#x}", HEAD + 1)));
        assert_eq!(header["difficulty"], json!("0x20000"));
        let latest = call(&module, GET_HEADER_BY_NUMBER, json!(["latest"])).await;
        assert_eq!(latest["method"], json!(GET_HEADER_BY_NUMBER));
        assert_eq!(latest["params"], json!(["latest"]));
        let without_template = module_with(None);
        let forwarded = call(&without_template, GET_HEADER_BY_NUMBER, json!(["pending"])).await;
        assert_eq!(forwarded["method"], json!(GET_HEADER_BY_NUMBER));
    }

    #[tokio::test]
    async fn pending_full_transactions_carry_the_computed_block_hash() {
        let template = template();
        let module = module_with(Some(template.clone()));
        let block = call(&module, GET_BLOCK_BY_NUMBER, json!(["pending", true])).await;
        assert_eq!(block["hash"], Value::Null);
        let transactions = block["transactions"].as_array().unwrap();
        assert_eq!(transactions.len(), 2);
        for (index, tx) in transactions.iter().enumerate() {
            assert_eq!(tx["blockHash"], json!(template.hash()));
            assert_eq!(tx["blockNumber"], json!(format!("{:#x}", HEAD + 1)));
            assert_eq!(tx["transactionIndex"], json!(format!("{index:#x}")));
        }
    }

    #[tokio::test]
    async fn pending_reads_the_template_slot_with_no_work_published() {
        let registry = WorkRegistry::new(EpochSchedule::new(None));
        registry.publish_template(Some(template()));
        assert!(registry.subscribe_work().borrow().is_none());
        let module = pending_block_module(reth(), registry.subscribe_template(), TestConverter);
        let block = call(&module, GET_BLOCK_BY_NUMBER, json!(["pending", false])).await;
        assert_eq!(block["number"], json!(format!("{:#x}", HEAD + 1)));
        assert_eq!(block["hash"], Value::Null);
    }
}
