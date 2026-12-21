//! RPC add-ons: `totalDifficulty` in block and header responses ([`EtcEthApiBuilder`] with
//! [`EtcHeaderConverter`], which asks the [`TdStore`]), `net_version` ([`net_version_module`]),
//! the `eip158Block` of `debug_chainConfig` and `admin_nodeInfo` ([`correct_chain_config`]),
//! `eth_syncing` ([`syncing_module`]) and side blocks by hash ([`block_by_hash_module`]).
//!
//! Design: `README.md`, section "RPC"; `docs/architecture/README.md`, section "How Retc plugs
//! into Reth" (RPC add-ons).

use alloy_consensus::Header;
use alloy_network::Ethereum;
use alloy_primitives::{B256, U256, U64};
use etc_chainspec::EtcChainSpec;
use etc_engine::td::TdStore;
use etc_sync::{local::RecentBlocks, report::SyncView};
use jsonrpsee::{
    core::{params::ArrayParams, server::MethodsError, RegisterMethodError},
    rpc_params,
    types::{error::INTERNAL_ERROR_CODE, ErrorObjectOwned},
    Methods, RpcModule,
};
use reth_ethereum_primitives::{Block, EthPrimitives};
use reth_evm::ConfigureEvm;
use reth_node_api::{FullNodeComponents, FullNodeTypes, NodeTypes};
use reth_node_builder::rpc::{EthApiBuilder, EthApiCtx, RpcNodeCoreFor};
use reth_primitives_traits::{RecoveredBlock, SealedHeader};
use reth_provider::{
    BlockHashReader, BlockNumReader, DatabaseProviderFactory, HeaderProvider, ProviderError,
};
use reth_rpc::EthApi;
use reth_rpc_builder::TransportRpcModules;
use reth_rpc_convert::{
    transaction::HeaderConverter, FromConsensusHeader, RpcConvert, RpcConverter,
};
use reth_rpc_eth_api::{helpers::pending_block::BuildPendingEnv, RpcHeader};
use reth_rpc_eth_types::{error::FromEvmError, receipt::EthReceiptConverter, EthApiError};
use reth_rpc_server_types::RethRpcModule;
use serde_json::{json, Value};
use tokio::sync::watch;

/// `net_version` answers the network id (1 for classic, 7 for mordor), the one the `eth` `Status`
/// handshake carries; Reth's own method answers the chain id (61 or 63). Installed with
/// `RpcAddOns::extend_rpc_modules`, replacing Reth's method on every transport that serves `net`.
pub fn net_version_module(network_id: u64) -> RpcModule<()> {
    let mut module = RpcModule::new(());
    module
        .register_method("net_version", move |_, _, _| network_id.to_string())
        .expect("a method registered once in a new module");
    module
}

/// Where Reth's answer to a chain config method holds the chain config: `debug_chainConfig`
/// answers it, `admin_nodeInfo` has it under the `eth` protocol.
const DEBUG_CHAIN_CONFIG: (&str, &str) = ("debug_chainConfig", "");
const ADMIN_NODE_INFO: (&str, &str) = ("admin_nodeInfo", "/protocols/eth/config");

/// Makes `debug_chainConfig` and `admin_nodeInfo` report `eip158Block` at `eip158_block`, the
/// Atlantis block (`None` when Atlantis is never), on every transport that serves them. Reth
/// derives `eip155Block` and `eip158Block` from the one fork `SpuriousDragon`, which Retc
/// registers at Die Hard, but ETC adopted EIP-161 and EIP-170 at Atlantis. Each method is
/// replaced by one that calls Reth's own and sets that one field.
pub fn correct_chain_config(
    modules: &mut TransportRpcModules,
    eip158_block: Option<u64>,
) -> Result<(), RegisterMethodError> {
    for (namespace, (method, config_at)) in
        [(RethRpcModule::Debug, DEBUG_CHAIN_CONFIG), (RethRpcModule::Admin, ADMIN_NODE_INFO)]
    {
        let reth = modules.methods_by(|name| name == method);
        if reth.method_names().next().is_none() {
            continue;
        }
        let module = chain_config_module(method, config_at, reth, eip158_block);
        modules.add_or_replace_if_module_configured(namespace, module)?;
    }
    Ok(())
}

/// A module with the one method `method`: Reth's answer, `reth`, with `eip158Block` of the chain
/// config at the JSON pointer `config_at` set to `eip158_block`, or removed when `None`. An
/// answer without a chain config (a node without the `eth` protocol) is left as it is.
fn chain_config_module(
    method: &'static str,
    config_at: &'static str,
    reth: Methods,
    eip158_block: Option<u64>,
) -> RpcModule<()> {
    let mut module = RpcModule::new(reth);
    module
        .register_async_method(method, move |_, reth, _| async move {
            let mut answer = forward(&reth, method, ArrayParams::new()).await?;
            if let Some(config) = answer.pointer_mut(config_at).and_then(Value::as_object_mut) {
                match eip158_block {
                    Some(block) => config.insert("eip158Block".to_owned(), block.into()),
                    None => config.remove("eip158Block"),
                };
            }
            Ok::<_, ErrorObjectOwned>(answer)
        })
        .expect("a method registered once in a new module");
    module.remove_context()
}

/// Blocks the head may lag the best known block by while `eth_syncing` answers `false`.
const SYNCED_DISTANCE: u64 = 8;

/// `eth_syncing`: `false` unless the driver syncs (a sync target or a walk) towards a block more
/// than 8 above the head, when it is Reth's answer (or the head, if Reth says `false`) with that
/// block as `highestBlock`. Reth's own flag stays up after a backfill until a block is followed
/// live.
pub fn syncing_module<P>(
    reth: Methods,
    view: watch::Receiver<SyncView>,
    provider: P,
) -> RpcModule<()>
where
    P: BlockNumReader + Send + Sync + 'static,
{
    let mut module = RpcModule::new((reth, view, provider));
    module
        .register_async_method("eth_syncing", |_, ctx, _| async move {
            let (reth, view, provider) = &*ctx;
            let best = {
                let view = view.borrow();
                view.best_known().filter(|_| view.target.is_some() || view.walk.is_some())
            };
            let head = provider.best_block_number().map_err(internal)?;
            let Some(best) = best.filter(|best| *best > head.saturating_add(SYNCED_DISTANCE))
            else {
                return Ok(Value::Bool(false));
            };
            let mut answer = forward(reth, "eth_syncing", ArrayParams::new()).await?;
            if !answer.is_object() {
                let head = U64::from(head);
                answer = json!({ "startingBlock": head, "currentBlock": head });
            }
            answer["highestBlock"] = json!(U64::from(best));
            Ok::<_, ErrorObjectOwned>(answer)
        })
        .expect("a method registered once in a new module");
    module.remove_context()
}

/// `eth_getBlockByHash`: Reth's answer, else the block `recent` holds, answered by `convert`:
/// Reth's provider does not see the side blocks of the engine.
pub fn block_by_hash_module<F>(reth: Methods, recent: RecentBlocks, convert: F) -> RpcModule<()>
where
    F: Fn(&RecoveredBlock<Block>, bool) -> Result<Value, ErrorObjectOwned> + Send + Sync + 'static,
{
    let mut module = RpcModule::new((reth, recent, convert));
    module
        .register_async_method("eth_getBlockByHash", |params, ctx, _| async move {
            let (reth, recent, convert) = &*ctx;
            let (hash, full): (B256, bool) = params.parse()?;
            let answer = forward(reth, "eth_getBlockByHash", rpc_params![hash, full]).await?;
            match recent.get(hash).filter(|_| answer.is_null()) {
                Some(block) => convert(&block, full),
                None => Ok(answer),
            }
        })
        .expect("a method registered once in a new module");
    module.remove_context()
}

/// Reth's answer to `method`.
async fn forward(
    reth: &Methods,
    method: &str,
    params: ArrayParams,
) -> Result<Value, ErrorObjectOwned> {
    reth.call(method, params).await.map_err(|err| match err {
        MethodsError::JsonRpc(err) => err,
        err => internal(err),
    })
}

fn internal(err: impl ToString) -> ErrorObjectOwned {
    ErrorObjectOwned::owned(INTERNAL_ERROR_CODE, err.to_string(), None::<()>)
}

/// The RPC converter of the ETC node: Ethereum's with [`EtcHeaderConverter`].
pub type EtcRpcConverter<N> = RpcConverter<
    Ethereum,
    <N as FullNodeComponents>::Evm,
    EthReceiptConverter<EtcChainSpec>,
    EtcHeaderConverter<<N as FullNodeTypes>::Provider>,
>;

/// The `eth` API of the ETC node.
pub type EtcEthApi<N> = EthApi<RpcNodeCoreFor<N>, EtcRpcConverter<N>>;

/// Builds the `eth` API with `totalDifficulty` filled from the [`TdStore`]. Drop-in for
/// `EthereumEthApiBuilder` in `EthereumAddOns`.
#[derive(Debug, Default, Clone, Copy)]
#[non_exhaustive]
pub struct EtcEthApiBuilder {
    /// The first gas price suggestion of Reth's oracle when `--gpo.default-suggested-fee` is not
    /// given. `None` leaves Reth's own default.
    pub default_suggested_fee: Option<U256>,
}

impl EtcEthApiBuilder {
    /// Creates a builder whose oracle starts from `default_suggested_fee` unless the operator
    /// gave `--gpo.default-suggested-fee`.
    pub const fn new(default_suggested_fee: Option<U256>) -> Self {
        Self { default_suggested_fee }
    }
}

impl<N> EthApiBuilder<N> for EtcEthApiBuilder
where
    N: FullNodeComponents<
        Types: NodeTypes<ChainSpec = EtcChainSpec, Primitives = EthPrimitives>,
        Evm: ConfigureEvm<NextBlockEnvCtx: BuildPendingEnv<Header>>,
    >,
    EtcRpcConverter<N>: RpcConvert<
        Primitives = EthPrimitives,
        Error = EthApiError,
        Network = Ethereum,
        Evm = N::Evm,
    >,
    EthApiError: FromEvmError<N::Evm>,
{
    type EthApi = EtcEthApi<N>;

    async fn build_eth_api(self, ctx: EthApiCtx<'_, N>) -> eyre::Result<Self::EthApi> {
        let td = TdStore::new(ctx.components.provider().clone());
        let mut oracle = ctx.config.gas_oracle;
        oracle.default_suggested_fee = oracle.default_suggested_fee.or(self.default_suggested_fee);
        Ok(ctx
            .eth_api_builder()
            .gas_oracle_config(oracle)
            .map_converter(|converter| {
                converter.with_network().with_header_converter(EtcHeaderConverter::new(td))
            })
            .build())
    }
}

/// Converts consensus headers to RPC headers with `totalDifficulty` from the [`TdStore`]: the
/// stored value, else the one computed from the parent's, so the newest canonical blocks have it
/// before the indexer reaches them. Unknown gets `None`, which is what Reth reports for every
/// header.
#[derive(Debug, Clone)]
pub struct EtcHeaderConverter<P> {
    td: TdStore<P>,
}

impl<P> EtcHeaderConverter<P> {
    /// Creates a converter reading total difficulties from `td`.
    pub const fn new(td: TdStore<P>) -> Self {
        Self { td }
    }
}

impl<P> HeaderConverter<Header, RpcHeader<Ethereum>> for EtcHeaderConverter<P>
where
    P: DatabaseProviderFactory
        + HeaderProvider
        + BlockHashReader
        + BlockNumReader
        + Clone
        + Send
        + Sync
        + Unpin
        + 'static,
{
    type Err = ProviderError;

    /// Converts `header` and fills `totalDifficulty`. A synchronous trait method that Reth calls
    /// inline from async handlers: it does a fixed number of point reads on the calling thread and
    /// never writes or takes a lock. There is no `EthApi` here to hand the read to a blocking task.
    fn convert_header(
        &self,
        header: SealedHeader<Header>,
        block_size: Option<usize>,
    ) -> Result<RpcHeader<Ethereum>, ProviderError> {
        let total_difficulty = self.td.header_td_or_compute(header.hash())?;
        let mut rpc_header = RpcHeader::<Ethereum>::from_consensus_header(header, block_size);
        rpc_header.total_difficulty = total_difficulty;
        Ok(rpc_header)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use etc_chainspec::{EtcHardforks, CLASSIC, MORDOR};
    use etc_engine::test_utils::{chain, insert_canonical, test_store};
    use etc_sync::report::{BestPeer, TargetView};
    use std::sync::Arc;

    #[tokio::test]
    async fn net_version_answers_the_network_id_as_a_decimal_string() {
        for (spec, id) in [(&*CLASSIC, "1"), (&*MORDOR, "7")] {
            let module = net_version_module(spec.network_id());
            let params = jsonrpsee::rpc_params![];
            let version: String = module.call("net_version", params).await.unwrap();
            assert_eq!(version, id);
        }
    }

    /// A module with `method` answering `answer`, as Reth's implementation stands in the tests.
    fn reth_method(method: &'static str, answer: Value) -> Methods {
        let mut module = RpcModule::new(());
        module.register_method(method, move |_, _, _| answer.clone()).unwrap();
        module.into()
    }

    async fn call(module: &RpcModule<()>, method: &str) -> Value {
        module.call(method, jsonrpsee::rpc_params![]).await.unwrap()
    }

    /// The part of Reth's answer that holds the chain config, Die Hard in both fields.
    fn config() -> Value {
        serde_json::json!({
            "chainId": 61,
            "eip155Block": 3_000_000,
            "eip158Block": 3_000_000,
            "byzantiumBlock": 8_772_000,
        })
    }

    #[tokio::test]
    async fn debug_chain_config_is_reths_answer_with_eip158_at_atlantis() {
        let method = "debug_chainConfig";
        let reth = reth_method(method, config());
        let module = chain_config_module(method, "", reth.clone(), Some(8_772_000));
        let mut expected = config();
        expected["eip158Block"] = 8_772_000.into();
        assert_eq!(call(&module, method).await, expected);

        // Atlantis never: the field is not reported.
        let module = chain_config_module(method, "", reth, None);
        let mut expected = config();
        expected.as_object_mut().unwrap().remove("eip158Block");
        assert_eq!(call(&module, method).await, expected);
    }

    #[tokio::test]
    async fn admin_node_info_is_reths_answer_with_eip158_at_atlantis_in_the_eth_protocol() {
        let method = "admin_nodeInfo";
        let info = |config: Value| {
            serde_json::json!({
                "id": "ab",
                "name": "Retc",
                "protocols": { "eth": { "network": 1, "config": config, "head": "0x01" } },
            })
        };
        let module = chain_config_module(
            method,
            "/protocols/eth/config",
            reth_method(method, info(config())),
            Some(8_772_000),
        );
        let mut patched = config();
        patched["eip158Block"] = 8_772_000.into();
        assert_eq!(call(&module, method).await, info(patched));

        // A node without the `eth` protocol has no chain config: the answer is Reth's.
        let without = serde_json::json!({ "id": "ab", "protocols": {} });
        let module = chain_config_module(
            method,
            "/protocols/eth/config",
            reth_method(method, without.clone()),
            Some(8_772_000),
        );
        assert_eq!(call(&module, method).await, without);
    }

    #[tokio::test]
    async fn an_error_of_reths_method_is_the_error_of_the_replacement() {
        let method = "admin_nodeInfo";
        let mut module = RpcModule::new(());
        module
            .register_method(method, |_, _, _| {
                Err::<Value, _>(ErrorObjectOwned::owned(-32000, "no network", None::<()>))
            })
            .unwrap();
        let module = chain_config_module(method, "", module.into(), Some(1));
        let err = module.call::<_, Value>(method, jsonrpsee::rpc_params![]).await.unwrap_err();
        assert!(err.to_string().contains("no network"), "{err}");
    }

    #[tokio::test]
    async fn eth_syncing_is_false_unless_the_driver_syncs_more_than_eight_blocks_ahead() {
        let (factory, _) = test_store();
        insert_canonical(&factory, &chain(None, &[100; 3], 0));
        let stages = serde_json::json!({ "currentBlock": "0x2", "highestBlock": "0x2" });
        let (view, rx) = watch::channel(SyncView::default());
        let module =
            syncing_module(reth_method("eth_syncing", stages), rx.clone(), factory.clone());
        let idle = syncing_module(reth_method("eth_syncing", false.into()), rx, factory);
        // A peer far ahead and no sync, as after a backfill: Reth's flag alone says syncing.
        let best = BestPeer { hash: B256::ZERO, td: U256::ZERO, number: Some(100) };
        view.send_modify(|view| view.best = Some(best));
        assert_eq!(call(&module, "eth_syncing").await, false);
        // A target 8 blocks above the head of block 2, then 9.
        view.send_modify(|view| {
            view.best = None;
            view.target = Some(TargetView { head: 10, from: 2, chunk: false });
        });
        assert_eq!(call(&module, "eth_syncing").await, false);
        view.send_modify(|view| view.target = Some(TargetView { head: 11, from: 2, chunk: false }));
        let expected = serde_json::json!({ "currentBlock": "0x2", "highestBlock": "0xb" });
        assert_eq!(call(&module, "eth_syncing").await, expected);
        let expected = serde_json::json!({
            "startingBlock": "0x2",
            "currentBlock": "0x2",
            "highestBlock": "0xb",
        });
        assert_eq!(call(&idle, "eth_syncing").await, expected);
    }

    #[tokio::test]
    async fn eth_get_block_by_hash_answers_a_recent_block_reths_provider_does_not_see() {
        let recent = RecentBlocks::default();
        let header = Header { number: 7, ..Default::default() };
        let block = Block { header, body: Default::default() };
        let block = RecoveredBlock::new_unhashed(block, vec![]);
        let hash = block.hash();
        recent.insert(Arc::new(block));
        let convert = |block: &RecoveredBlock<Block>, full: bool| {
            Ok(serde_json::json!({ "number": block.header().number, "full": full }))
        };
        let by_hash = |answer: Value| {
            let reth = reth_method("eth_getBlockByHash", answer);
            block_by_hash_module(reth, recent.clone(), convert)
        };
        let get = async |module: &RpcModule<()>, hash: B256| -> Value {
            module.call("eth_getBlockByHash", jsonrpsee::rpc_params![hash, true]).await.unwrap()
        };
        let module = by_hash(Value::Null);
        assert_eq!(get(&module, hash).await, serde_json::json!({ "number": 7, "full": true }));
        assert_eq!(get(&module, B256::repeat_byte(1)).await, Value::Null);
        // Reth's answer, when it has one.
        let canonical = serde_json::json!({ "number": "0x7" });
        assert_eq!(get(&by_hash(canonical.clone()), hash).await, canonical);
    }

    #[test]
    fn header_conversion_fills_stored_or_computed_total_difficulty() {
        let (factory, store) = test_store();
        let headers = chain(None, &[100; 3], 0);
        insert_canonical(&factory, &headers);
        assert_eq!(store.index_canonical(2).unwrap().map(|i| i.blocks), Some(0..=1));
        let converter = EtcHeaderConverter::new(store);

        // Stored.
        let rpc_header = converter.convert_header(headers[1].clone(), Some(540)).unwrap();
        assert_eq!(rpc_header.hash, headers[1].hash());
        assert_eq!(rpc_header.inner, *headers[1].header());
        assert_eq!(rpc_header.total_difficulty, Some(U256::from(200)));
        assert_eq!(rpc_header.size, Some(U256::from(540)));

        // Not indexed yet, but the parent is: computed, like the head of the `Status` handshake.
        let rpc_header = converter.convert_header(headers[2].clone(), None).unwrap();
        assert_eq!(rpc_header.total_difficulty, Some(U256::from(300)));
        assert_eq!(rpc_header.size, None);

        // Unknown parent.
        let unknown = chain(Some(&headers[2]), &[100; 2], 1).remove(1);
        let rpc_header = converter.convert_header(unknown, None).unwrap();
        assert_eq!(rpc_header.total_difficulty, None);
    }
}
