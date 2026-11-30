//! The mining RPC methods: the six `eth_*` ones Reth stubs, `eth_getHashrate` and
//! `eth_etherbase` and `miner_setGasPrice`, as modules the node installs
//! over Reth's stubs.

use crate::{
    hashrate::HashrateTable, submit::Submitter, work::WorkRegistry, MinerGasPrice, MiningHandle,
};
use alloy_primitives::{Address, B256, B64, U128, U64};
use jsonrpsee::{
    types::{error::INVALID_PARAMS_CODE, ErrorObject, ErrorObjectOwned},
    RpcModule,
};
use reth_transaction_pool::{LocalTransactionConfig, TransactionPool};
use std::{
    sync::{Arc, Mutex},
    time::Instant,
};
use tokio::sync::watch;
use tracing::debug;

/// The error text of `eth_coinbase` without an etherbase.
pub const NO_ETHERBASE_MESSAGE: &str = "etherbase must be explicitly specified";

/// The generic server error code the reference behaviour answers these errors with.
const SERVER_ERROR_CODE: i32 = -32000;

/// What `eth_getWork` answers to parameters, as invalid parameters.
const TOO_MANY_ARGUMENTS: &str = "too many arguments, want at most 0";

/// What the mining methods read and write. Cheap to clone; clones share the same state.
#[derive(Debug)]
pub struct MiningRpc<Pool> {
    ctx: Arc<Context<Pool>>,
}

impl<Pool> Clone for MiningRpc<Pool> {
    fn clone(&self) -> Self {
        Self { ctx: self.ctx.clone() }
    }
}

#[derive(Debug)]
struct Context<Pool> {
    registry: WorkRegistry,
    submitter: Submitter,
    hashrate: HashrateTable,
    mining: watch::Receiver<bool>,
    etherbase: Option<Address>,
    price: MinerGasPrice,
    /// Makes the read-compare-store of `miner_setGasPrice` atomic across concurrent calls.
    price_update: Mutex<()>,
    pool: Pool,
    local: LocalTransactionConfig,
}

impl<Pool> MiningRpc<Pool>
where
    Pool: TransactionPool + 'static,
{
    /// The methods over the service behind `handle`; `pool` and `local` are what
    /// `miner_setGasPrice` prunes.
    pub fn new(handle: &MiningHandle, pool: Pool, local: LocalTransactionConfig) -> Self {
        let ctx = Context {
            registry: handle.registry.clone(),
            submitter: handle.submitter.clone(),
            hashrate: handle.hashrate.clone(),
            mining: handle.mining.clone(),
            etherbase: handle.etherbase,
            price: handle.price.clone(),
            price_update: Mutex::new(()),
            pool,
            local,
        };
        Self { ctx: Arc::new(ctx) }
    }

    /// `eth_getWork`, `eth_submitWork`, `eth_submitHashrate`, `eth_hashrate`, `eth_getHashrate`,
    /// `eth_mining`, `eth_coinbase` and `eth_etherbase`.
    pub fn eth_module(&self) -> RpcModule<()> {
        let mut module = RpcModule::new(self.ctx.clone());
        register_work_methods(&mut module);
        // A hex quantity, unlike `eth_getHashrate`.
        module
            .register_method("eth_hashrate", |_, ctx, _| {
                Ok::<_, ErrorObjectOwned>(U64::from(ctx.hashrate.total()))
            })
            .expect("a method registered once in a new module");
        module
            .register_method("eth_getHashrate", |_, ctx, _| {
                Ok::<_, ErrorObjectOwned>(ctx.hashrate.total())
            })
            .expect("a method registered once in a new module");
        module
            .register_method("eth_mining", |_, ctx, _| *ctx.mining.borrow())
            .expect("a method registered once in a new module");
        for name in ["eth_coinbase", "eth_etherbase"] {
            module
                .register_method(name, |_, ctx, _| {
                    ctx.etherbase.ok_or_else(|| server_error(NO_ETHERBASE_MESSAGE))
                })
                .expect("a method registered once in a new module");
        }
        module.remove_context()
    }

    /// `miner_setGasPrice`.
    pub fn miner_module(&self) -> RpcModule<()> {
        let mut module = RpcModule::new(self.ctx.clone());
        module
            .register_method("miner_setGasPrice", |params, ctx, _| {
                let price: U128 = params.one()?;
                ctx.set_gas_price(price.to::<u128>());
                Ok::<_, ErrorObjectOwned>(true)
            })
            .expect("a method registered once in a new module");
        module.remove_context()
    }
}

impl<Pool: TransactionPool> Context<Pool> {
    /// Stores `new` and, when it is higher, drops the pool's non-local transactions that pay less.
    /// Only those go: the pool parks their senders' later transactions behind the nonce gap.
    fn set_gas_price(&self, new: u128) {
        let _guard = self.price_update.lock().unwrap_or_else(|e| e.into_inner());
        let old = self.price.get();
        self.price.set(new);
        if new <= old {
            return;
        }
        let all = self.pool.all_transactions();
        let below: Vec<_> = all
            .pending
            .iter()
            .chain(&all.queued)
            .filter(|tx| {
                self.price.excludes(&tx.transaction, self.local.is_local(tx.origin, &tx.sender()))
            })
            .map(|tx| *tx.hash())
            .collect();
        let removed = self.pool.remove_transactions(below).len();
        debug!(target: "etc::mining", new, removed, "miner gas price raised");
    }
}

/// Registers `eth_getWork`, `eth_submitWork` and `eth_submitHashrate` on `module`.
fn register_work_methods<Pool>(module: &mut RpcModule<Arc<Context<Pool>>>)
where
    Pool: TransactionPool + 'static,
{
    module
        .register_method("eth_getWork", |params, ctx, _| {
            if params.sequence().next::<serde_json::Value>().is_ok() {
                return Err(ErrorObject::owned(INVALID_PARAMS_CODE, TOO_MANY_ARGUMENTS, None::<()>));
            }
            ctx.registry.get_work().map_err(server_error)
        })
        .expect("a method registered once in a new module");
    module
        .register_async_method("eth_submitWork", |params, ctx, _| async move {
            let (nonce, pow_hash, mix_hash): (B64, B256, B256) = params.parse()?;
            Ok::<_, ErrorObjectOwned>(ctx.submitter.submit(pow_hash, nonce, mix_hash).await)
        })
        .expect("a method registered once in a new module");
    module
        .register_method("eth_submitHashrate", |params, ctx, _| {
            // A `U64` takes a quantity or a JSON number and refuses a larger rate as invalid
            // parameters.
            let (rate, id): (U64, B256) = params.parse()?;
            ctx.hashrate.submit(id, rate.to::<u64>(), Instant::now());
            Ok::<_, ErrorObjectOwned>(true)
        })
        .expect("a method registered once in a new module");
}

fn server_error(message: &str) -> ErrorObjectOwned {
    ErrorObject::owned(SERVER_ERROR_CODE, message, None::<()>)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::work::{Template, NO_WORK_MESSAGE};
    use alloy_consensus::{Header, Transaction};
    use alloy_primitives::{address, U256};
    use etc_etchash::EpochSchedule;
    use reth_ethereum_primitives::Block;
    use reth_primitives_traits::RecoveredBlock;
    use reth_transaction_pool::{
        blobstore::InMemoryBlobStore,
        noop::MockTransactionValidator,
        test_utils::{MockOrdering, MockTransaction},
        Pool, PoolConfig, PoolTransaction, TransactionOrigin,
    };

    type TestPool =
        Pool<MockTransactionValidator<MockTransaction>, MockOrdering, InMemoryBlobStore>;

    const ETHERBASE: Address = address!("0x00000000000000000000000000000000000000c0");

    struct Fixture {
        rpc: MiningRpc<TestPool>,
        registry: WorkRegistry,
        hashrate: HashrateTable,
        price: MinerGasPrice,
        pool: TestPool,
        gate: watch::Sender<bool>,
        queued: crate::submit::QueuedSolutions,
    }

    fn fixture(
        etherbase: Option<Address>,
        local: LocalTransactionConfig,
        noverify: bool,
    ) -> Fixture {
        let registry = WorkRegistry::new(EpochSchedule::new(None));
        let (submitter, queued) = Submitter::for_tests(registry.clone(), noverify);
        let hashrate = HashrateTable::new();
        let price = MinerGasPrice::default();
        let pool = Pool::new(
            MockTransactionValidator::default(),
            MockOrdering::default(),
            InMemoryBlobStore::default(),
            PoolConfig { minimal_protocol_basefee: 1, ..Default::default() },
        );
        let (gate, mining) = watch::channel(false);
        let handle = MiningHandle {
            registry: registry.clone(),
            submitter,
            hashrate: hashrate.clone(),
            mining,
            etherbase,
            price: price.clone(),
        };
        let rpc = MiningRpc::new(&handle, pool.clone(), local);
        Fixture { rpc, registry, hashrate, price, pool, gate, queued }
    }

    fn plain() -> Fixture {
        fixture(Some(ETHERBASE), LocalTransactionConfig::default(), true)
    }

    fn template(number: u64, difficulty: u64) -> Template {
        let header = Header { number, difficulty: U256::from(difficulty), ..Default::default() };
        let block = Block { header, body: Default::default() };
        Arc::new(RecoveredBlock::new_unhashed(block, vec![]))
    }

    async fn call<T: jsonrpsee::core::DeserializeOwned + Clone>(
        module: &RpcModule<()>,
        method: &str,
        params: serde_json::Value,
    ) -> Result<T, ErrorObjectOwned> {
        match module.call::<_, T>(method, params.as_array().unwrap().as_slice()).await {
            Ok(value) => Ok(value),
            Err(jsonrpsee::core::server::MethodsError::JsonRpc(err)) => Err(err),
            Err(other) => panic!("not a call error: {other:?}"),
        }
    }

    #[tokio::test]
    async fn get_work_serves_the_current_work() {
        let f = plain();
        let work = f.registry.insert(template(255, 1000));
        f.registry.publish_work(Some(work));
        let got: serde_json::Value =
            call(&f.rpc.eth_module(), "eth_getWork", serde_json::json!([])).await.unwrap();
        let items = got.as_array().unwrap();
        assert_eq!(items.len(), 4);
        assert_eq!(items[0], serde_json::to_value(work.seal_hash).unwrap());
        let seed = EpochSchedule::new(None).seed_hash(255);
        assert_eq!(items[1], serde_json::to_value(seed).unwrap());
        assert_eq!(items[2], serde_json::to_value(work.to_rpc().target).unwrap());
        assert_eq!(items[3], "0xff");
    }

    #[tokio::test]
    async fn get_work_without_work_is_the_error_text() {
        let f = plain();
        let err =
            call::<serde_json::Value>(&f.rpc.eth_module(), "eth_getWork", serde_json::json!([]))
                .await
                .unwrap_err();
        assert_eq!(err.message(), NO_WORK_MESSAGE);
        assert_eq!(err.message(), "no mining work available yet");
    }

    #[tokio::test]
    async fn submit_work_for_unknown_work_is_false() {
        let f = plain();
        let params = serde_json::json!([B64::ZERO, B256::repeat_byte(1), B256::ZERO]);
        let got: bool = call(&f.rpc.eth_module(), "eth_submitWork", params).await.unwrap();
        assert!(!got);
        assert!(f.queued.all().is_empty());
    }

    #[tokio::test]
    async fn submit_work_for_kept_work_is_true_and_queued() {
        let f = plain();
        let work = f.registry.insert(template(1, 16));
        let nonce = B64::with_last_byte(9);
        let mix = B256::repeat_byte(3);
        let got: bool = call(
            &f.rpc.eth_module(),
            "eth_submitWork",
            serde_json::json!([nonce, work.seal_hash, mix]),
        )
        .await
        .unwrap();
        assert!(got);
        let queued = f.queued.all();
        assert_eq!((queued[0].number, queued[0].nonce, queued[0].mix_hash), (1, nonce, mix));
    }

    #[tokio::test]
    async fn submit_work_with_a_bad_seal_is_false_not_an_error() {
        let f = fixture(Some(ETHERBASE), LocalTransactionConfig::default(), false);
        let work = f.registry.insert(template(1, 16));
        let params = serde_json::json!([B64::with_last_byte(9), work.seal_hash, B256::ZERO]);
        let got: bool = call(&f.rpc.eth_module(), "eth_submitWork", params).await.unwrap();
        assert!(!got);
        assert!(f.queued.all().is_empty());
    }

    #[tokio::test]
    async fn submit_hashrate_answers_true_without_mining() {
        let f = plain();
        assert!(!*f.gate.borrow());
        let id = B256::repeat_byte(1);
        let got: bool =
            call(&f.rpc.eth_module(), "eth_submitHashrate", serde_json::json!(["0x64", id]))
                .await
                .unwrap();
        assert!(got);
        assert_eq!(f.hashrate.total(), 100);
    }

    #[tokio::test]
    async fn submit_hashrate_takes_a_json_number() {
        let f = plain();
        let id = B256::repeat_byte(1);
        let params = serde_json::json!([100, id]);
        assert!(call::<bool>(&f.rpc.eth_module(), "eth_submitHashrate", params).await.unwrap());
        assert_eq!(f.hashrate.total(), 100);
    }

    #[tokio::test]
    async fn get_work_with_parameters_is_invalid_params() {
        let f = plain();
        let params = serde_json::json!(["0x1"]);
        let err = call::<Vec<String>>(&f.rpc.eth_module(), "eth_getWork", params).await;
        assert_eq!(err.unwrap_err().code(), INVALID_PARAMS_CODE);
    }

    #[tokio::test]
    async fn submit_hashrate_over_u64_is_invalid_params() {
        let f = plain();
        let id = B256::repeat_byte(1);
        let max: bool = call(
            &f.rpc.eth_module(),
            "eth_submitHashrate",
            serde_json::json!(["0xffffffffffffffff", id]),
        )
        .await
        .unwrap();
        assert!(max);
        let err = call::<bool>(
            &f.rpc.eth_module(),
            "eth_submitHashrate",
            serde_json::json!(["0x10000000000000000", id]),
        )
        .await
        .unwrap_err();
        assert_eq!(err.code(), INVALID_PARAMS_CODE);
    }

    #[tokio::test]
    async fn hashrate_includes_the_local_rate() {
        let f = plain();
        f.hashrate.local_rate().set(40);
        f.hashrate.submit(B256::repeat_byte(1), 2, Instant::now());
        let got: U64 =
            call(&f.rpc.eth_module(), "eth_hashrate", serde_json::json!([])).await.unwrap();
        assert_eq!(got, U64::from(42));
    }

    #[tokio::test]
    async fn mining_follows_the_gate_receiver() {
        let f = plain();
        let module = f.rpc.eth_module();
        assert!(!call::<bool>(&module, "eth_mining", serde_json::json!([])).await.unwrap());
        f.gate.send_replace(true);
        assert!(call::<bool>(&module, "eth_mining", serde_json::json!([])).await.unwrap());
        f.gate.send_replace(false);
        assert!(!call::<bool>(&module, "eth_mining", serde_json::json!([])).await.unwrap());
    }

    #[tokio::test]
    async fn coinbase_answers_the_etherbase() {
        let f = plain();
        let got: Address =
            call(&f.rpc.eth_module(), "eth_coinbase", serde_json::json!([])).await.unwrap();
        assert_eq!(got, ETHERBASE);
    }

    #[tokio::test]
    async fn coinbase_without_etherbase_is_the_error() {
        let f = fixture(None, LocalTransactionConfig::default(), true);
        let err = call::<Address>(&f.rpc.eth_module(), "eth_coinbase", serde_json::json!([]))
            .await
            .unwrap_err();
        assert_eq!(err.message(), "etherbase must be explicitly specified");
    }

    #[tokio::test]
    async fn get_hashrate_is_the_total_as_a_plain_number() {
        let f = plain();
        f.hashrate.local_rate().set(40);
        f.hashrate.submit(B256::repeat_byte(1), 2, Instant::now());
        let got: serde_json::Value =
            call(&f.rpc.eth_module(), "eth_getHashrate", serde_json::json!([])).await.unwrap();
        assert_eq!(got, serde_json::json!(42));
    }

    #[tokio::test]
    async fn etherbase_answers_like_coinbase() {
        let f = plain();
        let got: Address =
            call(&f.rpc.eth_module(), "eth_etherbase", serde_json::json!([])).await.unwrap();
        assert_eq!(got, ETHERBASE);
        let f = fixture(None, LocalTransactionConfig::default(), true);
        let err = call::<Address>(&f.rpc.eth_module(), "eth_etherbase", serde_json::json!([]))
            .await
            .unwrap_err();
        assert_eq!(err.message(), NO_ETHERBASE_MESSAGE);
    }

    #[tokio::test]
    async fn set_gas_price_keeps_the_later_transactions_of_a_dropped_sender_queued() {
        let f = plain();
        let first = MockTransaction::legacy().with_gas_price(1);
        let second = first.next().with_gas_price(10);
        f.pool.add_transaction(TransactionOrigin::External, first.clone()).await.unwrap();
        f.pool.add_transaction(TransactionOrigin::External, second.clone()).await.unwrap();
        assert_eq!(f.pool.all_transactions().pending.len(), 2);

        let got: bool =
            call(&f.rpc.miner_module(), "miner_setGasPrice", serde_json::json!(["0x6"]))
                .await
                .unwrap();
        assert!(got);
        let all = f.pool.all_transactions();
        assert!(all.pending.is_empty());
        let queued: Vec<_> = all.queued.iter().map(|tx| *tx.hash()).collect();
        assert_eq!(queued, [*second.hash()]);
        assert!(!f.pool.contains(first.hash()));
    }

    async fn add(f: &Fixture, origin: TransactionOrigin, gas_price: u128) -> MockTransaction {
        let tx = MockTransaction::legacy().with_gas_price(gas_price);
        f.pool.add_transaction(origin, tx.clone()).await.unwrap();
        tx
    }

    fn kept(f: &Fixture) -> Vec<u128> {
        let all = f.pool.all_transactions();
        let mut prices: Vec<_> = all
            .pending
            .iter()
            .chain(&all.queued)
            .map(|tx| tx.transaction.priority_fee_or_price())
            .collect();
        prices.sort();
        prices
    }

    #[tokio::test]
    async fn set_gas_price_removes_remote_below_and_keeps_local() {
        let by_address = MockTransaction::legacy().with_gas_price(3);
        let mut local = LocalTransactionConfig::default();
        local.local_addresses.insert(by_address.sender());
        let f = fixture(Some(ETHERBASE), local, true);
        add(&f, TransactionOrigin::External, 1).await;
        add(&f, TransactionOrigin::External, 5).await;
        // Exactly the new price stays.
        add(&f, TransactionOrigin::External, 6).await;
        add(&f, TransactionOrigin::External, 10).await;
        // A nonce gap puts it in the queued sub-pool.
        let gapped = MockTransaction::legacy().with_nonce(3).with_gas_price(4);
        f.pool.add_transaction(TransactionOrigin::External, gapped).await.unwrap();
        assert_eq!(f.pool.all_transactions().queued.len(), 1);
        // Local by origin and local by address.
        add(&f, TransactionOrigin::Local, 2).await;
        f.pool.add_transaction(TransactionOrigin::External, by_address).await.unwrap();
        assert_eq!(kept(&f), vec![1, 2, 3, 4, 5, 6, 10]);

        let got: bool =
            call(&f.rpc.miner_module(), "miner_setGasPrice", serde_json::json!(["0x6"]))
                .await
                .unwrap();
        assert!(got);
        assert_eq!(f.price.get(), 6);
        assert_eq!(kept(&f), vec![2, 3, 6, 10]);

        // A lower price removes nothing, even a remote transaction now below it, and is stored.
        add(&f, TransactionOrigin::External, 2).await;
        let got: bool =
            call(&f.rpc.miner_module(), "miner_setGasPrice", serde_json::json!(["0x3"]))
                .await
                .unwrap();
        assert!(got);
        assert_eq!(f.price.get(), 3);
        assert_eq!(kept(&f), vec![2, 2, 3, 6, 10]);
    }

    #[tokio::test]
    async fn set_gas_price_answers_true_without_mining() {
        let f = plain();
        assert!(!*f.gate.borrow());
        let got: bool =
            call(&f.rpc.miner_module(), "miner_setGasPrice", serde_json::json!(["0x3b9aca00"]))
                .await
                .unwrap();
        assert!(got);
        assert_eq!(f.price.get(), 1_000_000_000);
    }

    #[tokio::test]
    async fn the_eth_module_has_the_mining_methods_and_nothing_else() {
        let f = plain();
        let mut names: Vec<_> = f.rpc.eth_module().method_names().collect();
        names.sort();
        assert_eq!(
            names,
            [
                "eth_coinbase",
                "eth_etherbase",
                "eth_getHashrate",
                "eth_getWork",
                "eth_hashrate",
                "eth_mining",
                "eth_submitHashrate",
                "eth_submitWork"
            ]
        );
        let miner: Vec<_> = f.rpc.miner_module().method_names().collect();
        assert_eq!(miner, ["miner_setGasPrice"]);
    }
}
