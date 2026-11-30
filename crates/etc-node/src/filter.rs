//! Block and log filters that follow reorgs. Reth's remember the head number of their last poll,
//! so after a reorg they skip the new chain's blocks at or below it; these remember the hashes
//! they delivered and deliver every canonical block after the newest one still canonical, with
//! its logs. The logs of the orphaned blocks are not withdrawn (no `removed: true`), and a tag
//! bound (`latest`, `pending` and the rest) bounds nothing, as in the reference behaviour.
//! Pending-transaction filters and blockHash log filters stay Reth's.

use alloy_primitives::B256;
use alloy_rpc_types_eth::{Filter, FilterBlockOption, Log};
use jsonrpsee::{
    core::{params::ArrayParams, server::MethodsError, traits::IdProvider},
    rpc_params,
    types::{error::INTERNAL_ERROR_CODE, ErrorObjectOwned, SubscriptionId},
    Methods, RpcModule,
};
use reth_provider::{BlockHashReader, BlockNumReader, HeaderProvider, ProviderResult};
use reth_rpc_eth_types::EthSubscriptionIdProvider;
use serde_json::Value;
use std::{
    collections::{HashMap, VecDeque},
    sync::{Mutex, PoisonError},
    time::{Duration, Instant},
};

/// Reth's methods a filter module forwards to.
pub const FILTER_METHODS: [&str; 5] = [
    "eth_newFilter",
    "eth_getFilterChanges",
    "eth_getFilterLogs",
    "eth_uninstallFilter",
    "eth_getLogs",
];

/// Canonical blocks a filter remembers, those below the head when it was installed included: a
/// reorg deeper than this below its last poll delivers the new chain from the oldest of them.
const SEEN: usize = 1024;

/// A filter not polled for this long is dropped, as Reth's default does.
const STALE: Duration = Duration::from_secs(300);

/// The canonical chain as the filters read it.
pub trait CanonicalChain: Send + Sync + 'static {
    /// The head's number.
    fn head(&self) -> ProviderResult<u64>;
    /// The canonical hashes of the blocks `start..end`.
    fn hashes(&self, start: u64, end: u64) -> ProviderResult<Vec<B256>>;
}

impl<P> CanonicalChain for P
where
    P: BlockHashReader + BlockNumReader + HeaderProvider + Send + Sync + 'static,
{
    fn head(&self) -> ProviderResult<u64> {
        etc_sync::driver::head_number(self)
    }

    fn hashes(&self, start: u64, end: u64) -> ProviderResult<Vec<B256>> {
        self.canonical_hashes_range(start, end)
    }
}

/// An installed filter: its criteria (`None` for a block filter), the newest canonical blocks it
/// knows, oldest first, and its last poll.
struct Installed {
    log: Option<Filter>,
    seen: VecDeque<(u64, B256)>,
    polled: Instant,
}

struct Filters<C> {
    reth: Methods,
    chain: C,
    installed: Mutex<HashMap<String, Installed>>,
}

/// Replaces `eth_newBlockFilter`, `eth_newFilter`, `eth_getFilterChanges`, `eth_getFilterLogs` and
/// `eth_uninstallFilter`; `reth` holds Reth's [`FILTER_METHODS`], captured before the replacement,
/// which answer the ids this module did not issue.
pub fn filter_module<C: CanonicalChain>(reth: Methods, chain: C) -> RpcModule<()> {
    let filters = Filters { reth, chain, installed: Mutex::default() };
    let mut module = RpcModule::new(filters);
    module
        .register_method("eth_newBlockFilter", |_, filters, _| filters.install(None))
        .expect("a method registered once in a new module");
    module
        .register_async_method("eth_newFilter", |params, filters, _| async move {
            let filter: Filter = params.one()?;
            if filter.get_block_hash().is_some() {
                return forward(&filters.reth, "eth_newFilter", rpc_params![filter]).await;
            }
            filters.install(Some(filter)).map(Value::String)
        })
        .expect("a method registered once in a new module");
    module
        .register_async_method("eth_getFilterChanges", |params, filters, _| async move {
            let id: Value = params.one()?;
            let Some(changes) = filters.changes(id.as_str()) else {
                return forward(&filters.reth, "eth_getFilterChanges", rpc_params![id]).await;
            };
            let (blocks, log) = changes.map_err(internal)?;
            let Some(filter) = log else {
                let hashes: Vec<_> = blocks.into_iter().map(|(_, hash)| hash).collect();
                return serde_json::to_value(hashes).map_err(internal);
            };
            filters.logs(filter, &blocks).await
        })
        .expect("a method registered once in a new module");
    module
        .register_async_method("eth_getFilterLogs", |params, filters, _| async move {
            let id: Value = params.one()?;
            match filters.criteria(id.as_str()) {
                Some(Some(filter)) => forward(&filters.reth, "eth_getLogs", rpc_params![filter]),
                _ => forward(&filters.reth, "eth_getFilterLogs", rpc_params![id]),
            }
            .await
        })
        .expect("a method registered once in a new module");
    module
        .register_async_method("eth_uninstallFilter", |params, filters, _| async move {
            let id: Value = params.one()?;
            if id.as_str().is_some_and(|id| filters.lock().remove(id).is_some()) {
                return Ok(Value::Bool(true));
            }
            forward(&filters.reth, "eth_uninstallFilter", rpc_params![id]).await
        })
        .expect("a method registered once in a new module");
    module.remove_context()
}

/// What a poll of a filter found: the new canonical blocks and the filter's criteria.
type Changes = ProviderResult<(Vec<(u64, B256)>, Option<Filter>)>;

/// The filter's `fromBlock` and `toBlock` that are numbers.
fn bounds(filter: &Filter) -> (Option<u64>, Option<u64>) {
    match filter.block_option {
        FilterBlockOption::Range { from_block, to_block } => {
            (from_block.and_then(|tag| tag.as_number()), to_block.and_then(|tag| tag.as_number()))
        }
        FilterBlockOption::AtBlockHash(_) => (None, None),
    }
}

impl<C: CanonicalChain> Filters<C> {
    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Installed>> {
        self.installed.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Installs a filter that starts after the head.
    fn install(&self, log: Option<Filter>) -> Result<String, ErrorObjectOwned> {
        let head = self.chain.head().map_err(internal)?;
        // The blocks below the head too, so that a reorg below it delivers the new ones.
        let start = head.saturating_sub(SEEN as u64 - 1);
        let seen = (start..).zip(self.chain.hashes(start, head + 1).map_err(internal)?).collect();
        let id = match EthSubscriptionIdProvider::default().next_id() {
            SubscriptionId::Str(id) => id.into_owned(),
            SubscriptionId::Num(id) => id.to_string(),
        };
        let now = Instant::now();
        let mut installed = self.lock();
        installed.retain(|_, filter| now.duration_since(filter.polled) < STALE);
        installed.insert(id.clone(), Installed { log, seen, polled: now });
        Ok(id)
    }

    /// Polls filter `id`; `None` when this module did not issue it.
    fn changes(&self, id: Option<&str>) -> Option<Changes> {
        let mut installed = self.lock();
        let filter = installed.get_mut(id?)?;
        filter.polled = Instant::now();
        Some(advance(&self.chain, &mut filter.seen).map(|blocks| (blocks, filter.log.clone())))
    }

    /// The criteria of filter `id`: `None` when this module did not issue it.
    fn criteria(&self, id: Option<&str>) -> Option<Option<Filter>> {
        let mut installed = self.lock();
        let filter = installed.get_mut(id?)?;
        filter.polled = Instant::now();
        Some(filter.log.clone())
    }

    /// The logs `filter` matches in `blocks`, consecutive canonical blocks, through Reth's
    /// `eth_getLogs`. A log of another block at one of their numbers is left for the next poll.
    async fn logs(
        &self,
        mut filter: Filter,
        blocks: &[(u64, B256)],
    ) -> Result<Value, ErrorObjectOwned> {
        let (Some(first), Some(last)) = (blocks.first(), blocks.last()) else {
            return Ok(Value::Array(Vec::new()));
        };
        let (from, to) = bounds(&filter);
        let from = from.map_or(first.0, |n| n.max(first.0));
        let to = to.map_or(last.0, |n| n.min(last.0));
        if from > to {
            return Ok(Value::Array(Vec::new()));
        }
        filter.block_option = FilterBlockOption::Range {
            from_block: Some(from.into()),
            to_block: Some(to.into()),
        };
        let logs = forward(&self.reth, "eth_getLogs", rpc_params![filter]).await?;
        let mut logs: Vec<Log> = serde_json::from_value(logs).map_err(internal)?;
        logs.retain(|log| {
            let number = log.block_number.and_then(|n| n.checked_sub(first.0));
            number.and_then(|n| blocks.get(n as usize)).map(|block| block.1) == log.block_hash
        });
        serde_json::to_value(logs).map_err(internal)
    }
}

/// The canonical blocks after the newest block of `seen` that is still canonical (after the oldest
/// of `seen` when none is), through the head; `seen` then ends at the head.
fn advance(
    chain: &impl CanonicalChain,
    seen: &mut VecDeque<(u64, B256)>,
) -> ProviderResult<Vec<(u64, B256)>> {
    let head = chain.head()?;
    let mut start = head + 1;
    while let Some(&(number, hash)) = seen.back() {
        if chain.hashes(number, number + 1)?.first() == Some(&hash) {
            start = number + 1;
            break;
        }
        start = number;
        seen.pop_back();
    }
    let blocks: Vec<_> = (start..).zip(chain.hashes(start, head + 1)?).collect();
    seen.extend(&blocks);
    seen.drain(..seen.len().saturating_sub(SEEN));
    Ok(blocks)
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

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;
    use std::sync::Arc;

    /// A chain whose canonical blocks the test replaces.
    #[derive(Clone, Default)]
    struct TestChain(Arc<Mutex<Vec<B256>>>);

    impl TestChain {
        /// Replaces the blocks from `from` with those of `branch` through `head`.
        fn reorg(&self, from: u64, head: u64, branch: u8) {
            let mut hashes = self.0.lock().unwrap();
            hashes.truncate(from as usize);
            hashes.extend((from..=head).map(|number| block(branch, number)));
        }
    }

    impl CanonicalChain for TestChain {
        fn head(&self) -> ProviderResult<u64> {
            Ok(self.0.lock().unwrap().len() as u64 - 1)
        }

        fn hashes(&self, start: u64, end: u64) -> ProviderResult<Vec<B256>> {
            let hashes = self.0.lock().unwrap();
            Ok(hashes.iter().take(end as usize).skip(start as usize).copied().collect())
        }
    }

    /// The hash of block `number` of `branch`.
    fn block(branch: u8, number: u64) -> B256 {
        let mut hash = B256::with_last_byte(number as u8);
        hash[0] = branch;
        hash
    }

    /// Reth's methods: one log per block of `chain` in the range, and a marker for the rest.
    fn reth(chain: TestChain) -> Methods {
        let mut module = RpcModule::new(());
        module
            .register_method("eth_getLogs", move |params, _, _| {
                let filter: Filter = params.one().unwrap();
                let (from, to) = bounds(&filter);
                let (from, to) = (from.unwrap(), to.unwrap());
                let hashes = chain.hashes(from, to + 1).unwrap();
                let logs: Vec<Log> = (from..)
                    .zip(hashes)
                    .map(|(number, hash)| Log {
                        block_number: Some(number),
                        block_hash: Some(hash),
                        ..Default::default()
                    })
                    .collect();
                serde_json::to_value(logs).unwrap()
            })
            .unwrap();
        for method in ["eth_newFilter", "eth_getFilterChanges", "eth_uninstallFilter"] {
            module.register_method(method, |_, _, _| "reth").unwrap();
        }
        module.into()
    }

    /// A filter module over blocks 0 to 5 of branch 0.
    fn setup() -> (TestChain, RpcModule<()>) {
        let chain = TestChain::default();
        chain.reorg(0, 5, 0);
        let module = filter_module(reth(chain.clone()), chain.clone());
        (chain, module)
    }

    async fn call(module: &RpcModule<()>, method: &str, params: Value) -> Value {
        module.call(method, params.as_array().unwrap().as_slice()).await.unwrap()
    }

    async fn changes(module: &RpcModule<()>, id: &Value) -> Value {
        call(module, "eth_getFilterChanges", json!([id])).await
    }

    /// The block hashes of `logs`.
    fn log_blocks(logs: Value) -> Vec<B256> {
        let logs: Vec<Log> = serde_json::from_value(logs).unwrap();
        logs.into_iter().map(|log| log.block_hash.unwrap()).collect()
    }

    #[tokio::test]
    async fn a_block_filter_delivers_every_block_of_the_new_chain_after_a_reorg() {
        let (chain, module) = setup();
        let id = call(&module, "eth_newBlockFilter", json!([])).await;
        chain.reorg(6, 6, 0);
        assert_eq!(changes(&module, &id).await, json!([block(0, 6)]));
        // A longer branch from block 4: Reth's filter delivers its block 7 only.
        chain.reorg(4, 7, 1);
        let new = [block(1, 4), block(1, 5), block(1, 6), block(1, 7)];
        assert_eq!(changes(&module, &id).await, json!(new));
        assert_eq!(changes(&module, &id).await, json!([]));
        // A shorter branch from block 5.
        chain.reorg(5, 5, 2);
        assert_eq!(changes(&module, &id).await, json!([block(2, 5)]));
    }

    #[tokio::test]
    async fn a_log_filter_delivers_the_logs_of_the_new_chain_after_a_reorg() {
        let (chain, module) = setup();
        let all = call(&module, "eth_newFilter", json!([{}])).await;
        let from_six = call(&module, "eth_newFilter", json!([{ "fromBlock": "0x6" }])).await;
        let latest = json!([{ "fromBlock": "latest", "toBlock": "latest" }]);
        let latest = call(&module, "eth_newFilter", latest).await;
        chain.reorg(6, 6, 0);
        assert_eq!(log_blocks(changes(&module, &all).await), [block(0, 6)]);
        chain.reorg(4, 7, 1);
        let new = [block(1, 4), block(1, 5), block(1, 6), block(1, 7)];
        assert_eq!(log_blocks(changes(&module, &all).await), new);
        assert_eq!(log_blocks(changes(&module, &from_six).await), new[2..]);
        // A tag bounds nothing: Reth's filter delivers the head's logs only.
        assert_eq!(log_blocks(changes(&module, &latest).await), new);
    }

    #[tokio::test]
    async fn ids_the_module_did_not_issue_and_block_hash_filters_are_reths() {
        let (_, module) = setup();
        let filter = json!([{ "blockHash": block(0, 1) }]);
        assert_eq!(call(&module, "eth_newFilter", filter).await, "reth");
        assert_eq!(changes(&module, &json!("0x1")).await, "reth");
        let id = call(&module, "eth_newBlockFilter", json!([])).await;
        assert_eq!(call(&module, "eth_uninstallFilter", json!([id])).await, true);
        assert_eq!(call(&module, "eth_uninstallFilter", json!([id])).await, "reth");
        assert_eq!(changes(&module, &id).await, "reth");
    }
}
