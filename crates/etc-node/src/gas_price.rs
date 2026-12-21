//! `eth_gasPrice` and `eth_maxPriorityFeePerGas` (one number: there is no base fee). Unlike Reth's
//! oracle, a block that yields no sample (empty, or only its coinbase's transactions) counts as
//! the previous suggestion, not zero, and the first one is the miner's gas price.
//!
//! UPSTREAM SHIM (`docs/UPSTREAM_SHIMS.md`, item 8, "A gas price oracle that does not read an empty
//! block as zero demand"). Remove when: Reth's oracle can skip empty blocks or carry the last
//! suggestion over them.

use alloy_consensus::{BlockHeader, Transaction};
use alloy_primitives::{B256, U256};
use jsonrpsee::{
    types::{error::INTERNAL_ERROR_CODE, ErrorObjectOwned},
    RpcModule,
};
use reth_provider::{
    BlockNumReader, BlockReader, HeaderProvider, ProviderError, TransactionVariant,
};
use reth_rpc_eth_types::GasPriceOracleConfig;
use std::sync::{Arc, Mutex};

/// What the oracle reads: the canonical head and blocks with their senders.
pub trait ProviderBounds:
    BlockReader<Block = reth_ethereum_primitives::Block> + HeaderProvider + BlockNumReader
{
}

impl<P> ProviderBounds for P where
    P: BlockReader<Block = reth_ethereum_primitives::Block> + HeaderProvider + BlockNumReader
{
}

/// The transactions of a block that count as samples.
const SAMPLE_NUMBER: usize = 3;

/// The first suggestion for `config`: its explicit default, else `miner_price`.
pub fn oracle_default(config: &GasPriceOracleConfig, miner_price: U256) -> U256 {
    config.default_suggested_fee.unwrap_or(miner_price)
}

/// The module that answers `eth_gasPrice` and `eth_maxPriorityFeePerGas` with Reth's default
/// sampling settings, the first suggestion being `default`.
pub fn gas_price_module<P>(provider: P, default: U256) -> RpcModule<()>
where
    P: ProviderBounds + Send + Sync + 'static,
{
    gas_price_module_with(provider, default, &GasPriceOracleConfig::default())
}

/// [`gas_price_module`] with the sample size, percentile, cap and ignore price of `config`; its
/// own default is not read.
pub fn gas_price_module_with<P>(
    provider: P,
    default: U256,
    config: &GasPriceOracleConfig,
) -> RpcModule<()>
where
    P: ProviderBounds + Send + Sync + 'static,
{
    let oracle = Arc::new(Oracle::new(provider, default, config));
    let mut module = RpcModule::new(());
    for method in ["eth_gasPrice", "eth_maxPriorityFeePerGas"] {
        let oracle = oracle.clone();
        // The reads hit the database and recover senders, so they run off the async workers.
        module
            .register_blocking_method(method, move |_, _| {
                oracle.suggest().map_err(|err| {
                    ErrorObjectOwned::owned(INTERNAL_ERROR_CODE, err.to_string(), None::<()>)
                })
            })
            .expect("a method registered once in a new module");
    }
    module
}

/// The previous suggestion and the head it was computed for.
#[derive(Debug)]
struct Last {
    head: Option<B256>,
    price: U256,
}

#[derive(Debug)]
struct Oracle<P> {
    provider: P,
    blocks: usize,
    percentile: usize,
    max_price: Option<U256>,
    ignore_price: Option<u128>,
    /// Held for the whole computation, so concurrent callers of a new head compute it once.
    last: Mutex<Last>,
}

impl<P> Oracle<P>
where
    P: ProviderBounds,
{
    fn new(provider: P, default: U256, config: &GasPriceOracleConfig) -> Self {
        // A zero sample size, cap or ignore price is replaced by the default, never taken
        // literally: a zero cap would answer 0 and a zero sample size nothing.
        let defaults = GasPriceOracleConfig::default();
        Self {
            provider,
            blocks: (config.blocks as usize).max(1),
            percentile: config.percentile.min(100) as usize,
            max_price: config.max_price.map(|max| {
                if max.is_zero() {
                    defaults.max_price.unwrap_or(max)
                } else {
                    max
                }
            }),
            ignore_price: config.ignore_price.map(|price| {
                let price =
                    if price.is_zero() { defaults.ignore_price.unwrap_or(price) } else { price };
                price.saturating_to()
            }),
            last: Mutex::new(Last { head: None, price: default }),
        }
    }

    fn suggest(&self) -> Result<U256, ProviderError> {
        let tip = self.provider.best_block_number()?;
        let head = self
            .provider
            .sealed_header(tip)?
            .ok_or_else(|| ProviderError::HeaderNotFound(tip.into()))?;
        let mut last = self.last.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        if last.head == Some(head.hash()) {
            return Ok(last.price);
        }

        // `cursor` is the next block to read; blocks are read newest first, genesis never.
        let mut cursor = head.number();
        let mut sent = 0usize;
        while sent < self.blocks && cursor > 0 {
            sent += 1;
            cursor -= 1;
        }
        let first = head.number();
        let mut results: Vec<U256> = Vec::new();
        let mut processed = 0usize;
        while processed < sent {
            let mut values = self.block_values(first - processed as u64)?;
            processed += 1;
            if values.is_empty() {
                values.push(last.price);
            }
            let pending = sent - processed;
            if values.len() == 1 && results.len() + 1 + pending < self.blocks * 2 && cursor > 0 {
                sent += 1;
                cursor -= 1;
            }
            results.extend(values);
        }

        results.sort_unstable();
        let mut price = match results.len() {
            0 => last.price,
            len => results[(len - 1) * self.percentile / 100],
        };
        if let Some(max) = self.max_price {
            price = price.min(max);
        }
        *last = Last { head: Some(head.hash()), price };
        Ok(price)
    }

    /// The lowest prices of block `number` that count as samples, ascending.
    fn block_values(&self, number: u64) -> Result<Vec<U256>, ProviderError> {
        let block = self
            .provider
            .recovered_block(number.into(), TransactionVariant::NoHash)?
            .ok_or_else(|| ProviderError::HeaderNotFound(number.into()))?;
        let base_fee = block.header().base_fee_per_gas();
        let coinbase = block.header().beneficiary();
        let mut tips: Vec<(u128, _)> = block
            .transactions_recovered()
            .filter_map(|tx| {
                let tip = match base_fee {
                    Some(base_fee) => tx.effective_tip_per_gas(base_fee),
                    None => Some(tx.priority_fee_or_price()),
                }?;
                Some((tip, tx.signer()))
            })
            .collect();
        tips.sort_by_key(|(tip, _)| *tip);
        Ok(tips
            .into_iter()
            .filter(|(tip, signer)| {
                self.ignore_price.is_none_or(|ignore| *tip >= ignore) && *signer != coinbase
            })
            .take(SAMPLE_NUMBER)
            .map(|(tip, _)| U256::from(tip))
            .collect())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_consensus::{Header, TxLegacy, EMPTY_OMMER_ROOT_HASH, EMPTY_ROOT_HASH};
    use alloy_primitives::{Address, Signature};
    use etc_engine::test_utils::{test_factory, TestFactory};
    use etc_mining::methods::call;
    use reth_ethereum_primitives::{Block, BlockBody, Transaction, TransactionSigned};
    use reth_primitives_traits::{RecoveredBlock, SealedHeader};
    use reth_provider::BlockWriter;

    const GWEI: u64 = 1_000_000_000;
    const COINBASE: Address = Address::new([0xc0; 20]);

    fn sender(n: u8) -> Address {
        Address::new([n; 20])
    }

    fn tx(price: u64, nonce: u64) -> TransactionSigned {
        let legacy =
            TxLegacy { nonce, gas_price: price.into(), gas_limit: 21_000, ..Default::default() };
        TransactionSigned::new_unhashed(Transaction::Legacy(legacy), Signature::test_signature())
    }

    /// Writes a chain from genesis whose block `n` (from 1) holds the `(sender, price)` pairs of
    /// `blocks[n - 1]`; the beneficiary of every block is [`COINBASE`].
    fn chain_of(blocks: &[Vec<(Address, u64)>]) -> TestFactory {
        let factory = test_factory();
        let provider = factory.provider_rw().unwrap();
        let mut parent: Option<SealedHeader> = None;
        for number in 0..=blocks.len() {
            let pairs: &[(Address, u64)] = if number == 0 { &[] } else { &blocks[number - 1] };
            let transactions: Vec<_> =
                pairs.iter().enumerate().map(|(i, (_, price))| tx(*price, i as u64)).collect();
            let senders: Vec<_> = pairs.iter().map(|(sender, _)| *sender).collect();
            let header = Header {
                number: number as u64,
                parent_hash: parent.as_ref().map_or(B256::ZERO, |p| p.hash()),
                ommers_hash: EMPTY_OMMER_ROOT_HASH,
                transactions_root: EMPTY_ROOT_HASH,
                beneficiary: COINBASE,
                ..Default::default()
            };
            let block = Block {
                header: header.clone(),
                body: BlockBody { transactions, ..Default::default() },
            };
            provider.insert_block(&RecoveredBlock::new_unhashed(block, senders)).unwrap();
            parent = Some(SealedHeader::seal_slow(header));
        }
        provider.commit().unwrap();
        factory
    }

    /// Appends a block holding `pairs` on top of the canonical head of `factory`.
    fn push_block(factory: &TestFactory, pairs: &[(Address, u64)]) {
        let tip = factory.best_block_number().unwrap();
        let parent = factory.sealed_header(tip).unwrap().unwrap();
        let header = Header {
            number: parent.number + 1,
            parent_hash: parent.hash(),
            ommers_hash: EMPTY_OMMER_ROOT_HASH,
            transactions_root: EMPTY_ROOT_HASH,
            beneficiary: COINBASE,
            ..Default::default()
        };
        let transactions = pairs.iter().enumerate().map(|(i, (_, p))| tx(*p, i as u64)).collect();
        let block = Block { header, body: BlockBody { transactions, ..Default::default() } };
        let senders = pairs.iter().map(|(sender, _)| *sender).collect();
        let provider = factory.provider_rw().unwrap();
        provider.insert_block(&RecoveredBlock::new_unhashed(block, senders)).unwrap();
        provider.commit().unwrap();
    }

    async fn suggestion(module: &RpcModule<()>, method: &str) -> U256 {
        call(&module.clone().into(), method, ()).await.unwrap()
    }

    fn module(blocks: &[Vec<(Address, u64)>], default: U256) -> RpcModule<()> {
        gas_price_module(chain_of(blocks), default)
    }

    #[tokio::test]
    async fn a_chain_of_empty_blocks_answers_the_default() {
        let default = U256::from(7 * GWEI);
        let module = module(&vec![vec![]; 50], default);
        assert_eq!(suggestion(&module, "eth_gasPrice").await, default);
        let genesis_only = self::module(&[], default);
        assert_eq!(suggestion(&genesis_only, "eth_gasPrice").await, default);
    }

    #[tokio::test]
    async fn priced_blocks_answer_the_60th_percentile_of_the_three_lowest() {
        // 20 blocks, each with four transactions: the three lowest are 10, 20, 30 gwei, so the
        // 60 values are 20 of each and the value at index 59 * 60 / 100 = 35 is 20 gwei.
        let block: Vec<_> = [40, 30, 10, 20].iter().map(|p| (sender(1), p * GWEI)).collect();
        let module = module(&vec![block; 20], U256::from(GWEI));
        assert_eq!(suggestion(&module, "eth_gasPrice").await, U256::from(20 * GWEI));
    }

    #[tokio::test]
    async fn the_coinbases_own_transactions_are_ignored() {
        // The coinbase's cheap transactions never count; a block of only those yields nothing.
        let mixed = vec![(COINBASE, 1_000), (sender(1), 5 * GWEI)];
        let only_own = vec![(COINBASE, 9 * GWEI)];
        let module = module(&[only_own.clone(), mixed.clone(), only_own, mixed], U256::from(GWEI));
        // Values: the previous suggestion (1 gwei) for the two own-only blocks, 5 gwei for the
        // mixed blocks: sorted [1, 1, 5, 5], index 3 * 60 / 100 = 1.
        assert_eq!(suggestion(&module, "eth_gasPrice").await, U256::from(GWEI));
        let blocks =
            [vec![vec![(COINBASE, 9 * GWEI)]; 1], vec![vec![(sender(1), 5 * GWEI)]; 3]].concat();
        let module = self::module(&blocks, U256::from(GWEI));
        assert_eq!(suggestion(&module, "eth_gasPrice").await, U256::from(5 * GWEI));
    }

    #[tokio::test]
    async fn prices_below_2_wei_are_ignored() {
        let cheap = vec![(sender(1), 1), (sender(2), 1)];
        let module = module(&vec![cheap; 3], U256::from(3 * GWEI));
        // Every block yields nothing, so each contributes the default.
        assert_eq!(suggestion(&module, "eth_gasPrice").await, U256::from(3 * GWEI));
        let at_two = vec![(sender(1), 1), (sender(2), 2)];
        let module = self::module(&vec![at_two; 25], U256::from(3 * GWEI));
        assert_eq!(suggestion(&module, "eth_gasPrice").await, U256::from(2));
    }

    #[tokio::test]
    async fn a_block_with_one_value_extends_the_sample_up_to_40() {
        // Blocks 21..=40 (newest) hold one value of 1 gwei and each extends the walk, so all 40
        // blocks are read: 20 values of 1 gwei and 60 of 100 gwei (blocks 1..=20), and the value
        // at index 47 is 100 gwei. With only 20 blocks read the answer would be 1 gwei.
        let rich = vec![(sender(1), 100 * GWEI); 3];
        let thin = vec![(sender(2), GWEI)];
        let blocks = [vec![rich; 20], vec![thin; 20]].concat();
        let module = module(&blocks, U256::from(GWEI));
        assert_eq!(suggestion(&module, "eth_gasPrice").await, U256::from(100 * GWEI));
    }

    #[tokio::test]
    async fn only_the_last_20_blocks_are_sampled_when_each_has_several_values() {
        // The newest 20 blocks pay 10 gwei three times each; the 25 older ones pay 100 gwei. Read
        // beyond the window the 60th percentile would be 100 gwei.
        let recent = vec![(sender(1), 10 * GWEI); 3];
        let old = vec![(sender(2), 100 * GWEI); 3];
        let blocks = [vec![old; 25], vec![recent; 20]].concat();
        let module = module(&blocks, U256::from(GWEI));
        assert_eq!(suggestion(&module, "eth_gasPrice").await, U256::from(10 * GWEI));
    }

    #[tokio::test]
    async fn the_walk_never_reads_past_40_blocks() {
        // Every block has one value, so the walk extends to its bound: the newest 40 pay 10 gwei
        // and the 30 older ones 100 gwei; reading on would give 100 gwei at the percentile.
        let recent = vec![(sender(1), 10 * GWEI)];
        let old = vec![(sender(2), 100 * GWEI)];
        let blocks = [vec![old; 30], vec![recent; 40]].concat();
        let module = module(&blocks, U256::from(GWEI));
        assert_eq!(suggestion(&module, "eth_gasPrice").await, U256::from(10 * GWEI));
    }

    #[test]
    fn empty_blocks_after_priced_ones_contribute_the_computed_answer_not_the_default() {
        let factory = chain_of(&vec![vec![(sender(1), 4 * GWEI)]; 25]);
        let oracle = Oracle::new(factory.clone(), U256::from(GWEI), &Default::default());
        assert_eq!(oracle.suggest().unwrap(), U256::from(4 * GWEI));

        // Each new head is empty: the answer stays at the last sampled price, never the default.
        for _ in 0..25 {
            push_block(&factory, &[]);
            assert_eq!(oracle.suggest().unwrap(), U256::from(4 * GWEI));
        }
    }

    #[test]
    fn zero_settings_fall_back_to_the_defaults() {
        let config = GasPriceOracleConfig {
            blocks: 0,
            max_price: Some(U256::ZERO),
            ignore_price: Some(U256::ZERO),
            ..Default::default()
        };
        let oracle = Oracle::new(chain_of(&[]), U256::from(GWEI), &config);
        assert_eq!(oracle.blocks, 1);
        assert_eq!(oracle.max_price, Some(U256::from(500 * GWEI)));
        assert_eq!(oracle.ignore_price, Some(2));
    }

    #[tokio::test]
    async fn the_answer_is_capped_at_500_gwei() {
        let module = module(&vec![vec![(sender(1), 900 * GWEI)]; 25], U256::from(GWEI));
        assert_eq!(suggestion(&module, "eth_gasPrice").await, U256::from(500 * GWEI));
        let capped_default = self::module(&[], U256::from(900 * GWEI));
        assert_eq!(suggestion(&capped_default, "eth_gasPrice").await, U256::from(500 * GWEI));
    }

    #[test]
    fn the_explicit_oracle_default_wins() {
        let mut config = GasPriceOracleConfig::default();
        assert_eq!(oracle_default(&config, U256::from(GWEI)), U256::from(GWEI));
        assert_eq!(oracle_default(&config, U256::from(3 * GWEI)), U256::from(3 * GWEI));
        config.default_suggested_fee = Some(U256::from(5 * GWEI));
        assert_eq!(oracle_default(&config, U256::from(3 * GWEI)), U256::from(5 * GWEI));
    }

    #[test]
    fn the_answer_is_cached_per_head() {
        let factory = chain_of(&vec![vec![(sender(1), 4 * GWEI)]; 3]);
        let oracle = Oracle::new(factory.clone(), U256::from(GWEI), &Default::default());
        assert_eq!(oracle.suggest().unwrap(), U256::from(4 * GWEI));

        // Same head: the stored answer is returned without sampling again.
        oracle.last.lock().unwrap().price = U256::from(777);
        assert_eq!(oracle.suggest().unwrap(), U256::from(777));

        // A new head is sampled again.
        push_block(&factory, &[(sender(2), 50 * GWEI)]);
        assert_eq!(oracle.suggest().unwrap(), U256::from(4 * GWEI));
        assert_ne!(oracle.last.lock().unwrap().price, U256::from(777));
    }

    #[tokio::test]
    async fn max_priority_fee_per_gas_answers_the_same() {
        let module = module(&vec![vec![(sender(1), 6 * GWEI)]; 3], U256::from(GWEI));
        let price = suggestion(&module, "eth_gasPrice").await;
        assert_eq!(price, U256::from(6 * GWEI));
        assert_eq!(suggestion(&module, "eth_maxPriorityFeePerGas").await, price);
    }
}
