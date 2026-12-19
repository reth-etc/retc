//! The Ethereum Classic chain specification type.

use crate::{
    bootnodes::{classic_nodes, mordor_nodes, CLASSIC_DNS_NETWORK, MORDOR_DNS_NETWORK},
    difficulty::DEFAULT_MINIMUM_DIFFICULTY,
    EtcForkBlocks, EtcHardfork, EtcHardforks, CLASSIC_CHAIN_ID, CLASSIC_NETWORK_ID,
    MORDOR_CHAIN_ID, MORDOR_NETWORK_ID,
};
use alloy_chains::Chain;
use alloy_consensus::Header;
use alloy_eips::eip7840::BlobParams;
use alloy_genesis::Genesis;
use alloy_primitives::{B256, U256};
use reth_chainspec::{
    make_genesis_header, BaseFeeParams, ChainSpec, DepositContract, EthChainSpec, EthereumHardfork,
    EthereumHardforks, ForkCondition, ForkFilter, ForkId, Hardfork, Hardforks, Head,
};
use reth_network_peers::NodeRecord;
use reth_primitives_traits::SealedHeader;
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fmt::Display};

/// The EIP-1559 parameters of Wasp: an elasticity of 1 (ECIP-1131). The base fee itself is
/// pinned to zero ([`EtcChainSpec`]'s `next_block_base_fee`), so the denominator is never used.
pub const WASP_BASE_FEE_PARAMS: BaseFeeParams = BaseFeeParams::new(8, 1);

/// Ethereum Classic parameters that Reth's [`ChainSpec`] does not model.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EtcParams {
    /// Network id for the `eth` `Status` handshake (mainnet 1, Mordor 7).
    pub network_id: u64,
    /// ECIP-1017 era length in blocks. Never zero: `etc_evm::rewards::block_era` divides by it.
    pub ecip1017_era_rounds: u64,
    /// Lowest difficulty a block may have; never zero.
    pub minimum_difficulty: u64,
    /// ECIP-1010 bomb pause block, if the network had a difficulty bomb.
    pub ecip1010_pause_block: Option<u64>,
    /// ECIP-1010 pause length in blocks.
    pub ecip1010_length: Option<u64>,
    /// The chain's pins: canonical block hashes that headers at the given heights must match.
    /// One source of the node's required blocks (see `docs/architecture/sync.md`, "What the
    /// pins are").
    pub required_block_hashes: BTreeMap<u64, B256>,
    /// The release checkpoint `(number, hash)`, held as a required block unless the operator
    /// disables it. `None` for a custom genesis (whatever its chain id) and when the network's
    /// file says `null`; refreshed per release by `scripts/update-checkpoint.sh`.
    pub checkpoint: Option<(u64, B256)>,
    /// The ladder of the release checkpoint: ancestors `(number, hash)` of it, one every 50,000
    /// blocks down to the highest pin, ascending. Required exactly when the checkpoint is, so
    /// empty without one; refreshed by the same script.
    pub checkpoint_ladder: Vec<(u64, B256)>,
    /// Bootnodes.
    pub bootnodes: Vec<NodeRecord>,
    /// EIP-1459 DNS discovery tree.
    pub dns_network: Option<String>,
}

impl Default for EtcParams {
    // A derived default would give a difficulty floor of zero.
    fn default() -> Self {
        Self {
            network_id: 0,
            ecip1017_era_rounds: 0,
            minimum_difficulty: DEFAULT_MINIMUM_DIFFICULTY,
            ecip1010_pause_block: None,
            ecip1010_length: None,
            required_block_hashes: BTreeMap::new(),
            checkpoint: None,
            checkpoint_ladder: Vec::new(),
            bootnodes: Vec::new(),
            dns_network: None,
        }
    }
}

/// ETC-specific keys read from the `config` section of a genesis file (`dieHardBlock`,
/// `gothamBlock`, ...). Forks shared with Ethereum fall back to the Ethereum keys, and forks a
/// file leaves out are derived as in [`EtcChainSpec::from_genesis`].
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", default)]
pub struct EtcGenesisConfig {
    /// Network id; defaults to the well-known id of chains 61 and 63, else to the chain id.
    pub network_id: Option<u64>,
    /// ECIP-1015 gas reprice block; falls back to `eip150Block`.
    pub ecip1015_block: Option<u64>,
    /// Die Hard block; falls back to `eip155Block`.
    pub die_hard_block: Option<u64>,
    /// Gotham (ECIP-1017) block.
    pub gotham_block: Option<u64>,
    /// ECIP-1017 era length; defaults to 5,000,000 and must not be zero.
    pub ecip1017_era_rounds: Option<u64>,
    /// Lowest block difficulty; defaults to 131,072, must not be zero and, on chain id 61 or 63,
    /// must be 131,072.
    pub minimum_difficulty: Option<u64>,
    /// ECIP-1010 pause block; defaults to the Die Hard block.
    pub ecip1010_pause_block: Option<u64>,
    /// ECIP-1010 pause length; defaults to the distance from the pause block to Gotham.
    pub ecip1010_length: Option<u64>,
    /// ECIP-1041 block; defaults to the Atlantis block.
    pub ecip1041_block: Option<u64>,
    /// Atlantis block; falls back to `byzantiumBlock`.
    pub atlantis_block: Option<u64>,
    /// Agharta block; falls back to `constantinopleBlock`.
    pub agharta_block: Option<u64>,
    /// Phoenix block; falls back to `istanbulBlock`.
    pub phoenix_block: Option<u64>,
    /// Thanos (ECIP-1099) block.
    pub thanos_block: Option<u64>,
    /// Magneto block; falls back to `berlinBlock`.
    pub magneto_block: Option<u64>,
    /// Mystique block.
    pub mystique_block: Option<u64>,
    /// Spiral block.
    pub spiral_block: Option<u64>,
    /// Wasp: EIP-1153 block, which must be the block of the other four Wasp keys.
    #[serde(rename = "eip1153FBlock")]
    pub eip1153_block: Option<u64>,
    /// Wasp: EIP-1559 block, with the base fee pinned to zero (ECIP-1131).
    #[serde(rename = "eip1559FBlock")]
    pub eip1559_block: Option<u64>,
    /// Wasp: EIP-5656 block.
    #[serde(rename = "eip5656FBlock")]
    pub eip5656_block: Option<u64>,
    /// Wasp: EIP-6780 block.
    #[serde(rename = "eip6780FBlock")]
    pub eip6780_block: Option<u64>,
    /// Wasp: EIP-7702 block.
    #[serde(rename = "eip7702FBlock")]
    pub eip7702_block: Option<u64>,
    /// EIP-1559 elasticity multiplier; only 1, Wasp's, is accepted.
    #[serde(rename = "eip1559ElasticityMultiplier")]
    pub eip1559_elasticity_multiplier: Option<u64>,
    /// Base fee of the first EIP-1559 block; only 0, Wasp's, is accepted.
    #[serde(rename = "eip1559InitialBaseFee")]
    pub eip1559_initial_base_fee: Option<u64>,
}

impl EtcGenesisConfig {
    /// The Wasp block: the one block of the five Wasp keys, all present or all absent.
    fn wasp_block(&self) -> eyre::Result<Option<u64>> {
        let keys = [
            ("eip1153FBlock", self.eip1153_block),
            ("eip1559FBlock", self.eip1559_block),
            ("eip5656FBlock", self.eip5656_block),
            ("eip6780FBlock", self.eip6780_block),
            ("eip7702FBlock", self.eip7702_block),
        ];
        let block = keys[0].1;
        eyre::ensure!(
            keys.iter().all(|(_, other)| *other == block),
            "Wasp activates its EIPs together: {} must all be absent or name one block",
            keys.map(|(key, _)| key).join(", ")
        );
        eyre::ensure!(
            self.eip1559_elasticity_multiplier.is_none_or(|value| value == 1),
            "eip1559ElasticityMultiplier must be 1 (ECIP-1131)"
        );
        eyre::ensure!(
            self.eip1559_initial_base_fee.is_none_or(|value| value == 0),
            "eip1559InitialBaseFee must be 0 (ECIP-1131)"
        );
        Ok(block)
    }
}

/// Ethereum Classic chain specification: a newtype over Reth's [`ChainSpec`] that carries the ETC
/// hardfork list ([`EtcForkBlocks::into_hardforks`]) and the extra parameters in [`EtcParams`],
/// so unmodified Reth crates accept it.
#[derive(Debug, Clone)]
pub struct EtcChainSpec {
    /// The wrapped Reth chain spec.
    pub inner: ChainSpec,
    /// ETC parameters.
    pub params: EtcParams,
}

impl EtcChainSpec {
    /// Builds an ETC chain spec from a genesis file whose `config` section uses the ETC keys or
    /// the Ethereum ones for shared forks. The DAO fork and the terminal total difficulty are
    /// ignored on purpose. Forks the file omits default to the next scheduled one; the ECIP-1010
    /// pause block defaults to Die Hard (none when the bomb is defused first), its length to the
    /// distance to Gotham, the era length to 5,000,000 blocks and the minimum difficulty to
    /// 131,072. Fails on a zero `ecip1017EraRounds`, which the era arithmetic divides by, on a
    /// zero `minimumDifficulty`, on another minimum than 131,072 with chain id 61 or 63, on Wasp
    /// keys that name different blocks, and on a non-zero genesis base fee with Wasp at genesis.
    pub fn from_genesis(mut genesis: Genesis) -> eyre::Result<Self> {
        let etc = genesis.config.extra_fields.deserialize_as::<EtcGenesisConfig>()?;
        let wasp = etc.wasp_block()?;
        // ECIP-1131: the base fee is zero from the Wasp block on, genesis included; before it the
        // header has no base fee, whatever the file says.
        if wasp == Some(0) {
            eyre::ensure!(
                genesis.base_fee_per_gas.is_none_or(|fee| fee == 0),
                "baseFeePerGas of the genesis must be 0 with Wasp at genesis (ECIP-1131)"
            );
            genesis.base_fee_per_gas = Some(0);
        }
        let config = &genesis.config;
        let atlantis = etc.atlantis_block.or(config.byzantium_block);
        let defuse = etc.ecip1041_block.or(atlantis);
        let gotham = etc.gotham_block.or(defuse);
        let die_hard = etc.die_hard_block.or(config.eip155_block).or(gotham);
        let gas_reprice = etc.ecip1015_block.or(config.eip150_block).or(die_hard);
        let blocks = EtcForkBlocks {
            homestead: config.homestead_block.or(gas_reprice),
            gas_reprice,
            die_hard,
            gotham,
            defuse,
            atlantis,
            agharta: etc.agharta_block.or(config.constantinople_block),
            phoenix: etc.phoenix_block.or(config.istanbul_block),
            thanos: etc.thanos_block,
            magneto: etc.magneto_block.or(config.berlin_block),
            mystique: etc.mystique_block,
            spiral: etc.spiral_block,
            wasp,
        };
        let (ecip1010_pause_block, length) = blocks.ecip1010_pause(etc.ecip1010_pause_block);
        let ecip1010_length = etc.ecip1010_length.or(length);
        let ecip1017_era_rounds = etc.ecip1017_era_rounds.unwrap_or(5_000_000);
        eyre::ensure!(ecip1017_era_rounds > 0, "ecip1017EraRounds must be greater than zero");
        let minimum_difficulty = etc.minimum_difficulty.unwrap_or(DEFAULT_MINIMUM_DIFFICULTY);
        eyre::ensure!(minimum_difficulty > 0, "minimumDifficulty must be greater than zero");
        // A custom genesis must not make a "classic" or "mordor" with another floor.
        eyre::ensure!(
            !matches!(config.chain_id, CLASSIC_CHAIN_ID | MORDOR_CHAIN_ID) ||
                minimum_difficulty == DEFAULT_MINIMUM_DIFFICULTY,
            "minimumDifficulty must be {DEFAULT_MINIMUM_DIFFICULTY} on chain id {}",
            config.chain_id
        );
        let (network_id, bootnodes, dns_network) = match config.chain_id {
            CLASSIC_CHAIN_ID => {
                (CLASSIC_NETWORK_ID, classic_nodes(), Some(CLASSIC_DNS_NETWORK.to_string()))
            }
            MORDOR_CHAIN_ID => {
                (MORDOR_NETWORK_ID, mordor_nodes(), Some(MORDOR_DNS_NETWORK.to_string()))
            }
            chain_id => (chain_id, Vec::new(), None),
        };
        let params = EtcParams {
            network_id: etc.network_id.unwrap_or(network_id),
            ecip1017_era_rounds,
            minimum_difficulty,
            ecip1010_pause_block,
            ecip1010_length,
            required_block_hashes: BTreeMap::new(),
            checkpoint: None,
            checkpoint_ladder: Vec::new(),
            bootnodes,
            dns_network,
        };
        Ok(Self::new(Chain::from_id(config.chain_id), genesis, blocks, params))
    }

    /// The built-in release checkpoint `(number, hash)`: `Some` for Classic mainnet and Mordor
    /// (unless the embedded file says `null`), `None` for any other chain, a custom genesis with
    /// the chain id of one of them included.
    pub const fn checkpoint(&self) -> Option<(u64, B256)> {
        self.params.checkpoint
    }

    /// Builds an ETC chain spec from its parts. The genesis header is built from `genesis` and
    /// sealed by hashing it.
    pub fn new(chain: Chain, genesis: Genesis, blocks: EtcForkBlocks, params: EtcParams) -> Self {
        let mut hardforks = blocks.into_hardforks();
        // The reference client's fork id counts the bomb's pause and its end.
        if let Some(pause) = params.ecip1010_pause_block {
            hardforks.insert(EtcHardfork::BombPause, ForkCondition::Block(pause));
            if let Some(length) = params.ecip1010_length {
                let end = ForkCondition::Block(pause.saturating_add(length));
                hardforks.insert(EtcHardfork::BombContinue, end);
            }
        }
        let header = make_genesis_header(&genesis, &hardforks);
        let genesis_header = SealedHeader::seal_slow(header);
        let inner = ChainSpec {
            chain,
            genesis,
            genesis_header,
            paris_block_and_final_difficulty: None,
            hardforks,
            deposit_contract: None,
            // ECIP-1131: elasticity 1, so London does not double the gas limit at Wasp.
            base_fee_params: reth_chainspec::BaseFeeParamsKind::Constant(WASP_BASE_FEE_PARAMS),
            ..Default::default()
        };
        Self { inner, params }
    }
}

impl Hardforks for EtcChainSpec {
    fn fork<H: Hardfork>(&self, fork: H) -> ForkCondition {
        self.inner.fork(fork)
    }

    fn forks_iter(&self) -> impl Iterator<Item = (&dyn Hardfork, ForkCondition)> {
        self.inner.forks_iter()
    }

    fn fork_id(&self, head: &Head) -> ForkId {
        self.inner.fork_id(head)
    }

    fn latest_fork_id(&self) -> ForkId {
        self.inner.latest_fork_id()
    }

    fn fork_filter(&self, head: Head) -> ForkFilter {
        self.inner.fork_filter(head)
    }
}

impl EthChainSpec for EtcChainSpec {
    type Header = Header;

    fn chain(&self) -> Chain {
        self.inner.chain()
    }

    fn base_fee_params_at_timestamp(&self, timestamp: u64) -> BaseFeeParams {
        self.inner.base_fee_params_at_timestamp(timestamp)
    }

    fn blob_params_at_timestamp(&self, _timestamp: u64) -> Option<BlobParams> {
        // ETC has no EIP-4844.
        None
    }

    fn deposit_contract(&self) -> Option<&DepositContract> {
        None
    }

    fn genesis_hash(&self) -> B256 {
        self.inner.genesis_hash()
    }

    fn prune_delete_limit(&self) -> usize {
        self.inner.prune_delete_limit()
    }

    fn display_hardforks(&self) -> Box<dyn Display> {
        Box::new(self.inner.display_hardforks())
    }

    fn genesis_header(&self) -> &Self::Header {
        self.inner.genesis_header()
    }

    fn genesis(&self) -> &Genesis {
        self.inner.genesis()
    }

    fn bootnodes(&self) -> Option<Vec<NodeRecord>> {
        // Always `Some`: Reth falls back to Ethereum's bootnodes on `None`.
        Some(self.params.bootnodes.clone())
    }

    fn is_optimism(&self) -> bool {
        false
    }

    fn is_ethereum(&self) -> bool {
        false
    }

    fn final_paris_total_difficulty(&self) -> Option<U256> {
        None
    }

    /// ECIP-1131: zero in every Wasp block, the first included, and none before.
    fn next_block_base_fee(&self, parent: &Header, _target_timestamp: u64) -> Option<u64> {
        self.is_wasp_active_at_block(parent.number + 1).then_some(0)
    }
}

impl EthereumHardforks for EtcChainSpec {
    fn ethereum_fork_activation(&self, fork: EthereumHardfork) -> ForkCondition {
        self.inner.ethereum_fork_activation(fork)
    }
}

impl EtcHardforks for EtcChainSpec {
    fn etc_fork_activation(&self, fork: EtcHardfork) -> ForkCondition {
        self.inner.fork(fork)
    }

    fn network_id(&self) -> u64 {
        self.params.network_id
    }

    fn ecip1017_era_rounds(&self) -> u64 {
        self.params.ecip1017_era_rounds
    }

    fn minimum_difficulty(&self) -> u64 {
        self.params.minimum_difficulty
    }

    fn ecip1010_pause_block(&self) -> Option<u64> {
        self.params.ecip1010_pause_block
    }

    fn ecip1010_length(&self) -> Option<u64> {
        self.params.ecip1010_length
    }

    fn required_block_hash(&self, number: u64) -> Option<B256> {
        self.params.required_block_hashes.get(&number).copied()
    }

    fn required_block_pins(&self) -> Vec<(u64, B256)> {
        self.params.required_block_hashes.iter().map(|(&number, &hash)| (number, hash)).collect()
    }

    fn release_checkpoint(&self) -> Option<(u64, B256)> {
        self.params.checkpoint
    }

    fn release_checkpoint_ladder(&self) -> Vec<(u64, B256)> {
        self.params.checkpoint_ladder.clone()
    }
}
