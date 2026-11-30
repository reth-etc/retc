//! Ethereum Classic mainnet (chain id 61, network id 1).

use crate::{
    bootnodes::{classic_nodes, CLASSIC_DNS_NETWORK},
    checkpoint::{built_in, built_in_ladder, CLASSIC_CHECKPOINT},
    EtcChainSpec, EtcForkBlocks, EtcParams,
};
use alloy_chains::Chain;
use alloy_genesis::{ChainConfig, EthashConfig};
use alloy_primitives::b256;
use reth_chainspec::MAINNET;
use std::sync::{Arc, LazyLock};

/// Ethereum Classic mainnet chain id.
pub const CLASSIC_CHAIN_ID: u64 = 61;

/// Ethereum Classic mainnet network id. It collides with Ethereum mainnet, so peers are told apart
/// by the EIP-2124 fork id.
pub const CLASSIC_NETWORK_ID: u64 = 1;

/// ECIP-1017 era length on mainnet.
pub const CLASSIC_ECIP1017_ERA_ROUNDS: u64 = 5_000_000;

/// ECIP-1010 pause length on mainnet: the bomb resumes at 5,000,000 delayed by this many blocks.
pub const CLASSIC_ECIP1010_LENGTH: u64 = 2_000_000;

/// The Ethereum Classic mainnet spec. Its genesis block is byte-identical to Ethereum mainnet's,
/// so the allocation is reused from Reth's bundled genesis and only the chain config differs.
pub static CLASSIC: LazyLock<Arc<EtcChainSpec>> = LazyLock::new(|| {
    let mut genesis = MAINNET.genesis().clone();
    let blocks = EtcForkBlocks::classic();
    genesis.config = ChainConfig {
        chain_id: CLASSIC_CHAIN_ID,
        homestead_block: blocks.homestead,
        dao_fork_block: None,
        dao_fork_support: false,
        eip150_block: blocks.gas_reprice,
        eip155_block: blocks.die_hard,
        eip158_block: blocks.atlantis,
        byzantium_block: blocks.atlantis,
        constantinople_block: blocks.agharta,
        petersburg_block: blocks.agharta,
        istanbul_block: blocks.phoenix,
        berlin_block: blocks.magneto,
        ethash: Some(EthashConfig {}),
        ..Default::default()
    };
    let params = EtcParams {
        network_id: CLASSIC_NETWORK_ID,
        ecip1017_era_rounds: CLASSIC_ECIP1017_ERA_ROUNDS,
        minimum_difficulty: 131_072,
        ecip1010_pause_block: blocks.die_hard,
        ecip1010_length: Some(CLASSIC_ECIP1010_LENGTH),
        // What the pins are and why they stay: `docs/architecture/sync.md`, "What the pins are".
        required_block_hashes: [
            (
                1_920_000,
                b256!("0x94365e3a8c0b35089c1d1195081fe7489b528a84b22199c916180db8b28ade7f"),
            ),
            (
                2_500_000,
                b256!("0xca12c63534f565899681965528d536c52cb05b7c48e269c2a6cb77ad864d878a"),
            ),
        ]
        .into_iter()
        .collect(),
        checkpoint: built_in("classic", CLASSIC_CHECKPOINT),
        checkpoint_ladder: built_in_ladder("classic", CLASSIC_CHECKPOINT),
        bootnodes: classic_nodes(),
        dns_network: Some(CLASSIC_DNS_NETWORK.to_string()),
    };
    Arc::new(EtcChainSpec::new(Chain::from_id(CLASSIC_CHAIN_ID), genesis, blocks, params))
});
