//! Mordor testnet (chain id 63, network id 7).

use crate::{
    bootnodes::{mordor_nodes, MORDOR_DNS_NETWORK},
    checkpoint::{built_in, built_in_ladder, MORDOR_CHECKPOINT},
    EtcChainSpec, EtcForkBlocks, EtcParams,
};
use alloy_chains::Chain;
use alloy_genesis::{ChainConfig, EthashConfig, Genesis};
use alloy_primitives::{b256, hex, U256};
use std::sync::{Arc, LazyLock};

/// Mordor chain id.
pub const MORDOR_CHAIN_ID: u64 = 63;

/// Mordor network id.
pub const MORDOR_NETWORK_ID: u64 = 7;

/// ECIP-1017 era length on Mordor.
pub const MORDOR_ECIP1017_ERA_ROUNDS: u64 = 2_000_000;

/// Mordor genesis block.
pub fn mordor_genesis() -> Genesis {
    let blocks = EtcForkBlocks::mordor();
    Genesis {
        config: ChainConfig {
            chain_id: MORDOR_CHAIN_ID,
            homestead_block: blocks.homestead,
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
        },
        nonce: 0,
        timestamp: 0x5d96_76db,
        // "phoenix chicken absurd banana"
        extra_data: hex!("70686f656e697820636869636b656e206162737572642062616e616e61").into(),
        gas_limit: 0x2f_efd8,
        difficulty: U256::from(0x20000),
        ..Default::default()
    }
}

/// The Mordor testnet spec.
pub static MORDOR: LazyLock<Arc<EtcChainSpec>> = LazyLock::new(|| {
    let params = EtcParams {
        network_id: MORDOR_NETWORK_ID,
        ecip1017_era_rounds: MORDOR_ECIP1017_ERA_ROUNDS,
        minimum_difficulty: 131_072,
        ecip1010_pause_block: None,
        ecip1010_length: None,
        // What the pins are and why they stay: `docs/architecture/sync.md`, "What the pins are".
        required_block_hashes: [
            (840_013, b256!("0x2ceada2b191879b71a5bcf2241dd9bc50d6d953f1640e62f9c2cee941dc61c9d")),
            (840_014, b256!("0x8ec29dd692c8985b82410817bac232fc82805b746538d17bc924624fe74a0fcf")),
        ]
        .into_iter()
        .collect(),
        checkpoint: built_in("mordor", MORDOR_CHECKPOINT),
        checkpoint_ladder: built_in_ladder("mordor", MORDOR_CHECKPOINT),
        bootnodes: mordor_nodes(),
        dns_network: Some(MORDOR_DNS_NETWORK.to_string()),
    };
    Arc::new(EtcChainSpec::new(
        Chain::from_id(MORDOR_CHAIN_ID),
        mordor_genesis(),
        EtcForkBlocks::mordor(),
        params,
    ))
});
