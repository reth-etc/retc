//! Ethereum Classic chain specifications for Reth: [`EtcHardfork`] and [`EtcForkBlocks`] (the fork
//! schedule, with Ethereum aliases so the fork id matches the network's), [`EtcChainSpec`] with
//! the [`EtcHardforks`] trait, the [`CLASSIC`] and [`MORDOR`] specs, the release checkpoint,
//! the Ethereum Classic genesis format and [`EtcChainSpecParser`] for `--chain`. The difficulty
//! formula is in [`difficulty`].

mod bootnodes;
mod checkpoint;
mod classic;
pub mod difficulty;
mod genesis_format;
mod hardfork;
mod mordor;
mod parser;
mod spec;

pub use bootnodes::{
    classic_nodes, mordor_nodes, CLASSIC_BOOTNODES, CLASSIC_DNS_NETWORK, MORDOR_BOOTNODES,
    MORDOR_DNS_NETWORK,
};
pub use classic::{
    CLASSIC, CLASSIC_CHAIN_ID, CLASSIC_ECIP1010_LENGTH, CLASSIC_ECIP1017_ERA_ROUNDS,
    CLASSIC_NETWORK_ID,
};
pub use difficulty::DEFAULT_MINIMUM_DIFFICULTY;
pub use hardfork::{
    EtcForkBlocks, EtcHardfork, EtcHardforks, ETCHASH_EPOCH_LENGTH, ETHASH_EPOCH_LENGTH,
};
pub use mordor::{
    mordor_genesis, MORDOR, MORDOR_CHAIN_ID, MORDOR_ECIP1017_ERA_ROUNDS, MORDOR_NETWORK_ID,
};
pub use parser::{chain_value_parser, ethereum_network, EtcChainSpecParser, SUPPORTED_CHAINS};
pub use spec::{EtcChainSpec, EtcGenesisConfig, EtcParams, WASP_BASE_FEE_PARAMS};

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use alloy_consensus::constants::MAINNET_GENESIS_HASH;
    use alloy_primitives::{b256, U256};
    use reth_chainspec::{
        make_genesis_header, EthChainSpec, EthereumHardfork, EthereumHardforks, ForkHash, ForkId,
        Hardforks, Head,
    };

    /// EIP-2124 fork id vectors of Classic mainnet.
    pub(crate) const CLASSIC_FORK_IDS: &[(u64, [u8; 4], u64)] = &[
        (0, [0xfc, 0x64, 0xec, 0x04], 1_150_000),
        (1_149_999, [0xfc, 0x64, 0xec, 0x04], 1_150_000),
        (1_150_000, [0x97, 0xc2, 0xc3, 0x4c], 2_500_000),
        (2_499_999, [0x97, 0xc2, 0xc3, 0x4c], 2_500_000),
        (2_500_000, [0xdb, 0x06, 0x80, 0x3f], 3_000_000),
        (2_999_999, [0xdb, 0x06, 0x80, 0x3f], 3_000_000),
        (3_000_000, [0xaf, 0xf4, 0xbe, 0xd4], 5_000_000),
        (4_999_999, [0xaf, 0xf4, 0xbe, 0xd4], 5_000_000),
        (5_000_000, [0xf7, 0x9a, 0x63, 0xc0], 5_900_000),
        (5_899_999, [0xf7, 0x9a, 0x63, 0xc0], 5_900_000),
        (5_900_000, [0x74, 0x48, 0x99, 0xd6], 8_772_000),
        (8_771_999, [0x74, 0x48, 0x99, 0xd6], 8_772_000),
        (8_772_000, [0x51, 0x8b, 0x59, 0xc6], 9_573_000),
        (9_572_999, [0x51, 0x8b, 0x59, 0xc6], 9_573_000),
        (9_573_000, [0x7b, 0xa2, 0x28, 0x82], 10_500_839),
        (10_500_838, [0x7b, 0xa2, 0x28, 0x82], 10_500_839),
        (10_500_839, [0x90, 0x07, 0xbf, 0xcc], 11_700_000),
        (11_699_999, [0x90, 0x07, 0xbf, 0xcc], 11_700_000),
        (11_700_000, [0xdb, 0x63, 0xa1, 0xca], 13_189_133),
        (13_189_132, [0xdb, 0x63, 0xa1, 0xca], 13_189_133),
        (13_189_133, [0x0f, 0x6b, 0xf1, 0x87], 14_525_000),
        (14_524_999, [0x0f, 0x6b, 0xf1, 0x87], 14_525_000),
        (14_525_000, [0x7f, 0xd1, 0xbb, 0x25], 19_250_000),
        (19_249_999, [0x7f, 0xd1, 0xbb, 0x25], 19_250_000),
        (19_250_000, [0xbe, 0x46, 0xd5, 0x7c], 0),
        (19_250_001, [0xbe, 0x46, 0xd5, 0x7c], 0),
    ];

    pub(crate) const MORDOR_FORK_IDS: &[(u64, [u8; 4], u64)] = &[
        (0, [0x17, 0x57, 0x82, 0xaa], 301_243),
        (301_242, [0x17, 0x57, 0x82, 0xaa], 301_243),
        (301_243, [0x60, 0x4f, 0x6e, 0xe1], 999_983),
        (999_982, [0x60, 0x4f, 0x6e, 0xe1], 999_983),
        (999_983, [0xf4, 0x2f, 0x55, 0x39], 2_520_000),
        (2_519_999, [0xf4, 0x2f, 0x55, 0x39], 2_520_000),
        (2_520_000, [0x66, 0xb5, 0xc2, 0x86], 3_985_893),
        (3_985_892, [0x66, 0xb5, 0xc2, 0x86], 3_985_893),
        (3_985_893, [0x92, 0xb3, 0x23, 0xe0], 5_520_000),
        (5_519_999, [0x92, 0xb3, 0x23, 0xe0], 5_520_000),
        (5_520_000, [0x8c, 0x9b, 0x17, 0x97], 9_957_000),
        (9_956_999, [0x8c, 0x9b, 0x17, 0x97], 9_957_000),
        (9_957_000, [0x3a, 0x6b, 0x00, 0xd7], 0),
        (9_957_001, [0x3a, 0x6b, 0x00, 0xd7], 0),
    ];

    pub(crate) fn check_fork_ids(spec: &EtcChainSpec, vectors: &[(u64, [u8; 4], u64)]) {
        for &(number, hash, next) in vectors {
            let head = Head { number, ..Default::default() };
            assert_eq!(
                spec.fork_id(&head),
                ForkId { hash: ForkHash(hash), next },
                "fork id mismatch at block {number}"
            );
        }
    }

    /// The RLP items of a header, each with its own RLP header.
    pub(crate) fn header_items(header: &alloy_consensus::Header) -> Vec<Vec<u8>> {
        let encoded = alloy_rlp::encode(header);
        let mut payload = encoded.as_slice();
        let list = alloy_rlp::Header::decode(&mut payload).unwrap();
        assert!(list.list);
        let mut rest = &payload[..list.payload_length];
        let mut items = Vec::new();
        while !rest.is_empty() {
            let start = rest;
            let item = alloy_rlp::Header::decode(&mut rest).unwrap();
            let len = start.len() - rest.len() + item.payload_length;
            items.push(start[..len].to_vec());
            rest = &rest[item.payload_length..];
        }
        items
    }

    #[test]
    fn classic_fork_ids_match_the_reference_vectors() {
        check_fork_ids(&CLASSIC, CLASSIC_FORK_IDS);
        assert_eq!(
            CLASSIC.latest_fork_id(),
            ForkId { hash: ForkHash([0xbe, 0x46, 0xd5, 0x7c]), next: 0 }
        );
    }

    #[test]
    fn mordor_fork_ids_match_the_reference_vectors() {
        check_fork_ids(&MORDOR, MORDOR_FORK_IDS);
    }

    #[test]
    fn classic_genesis_is_ethereum_mainnet_genesis() {
        assert_eq!(CLASSIC.genesis_hash(), MAINNET_GENESIS_HASH);
        // Recompute the hash from the header to make sure the pinned hash is honest.
        let header = make_genesis_header(CLASSIC.genesis(), &CLASSIC.inner.hardforks);
        assert_eq!(header.hash_slow(), MAINNET_GENESIS_HASH);
        assert_eq!(CLASSIC.chain_id(), CLASSIC_CHAIN_ID);
        assert_eq!(CLASSIC.network_id(), CLASSIC_NETWORK_ID);
        assert_eq!(CLASSIC.genesis_header().difficulty, U256::from(0x4_0000_0000u64));
        assert_eq!(CLASSIC.genesis_header().gas_limit, 5000);
        assert!(CLASSIC.genesis_header().base_fee_per_gas.is_none());
        assert_eq!(CLASSIC.genesis().alloc.len(), 8893);
    }

    #[test]
    fn mordor_genesis_hash_matches_the_reference_hash() {
        let reference = b256!("0xa68ebde7932eccb177d38d55dcc6461a019dd795a681e59b5a3e4f3a7259a3f1");
        let header = make_genesis_header(MORDOR.genesis(), &MORDOR.inner.hardforks);
        assert_eq!(header.hash_slow(), reference);
        assert_eq!(MORDOR.genesis_hash(), reference);
        assert_eq!(MORDOR.chain_id(), MORDOR_CHAIN_ID);
        assert_eq!(MORDOR.network_id(), MORDOR_NETWORK_ID);
        assert!(MORDOR.genesis().alloc.is_empty());
    }

    #[test]
    fn classic_never_merges_and_has_no_fee_market() {
        for number in [0, 1_920_000, 14_525_000, 19_250_000, u64::MAX] {
            assert!(!CLASSIC.is_paris_active_at_block(number));
            assert!(!CLASSIC.is_london_active_at_block(number));
            assert!(!CLASSIC.is_ethereum_fork_active_at_block(EthereumHardfork::Dao, number));
        }
        assert!(!CLASSIC.is_shanghai_active_at_timestamp(u64::MAX));
        assert!(!CLASSIC.is_cancun_active_at_timestamp(u64::MAX));
        assert!(CLASSIC.final_paris_total_difficulty().is_none());
        assert!(CLASSIC.deposit_contract().is_none());
        assert!(CLASSIC.blob_params_at_timestamp(u64::MAX).is_none());
    }

    #[test]
    fn classic_aliases_shared_forks() {
        // Spurious Dragon is aliased to Die Hard; `etc_evm::spec` removes EIP-161/170 from the
        // Die Hard window itself.
        assert!(!CLASSIC.is_spurious_dragon_active_at_block(2_999_999));
        assert!(CLASSIC.is_spurious_dragon_active_at_block(3_000_000));
        assert!(!CLASSIC.is_byzantium_active_at_block(8_771_999));
        assert!(CLASSIC.is_byzantium_active_at_block(8_772_000));
        assert!(CLASSIC.is_petersburg_active_at_block(9_573_000));
        assert!(CLASSIC.is_istanbul_active_at_block(10_500_839));
        assert!(CLASSIC.is_berlin_active_at_block(13_189_133));
        assert!(CLASSIC.is_tangerine_whistle_active_at_block(2_500_000));
        assert!(!CLASSIC.is_tangerine_whistle_active_at_block(2_499_999));
    }

    #[test]
    fn etc_parameters() {
        assert_eq!(CLASSIC.ecip1017_era_rounds(), 5_000_000);
        assert_eq!(CLASSIC.ecip1017_block(), Some(5_000_000));
        assert_eq!(CLASSIC.ecip1010_pause_block(), Some(3_000_000));
        assert_eq!(CLASSIC.ecip1010_length(), Some(2_000_000));
        assert_eq!(CLASSIC.ecip1041_block(), Some(5_900_000));
        assert_eq!(CLASSIC.ecip1099_block(), Some(11_700_000));
        assert_eq!(CLASSIC.ethash_epoch_length(11_699_999), 30_000);
        assert_eq!(CLASSIC.ethash_epoch_length(11_700_000), 60_000);
        assert!(CLASSIC.required_block_hash(1_920_000).is_some());
        assert!(CLASSIC.required_block_hash(1_920_001).is_none());
        assert_eq!(MORDOR.ecip1017_era_rounds(), 2_000_000);
        assert_eq!(MORDOR.ecip1017_block(), Some(0));
        assert_eq!(MORDOR.ecip1010_pause_block(), None);
        assert_eq!(MORDOR.ecip1041_block(), Some(0));
        assert_eq!(MORDOR.ethash_epoch_length(2_520_000), 60_000);
    }

    #[test]
    fn bootnodes_are_not_ethereum_mainnet() {
        assert_eq!(CLASSIC.bootnodes().unwrap().len(), 3);
        assert_eq!(MORDOR.bootnodes().unwrap().len(), 1);
        assert_eq!(CLASSIC.params.dns_network.as_deref(), Some(CLASSIC_DNS_NETWORK));
        assert_eq!(MORDOR.params.dns_network.as_deref(), Some(MORDOR_DNS_NETWORK));
    }
}
