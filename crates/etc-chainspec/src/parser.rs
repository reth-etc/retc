//! `--chain` value parser for the `retc` CLI.

use crate::{
    genesis_format::{is_etc_genesis_format, read_mixhash},
    EtcChainSpec, CLASSIC, MORDOR,
};
use alloy_chains::Chain;
use alloy_genesis::Genesis;
use reth_cli::chainspec::ChainSpecParser;
use std::{fs, path::PathBuf, sync::Arc};

/// Chains supported by `retc`. The first value is the default.
pub const SUPPORTED_CHAINS: &[&str] = &["classic", "mordor"];

/// The Ethereum network a chain id belongs to, for the ids Reth ships Ethereum infrastructure for
/// (those with a DNS discovery tree in `alloy-chains`: mainnet, Sepolia, Holesky, Hoodi and the
/// retired Goerli, Ropsten and Rinkeby). Reth keys its other Ethereum-only hosts (ERA, snapshot
/// discovery) on the same chains; other ids, which a private network may reuse, have none of it.
pub fn ethereum_network(chain_id: u64) -> Option<String> {
    let chain = Chain::from_id(chain_id);
    chain.public_dns_network_protocol()?;
    chain.named().map(|named| named.to_string())
}

/// Refuses a genesis whose chain id is one of [`ethereum_network`]: Reth would apply Ethereum's
/// DNS discovery tree, ERA hosts and snapshot checks to it, which this binary does not run.
fn reject_ethereum(chain_id: u64) -> eyre::Result<()> {
    if let Some(network) = ethereum_network(chain_id) {
        eyre::bail!(
            "chain id {chain_id} is Ethereum's {network}: this binary runs Ethereum Classic \
             networks (classic is 61, mordor is 63) and private networks. Reth would give a \
             chain with this id Ethereum's DNS discovery tree, ERA hosts and snapshots, so a \
             genesis file must use a chain id that no Ethereum network has"
        );
    }
    Ok(())
}

/// The text of a genesis given as a path or inline, as Reth's `parse_genesis` reads it.
fn read_genesis(s: &str) -> eyre::Result<String> {
    match fs::read_to_string(PathBuf::from(s)) {
        Ok(raw) => Ok(raw),
        Err(_) if s.contains('{') => Ok(s.to_string()),
        Err(err) => Err(err.into()),
    }
}

/// Parses a built-in chain name or a genesis (path or inline JSON), in the Ethereum Classic genesis
/// format or else by [`EtcChainSpec::from_genesis`]. An Ethereum chain id is refused.
pub fn chain_value_parser(s: &str) -> eyre::Result<Arc<EtcChainSpec>> {
    Ok(match s {
        "classic" => CLASSIC.clone(),
        "mordor" => MORDOR.clone(),
        _ => {
            // Read once: `s` may be a pipe.
            let raw = read_genesis(s)?;
            let mut genesis: Genesis = serde_json::from_str(&raw)?;
            reject_ethereum(genesis.config.chain_id)?;
            if is_etc_genesis_format(&genesis) {
                if let Some(mix_hash) = read_mixhash(&raw)? {
                    genesis.mix_hash = mix_hash;
                }
                Arc::new(EtcChainSpec::from_etc_genesis_format(genesis)?)
            } else {
                Arc::new(EtcChainSpec::from_genesis(genesis)?)
            }
        }
    })
}

/// Ethereum Classic chain specification parser.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct EtcChainSpecParser;

impl ChainSpecParser for EtcChainSpecParser {
    type ChainSpec = EtcChainSpec;

    const SUPPORTED_CHAINS: &'static [&'static str] = SUPPORTED_CHAINS;

    fn parse(s: &str) -> eyre::Result<Arc<Self::ChainSpec>> {
        chain_value_parser(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        EtcHardfork, EtcHardforks, EtcParams, CLASSIC_CHAIN_ID, CLASSIC_NETWORK_ID,
        MORDOR_CHAIN_ID, MORDOR_NETWORK_ID,
    };
    use reth_chainspec::{
        EthChainSpec, EthereumHardfork, EthereumHardforks, ForkCondition, Hardforks, Head,
    };
    use std::collections::BTreeMap;

    /// A `config` section for Classic written with the ETC keys only.
    const ETC_KEYS_CLASSIC_CONFIG: &str = r#"{
    "chainId": 61,
    "homesteadBlock": 1150000,
    "ecip1015Block": 2500000,
    "eip150Block": 2500000,
    "dieHardBlock": 3000000,
    "gothamBlock": 5000000,
    "ecip1041Block": 5900000,
    "ecip1017EraRounds": 5000000,
    "byzantiumBlock": 8772000,
    "atlantisBlock": 8772000,
    "constantinopleBlock": 9573000,
    "petersburgBlock": 9573000,
    "aghartaBlock": 9573000,
    "istanbulBlock": 10500839,
    "phoenixBlock": 10500839,
    "thanosBlock": 11700000,
    "berlinBlock": 13189133,
    "magnetoBlock": 13189133,
    "mystiqueBlock": 14525000,
    "spiralBlock": 19250000,
    "ethash": {}
  }"#;

    /// A `config` section for Mordor written with the ETC keys only: no Homestead, Tangerine,
    /// Die Hard, Gotham or ECIP-1041 keys, everything before Agharta is implied by Byzantium.
    const ETC_KEYS_MORDOR_CONFIG: &str = r#"{
    "chainId": 63,
    "byzantiumBlock": 0,
    "atlantisBlock": 0,
    "constantinopleBlock": 301243,
    "petersburgBlock": 301243,
    "aghartaBlock": 301243,
    "istanbulBlock": 999983,
    "phoenixBlock": 999983,
    "ecip1017EraRounds": 2000000,
    "thanosBlock": 2520000,
    "berlinBlock": 3985893,
    "magnetoBlock": 3985893,
    "mystiqueBlock": 5520000,
    "spiralBlock": 9957000,
    "ethash": {}
  }"#;

    const MORDOR_GENESIS_FIELDS: &str = r#"
  "nonce": "0x0",
  "timestamp": "0x5d9676db",
  "extraData": "0x70686f656e697820636869636b656e206162737572642062616e616e61",
  "gasLimit": "0x2fefd8",
  "difficulty": "0x20000",
  "mixHash": "0x0000000000000000000000000000000000000000000000000000000000000000",
  "coinbase": "0x0000000000000000000000000000000000000000",
  "alloc": {}"#;

    /// [`EtcChainSpec::from_genesis`] on a file that also has keys of the Ethereum Classic
    /// genesis format: `--chain` reads it by that format, which ignores the other keys.
    fn previous_reading(s: &str) -> EtcChainSpec {
        assert!(is_etc_genesis_format(&serde_json::from_str(s).unwrap()));
        EtcChainSpec::from_genesis(serde_json::from_str(s).unwrap()).unwrap()
    }

    #[test]
    fn parse_known_chains() {
        assert_eq!(EtcChainSpecParser::parse("classic").unwrap().chain_id(), CLASSIC_CHAIN_ID);
        assert_eq!(EtcChainSpecParser::parse("mordor").unwrap().chain_id(), MORDOR_CHAIN_ID);
        assert_eq!(EtcChainSpecParser::default_value(), Some("classic"));
        for &chain in EtcChainSpecParser::SUPPORTED_CHAINS {
            EtcChainSpecParser::parse(chain).unwrap();
        }
    }

    #[test]
    fn parse_genesis_file_with_etc_keys() {
        // A Mordor-like genesis written with the Ethereum keys for the shared forks and ETC keys
        // for the rest. `daoForkBlock` and `terminalTotalDifficulty` must be ignored.
        let s = format!(
            r#"{{
  "config": {{
    "chainId": 63,
    "networkId": 7,
    "homesteadBlock": 0,
    "daoForkBlock": 1920000,
    "daoForkSupport": false,
    "eip150Block": 0,
    "eip155Block": 0,
    "eip158Block": 0,
    "byzantiumBlock": 0,
    "constantinopleBlock": 301243,
    "petersburgBlock": 301243,
    "istanbulBlock": 999983,
    "berlinBlock": 3985893,
    "terminalTotalDifficulty": 1,
    "gothamBlock": 0,
    "ecip1017EraRounds": 2000000,
    "ecip1041Block": 0,
    "thanosBlock": 2520000,
    "mystiqueBlock": 5520000,
    "spiralBlock": 9957000,
    "ethash": {{}}
  }},{MORDOR_GENESIS_FIELDS}
}}"#
        );
        let spec = previous_reading(&s);
        assert_eq!(spec.genesis_hash(), MORDOR.genesis_hash());
        assert_eq!(spec.chain_id(), 63);
        assert_eq!(spec.network_id(), 7);
        assert_eq!(spec.ecip1017_era_rounds(), 2_000_000);
        assert!(spec.is_byzantium_active_at_block(0));
        assert!(!spec.is_paris_active_at_block(u64::MAX));
        assert!(!spec.is_london_active_at_block(u64::MAX));
        assert!(!spec.is_shanghai_active_at_timestamp(u64::MAX));
        assert_eq!(spec.ethereum_fork_activation(EthereumHardfork::Dao), ForkCondition::Never);
        assert!(spec.is_etc_fork_active_at_block(EtcHardfork::Spiral, 9_957_000));
        assert!(!spec.is_etc_fork_active_at_block(EtcHardfork::Spiral, 9_956_999));
        assert_eq!(spec.latest_fork_id(), MORDOR.latest_fork_id());
        assert_eq!(spec.inner.hardforks, MORDOR.inner.hardforks);
    }

    #[test]
    fn etc_keys_classic_genesis_matches_the_built_in_spec() {
        // The file has no `networkId`, `ecip1010PauseBlock` or `ecip1010Length`; the
        // built-in spec is the reference for what they must default to.
        let s = format!(r#"{{ "config": {ETC_KEYS_CLASSIC_CONFIG}, "alloc": {{}} }}"#);
        let spec = previous_reading(&s);
        assert_eq!(spec.inner.hardforks, CLASSIC.inner.hardforks);
        assert_eq!(
            spec.params,
            EtcParams {
                required_block_hashes: BTreeMap::new(),
                checkpoint: None,
                checkpoint_ladder: Vec::new(),
                ..CLASSIC.params.clone()
            }
        );
        assert_eq!(spec.network_id(), CLASSIC_NETWORK_ID);
        assert_eq!(spec.ecip1010_pause_block(), Some(3_000_000));
        assert_eq!(spec.ecip1010_length(), Some(2_000_000));
        assert_eq!(spec.bootnodes(), CLASSIC.bootnodes());
    }

    #[test]
    fn etc_keys_mordor_genesis_matches_the_built_in_spec() {
        let s = format!(r#"{{ "config": {ETC_KEYS_MORDOR_CONFIG},{MORDOR_GENESIS_FIELDS} }}"#);
        let spec = previous_reading(&s);
        assert_eq!(spec.genesis_hash(), MORDOR.genesis_hash());
        assert_eq!(spec.inner.hardforks, MORDOR.inner.hardforks);
        assert_eq!(
            spec.params,
            EtcParams {
                required_block_hashes: BTreeMap::new(),
                checkpoint: None,
                checkpoint_ladder: Vec::new(),
                ..MORDOR.params.clone()
            }
        );
        assert_eq!(spec.network_id(), MORDOR_NETWORK_ID);
        // The bomb is removed at genesis, so ECIP-1010 never applies.
        assert_eq!(spec.ecip1041_block(), Some(0));
        assert_eq!(spec.ecip1010_pause_block(), None);
        assert_eq!(spec.ecip1010_length(), None);
    }

    #[test]
    fn the_fork_id_counts_the_bomb_pause_and_its_end() {
        // Neither is another fork's block here: pause 60, Gotham 70, end 80, ECIP-1041 90.
        let s = r#"{ "config": { "chainId": 1337, "homesteadBlock": 0, "eip150Block": 0,
            "dieHardBlock": 50, "ecip1010PauseBlock": 60, "ecip1010Length": 20,
            "gothamBlock": 70, "ecip1041Block": 90, "atlantisBlock": 100, "ethash": {} },
            "alloc": {} }"#;
        let spec = previous_reading(s);
        let next = |number| spec.fork_id(&Head { number, ..Default::default() }).next;
        assert_eq!([50, 60, 70, 80, 90].map(next), [60, 70, 80, 90, 100]);
    }

    #[test]
    fn gotham_before_die_hard_does_not_freeze_the_bomb() {
        // Gotham at 100,000 before Die Hard at 300,000: no pause, the bomb grows as in Homestead.
        let s = r#"{ "config": { "chainId": 1337, "homesteadBlock": 0, "eip150Block": 0,
            "dieHardBlock": 300000, "gothamBlock": 100000, "atlantisBlock": 900000,
            "ethash": {} }, "alloc": {} }"#;
        let spec = EtcChainSpec::from_genesis(serde_json::from_str(s).unwrap()).unwrap();
        assert_eq!((spec.ecip1010_pause_block(), spec.ecip1010_length()), (Some(300_000), Some(0)));
        let params = crate::difficulty::DifficultyParams::from_chain_spec(&spec);
        let floor = alloy_primitives::U256::from(131_072u64);
        let parent =
            alloy_consensus::Header { number: 500_000, difficulty: floor, ..Default::default() };
        // 13 seconds leave the Homestead step at zero: above the floor is the bomb of period 5.
        let difficulty = crate::difficulty::calculate_difficulty(&params, &parent, 13);
        assert_eq!(difficulty, floor + alloy_primitives::U256::from(8u8));
    }

    #[test]
    fn unknown_chain_gets_no_bootnodes() {
        let s =
            r#"{ "config": { "chainId": 1337, "byzantiumBlock": 0, "ethash": {} }, "alloc": {} }"#;
        let spec = EtcChainSpecParser::parse(s).unwrap();
        assert_eq!(spec.network_id(), 1337);
        // `Some(empty)` keeps Reth from falling back to the Ethereum mainnet bootnodes.
        assert_eq!(spec.bootnodes(), Some(Vec::new()));
        assert!(spec.params.dns_network.is_none());
        assert_eq!(
            spec.ethereum_fork_activation(EthereumHardfork::Homestead),
            ForkCondition::Block(0)
        );
        assert_eq!(
            spec.ethereum_fork_activation(EthereumHardfork::SpuriousDragon),
            ForkCondition::Block(0)
        );
        assert_eq!(spec.etc_fork_activation(EtcHardfork::Defuse), ForkCondition::Block(0));
        assert_eq!(spec.etc_fork_activation(EtcHardfork::Thanos), ForkCondition::Never);
    }

    #[test]
    fn only_the_built_in_networks_have_a_checkpoint() {
        // The two public networks carry the checkpoint of the release.
        for (name, spec) in [("classic", &*CLASSIC), ("mordor", &*MORDOR)] {
            let built_in = EtcChainSpecParser::parse(name).unwrap();
            assert_eq!(built_in.checkpoint(), spec.checkpoint());
            let (number, hash) = built_in.checkpoint().expect("the file holds a checkpoint");
            assert!(number > 0 && !hash.is_zero());
        }
        // A genesis file never does, whatever its chain id: it need not be the public network,
        // and a checkpoint of another chain would exclude every block of it.
        for chain_id in [61, 63, 1337] {
            let s = format!(
                r#"{{ "config": {{ "chainId": {chain_id}, "byzantiumBlock": 0, "ethash": {{}} }}, "alloc": {{}} }}"#
            );
            let spec = EtcChainSpecParser::parse(&s).unwrap();
            assert_eq!(spec.checkpoint(), None, "chain id {chain_id}");
        }
    }

    #[test]
    fn required_blocks_pins_and_checkpoint_are_separate_fields_of_the_spec() {
        // The spec keeps the pins (`required_block_pins`) and the checkpoint apart; a genesis file
        // has neither, whatever its chain id. `RequiredBlocks::from_sources` unites them.
        let pins = |spec: &EtcChainSpec| {
            spec.params.required_block_hashes.keys().copied().collect::<Vec<u64>>()
        };
        assert_eq!(pins(&CLASSIC), [1_920_000, 2_500_000]);
        assert_eq!(pins(&MORDOR), [840_013, 840_014]);
        for spec in [&*CLASSIC, &*MORDOR] {
            let (number, _) = spec.checkpoint().expect("the file holds a checkpoint");
            assert!(!spec.params.required_block_hashes.contains_key(&number));
            assert_eq!(spec.required_block_hash(number), None);
            // The trait's views, which the unified set is built from.
            assert_eq!(spec.release_checkpoint(), spec.checkpoint());
            let listed: Vec<u64> =
                spec.required_block_pins().into_iter().map(|(number, _)| number).collect();
            assert_eq!(listed, pins(spec));
            for (number, hash) in spec.required_block_pins() {
                assert_eq!(spec.required_block_hash(number), Some(hash));
            }
        }
        for chain_id in [61, 63, 1337] {
            let s = format!(
                r#"{{ "config": {{ "chainId": {chain_id}, "byzantiumBlock": 0, "ethash": {{}} }}, "alloc": {{}} }}"#
            );
            let spec = EtcChainSpecParser::parse(&s).unwrap();
            assert!(spec.params.required_block_hashes.is_empty(), "chain id {chain_id}");
            assert!(spec.required_block_pins().is_empty(), "chain id {chain_id}");
            assert_eq!(spec.release_checkpoint(), None, "chain id {chain_id}");
            assert_eq!(spec.required_block_hash(1_920_000), None, "chain id {chain_id}");
        }
    }

    fn genesis_with_chain_id(chain_id: u64) -> String {
        format!(
            r#"{{ "config": {{ "chainId": {chain_id}, "byzantiumBlock": 0, "ethash": {{}} }},
                 "alloc": {{}} }}"#
        )
    }

    #[test]
    fn a_genesis_with_an_ethereum_chain_id_is_rejected() {
        // Mainnet, Sepolia, Holesky, Hoodi, and the retired Goerli, Ropsten and Rinkeby.
        for chain_id in [1, 11_155_111, 17_000, 560_048, 5, 3, 4] {
            let error = EtcChainSpecParser::parse(&genesis_with_chain_id(chain_id)).unwrap_err();
            let message = error.to_string();
            let start = format!("chain id {chain_id} is Ethereum's ");
            assert!(message.starts_with(&start), "{message}");
            assert!(message.contains("Ethereum Classic"), "{message}");
            assert!(message.contains("DNS discovery tree"), "{message}");
        }
    }

    #[test]
    fn the_rule_is_the_dns_tree_of_alloy_chains() {
        for id in 0..=600_000_u64 {
            let has_tree = Chain::from_id(id).public_dns_network_protocol().is_some();
            assert_eq!(ethereum_network(id).is_some(), has_tree, "chain id {id}");
        }
        // The ETC chains are not Ethereum's.
        for id in [crate::CLASSIC_CHAIN_ID, crate::MORDOR_CHAIN_ID] {
            assert_eq!(ethereum_network(id), None);
            EtcChainSpecParser::parse(&genesis_with_chain_id(id)).unwrap();
        }
    }

    #[test]
    fn a_private_network_may_reuse_a_named_id_that_has_no_ethereum_infrastructure() {
        // 1337 is `NamedChain::Dev`: named by `alloy-chains`, no DNS tree, no ERA host, no
        // snapshots. Optimism (10) and 61_000 (the e2e tests') are not Ethereum networks either.
        for chain_id in [1337, 10, 61_000] {
            EtcChainSpecParser::parse(&genesis_with_chain_id(chain_id)).unwrap();
        }
        assert!(Chain::from_id(1337).named().is_some());
    }

    #[test]
    fn zero_era_rounds_is_rejected() {
        // `etc_evm::rewards::block_era` divides by the era length from block 1 on.
        let s = r#"{ "config": { "chainId": 1337, "ecip1017EraRounds": 0, "ethash": {} }, "alloc": {} }"#;
        let error = EtcChainSpecParser::parse(s).unwrap_err();
        assert_eq!(error.to_string(), "ecip1017EraRounds must be greater than zero");
    }

    fn genesis_with_minimum(chain_id: u64, minimum: u64) -> String {
        format!(
            r#"{{ "config": {{ "chainId": {chain_id}, "minimumDifficulty": {minimum},
                 "ethash": {{}} }}, "alloc": {{}} }}"#
        )
    }

    #[test]
    fn minimum_difficulty_absent_is_131072() {
        let spec = EtcChainSpecParser::parse(&genesis_with_chain_id(1337)).unwrap();
        assert_eq!(spec.minimum_difficulty(), 131_072);
    }

    #[test]
    fn minimum_difficulty_is_read() {
        let spec = EtcChainSpecParser::parse(&genesis_with_minimum(1337, 16)).unwrap();
        assert_eq!(spec.minimum_difficulty(), 16);
        assert_eq!(spec.params.minimum_difficulty, 16);
    }

    #[test]
    fn minimum_difficulty_zero_is_refused() {
        let error = EtcChainSpecParser::parse(&genesis_with_minimum(1337, 0)).unwrap_err();
        assert_eq!(error.to_string(), "minimumDifficulty must be greater than zero");
    }

    #[test]
    fn minimum_difficulty_other_on_chain_61_or_63_is_refused() {
        for chain_id in [CLASSIC_CHAIN_ID, MORDOR_CHAIN_ID] {
            let error = EtcChainSpecParser::parse(&genesis_with_minimum(chain_id, 16)).unwrap_err();
            assert_eq!(
                error.to_string(),
                format!("minimumDifficulty must be 131072 on chain id {chain_id}")
            );
            let spec = EtcChainSpecParser::parse(&genesis_with_minimum(chain_id, 131_072)).unwrap();
            assert_eq!(spec.minimum_difficulty(), 131_072);
        }
    }

    /// A private chain with Spiral at genesis and Wasp at `wasp`, written with the Wasp keys.
    fn wasp_genesis(wasp: u64, extra: &str) -> String {
        format!(
            r#"{{ "config": {{ "chainId": 1337, "byzantiumBlock": 0, "constantinopleBlock": 0,
                "istanbulBlock": 0, "berlinBlock": 0, "mystiqueBlock": 0, "spiralBlock": 0,
                "eip1153FBlock": {wasp}, "eip1559FBlock": {wasp}, "eip5656FBlock": {wasp},
                "eip6780FBlock": {wasp}, "eip7702FBlock": {wasp}{extra}, "ethash": {{}} }},
                "difficulty": "0x20000", "gasLimit": "0x7a1200", "alloc": {{}} }}"#
        )
    }

    /// [`EtcChainSpec::from_genesis`] on a [`wasp_genesis`]: its `spiralBlock` makes `--chain` read
    /// it by the Ethereum Classic genesis format, which schedules Wasp with `waspBlock`.
    fn from_wasp_keys(s: &str) -> eyre::Result<EtcChainSpec> {
        EtcChainSpec::from_genesis(serde_json::from_str(s)?)
    }

    #[test]
    fn the_wasp_keys_schedule_wasp_and_its_london_alias() {
        let spec = from_wasp_keys(&wasp_genesis(100, "")).unwrap();
        assert_eq!(spec.etc_fork_activation(EtcHardfork::Wasp), ForkCondition::Block(100));
        assert_eq!(
            spec.ethereum_fork_activation(EthereumHardfork::London),
            ForkCondition::Block(100)
        );
        assert!(!spec.is_wasp_active_at_block(99));
        assert!(spec.is_wasp_active_at_block(100));
        // The fork id counts the Wasp block (EIP-2124), once for both forks of that block.
        let next = |number| spec.fork_id(&Head { number, ..Default::default() }).next;
        assert_eq!(next(99), 100);
        assert_eq!(next(100), 0);
        assert_ne!(
            spec.fork_id(&Head { number: 99, ..Default::default() }).hash,
            spec.fork_id(&Head { number: 100, ..Default::default() }).hash
        );
        // The genesis has no base fee before Wasp.
        assert_eq!(spec.genesis_header().base_fee_per_gas, None);
        // The elasticity and initial base fee of Wasp are accepted too.
        let extra = r#", "eip1559ElasticityMultiplier": 1, "eip1559InitialBaseFee": 0"#;
        let same = from_wasp_keys(&wasp_genesis(100, extra)).unwrap();
        assert_eq!(same.inner.hardforks, spec.inner.hardforks);
    }

    #[test]
    fn without_the_wasp_keys_the_fork_id_has_no_wasp_entry() {
        let spec = EtcChainSpecParser::parse(&genesis_with_chain_id(1337)).unwrap();
        assert_eq!(spec.etc_fork_activation(EtcHardfork::Wasp), ForkCondition::Never);
        assert_eq!(spec.latest_fork_id().next, 0);
        for spec in [&*CLASSIC, &*MORDOR] {
            assert_eq!(spec.etc_fork_activation(EtcHardfork::Wasp), ForkCondition::Never);
            assert_eq!(
                spec.ethereum_fork_activation(EthereumHardfork::London),
                ForkCondition::Never
            );
        }
    }

    #[test]
    fn the_wasp_keys_must_name_one_block() {
        let s = wasp_genesis(100, "").replace(r#""eip7702FBlock": 100"#, r#""eip7702FBlock": 101"#);
        let message = from_wasp_keys(&s).unwrap_err().to_string();
        assert!(message.starts_with("Wasp activates its EIPs together"), "{message}");
        let s = wasp_genesis(100, "").replace(r#", "eip5656FBlock": 100"#, "");
        assert!(from_wasp_keys(&s).is_err());
    }

    #[test]
    fn other_fee_parameters_than_wasps_are_refused() {
        let error = |extra| from_wasp_keys(&wasp_genesis(100, extra)).unwrap_err();
        assert_eq!(
            error(r#", "eip1559ElasticityMultiplier": 2"#).to_string(),
            "eip1559ElasticityMultiplier must be 1 (ECIP-1131)"
        );
        assert_eq!(
            error(r#", "eip1559InitialBaseFee": 1000000000"#).to_string(),
            "eip1559InitialBaseFee must be 0 (ECIP-1131)"
        );
    }

    #[test]
    fn the_base_fee_is_zero_from_the_wasp_block_and_absent_before() {
        let spec = from_wasp_keys(&wasp_genesis(100, "")).unwrap();
        let parent = |number, base_fee_per_gas| alloy_consensus::Header {
            number,
            gas_limit: 8_000_000,
            gas_used: 8_000_000,
            base_fee_per_gas,
            ..Default::default()
        };
        // The first Wasp block, whose parent has no base fee (ECIP-1131 test case 1).
        assert_eq!(spec.next_block_base_fee(&parent(99, None), 0), Some(0));
        // A full parent does not raise it (test cases 2 and 3).
        assert_eq!(spec.next_block_base_fee(&parent(100, Some(0)), 0), Some(0));
        let three_quarters =
            alloy_consensus::Header { gas_used: 6_000_000, ..parent(100, Some(0)) };
        assert_eq!(spec.next_block_base_fee(&three_quarters, 0), Some(0));
        assert_eq!(spec.next_block_base_fee(&parent(98, None), 0), None);
        // The elasticity is 1: the gas target is the gas limit.
        assert_eq!(spec.base_fee_params_at_timestamp(0).elasticity_multiplier, 1);
    }

    #[test]
    fn a_genesis_in_wasp_has_a_zero_base_fee_and_refuses_another() {
        // ECIP-1131 test case 14.
        let spec = from_wasp_keys(&wasp_genesis(0, "")).unwrap();
        let header = spec.genesis_header();
        assert_eq!(header.base_fee_per_gas, Some(0));
        assert_eq!(header.withdrawals_root, None);
        assert_eq!(header.parent_beacon_block_root, None);
        assert_eq!(header.requests_hash, None);
        // 16 items, the base fee encoded as the empty string.
        let items = crate::tests::header_items(header);
        assert_eq!(items.len(), 16);
        assert_eq!(items[15], [0x80]);

        let zero = wasp_genesis(0, "").replace(r#""alloc""#, r#""baseFeePerGas": "0x0", "alloc""#);
        assert_eq!(from_wasp_keys(&zero).unwrap().genesis_hash(), spec.genesis_hash());
        let other = wasp_genesis(0, "").replace(r#""alloc""#, r#""baseFeePerGas": "0x7", "alloc""#);
        assert_eq!(
            from_wasp_keys(&other).unwrap_err().to_string(),
            "baseFeePerGas of the genesis must be 0 with Wasp at genesis (ECIP-1131)"
        );
        // Before Wasp the genesis has no base fee, whatever the file says.
        let later = wasp_genesis(5, "").replace(r#""alloc""#, r#""baseFeePerGas": "0x7", "alloc""#);
        assert_eq!(from_wasp_keys(&later).unwrap().genesis_header().base_fee_per_gas, None);
    }

    #[test]
    fn builtin_specs_report_131072() {
        assert_eq!(CLASSIC.minimum_difficulty(), 131_072);
        assert_eq!(MORDOR.minimum_difficulty(), 131_072);
        assert_eq!(EtcParams::default().minimum_difficulty, 131_072);
    }
}
