//! The Ethereum Classic genesis format: EIP-7949's genesis file with the ETC fork keys in `config`.
//! Unknown keys are ignored, but a key alloy types (`ChainConfig` fields such as `ethash`, `clique`
//! or `daoForkSupport`) is still type-checked; the file is not checked against the format's schema.
//! Retc also reads `waspBlock`, the Wasp block (ECIP-1132), which the format does not list yet.

use crate::{EtcChainSpec, EtcForkBlocks, EtcParams, CLASSIC_ECIP1017_ERA_ROUNDS};
use alloy_chains::Chain;
use alloy_genesis::Genesis;
use alloy_primitives::B256;
use serde::Deserialize;

/// A `config` with any of these keys is in the format (`homesteadBlock` is also go-ethereum's).
const MARKER_KEYS: [&str; 12] = [
    "gasRepriceBlock",
    "dieHardBlock",
    "gothamBlock",
    "defuseDifficultyBombBlock",
    "atlantisBlock",
    "aghartaBlock",
    "phoenixBlock",
    "thanosBlock",
    "magnetoBlock",
    "mystiqueBlock",
    "spiralBlock",
    "waspBlock",
];

/// The `config` keys of the format that alloy's `ChainConfig` leaves in its extra fields.
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FormatConfig {
    network_id: Option<u64>,
    ecip1017_era_rounds: Option<u64>,
    gas_reprice_block: Option<u64>,
    die_hard_block: Option<u64>,
    gotham_block: Option<u64>,
    defuse_difficulty_bomb_block: Option<u64>,
    atlantis_block: Option<u64>,
    agharta_block: Option<u64>,
    phoenix_block: Option<u64>,
    thanos_block: Option<u64>,
    magneto_block: Option<u64>,
    mystique_block: Option<u64>,
    spiral_block: Option<u64>,
    wasp_block: Option<u64>,
}

/// Whether a genesis is in the format: its `config` has a marker key that is not null.
pub(crate) fn is_etc_genesis_format(genesis: &Genesis) -> bool {
    let fields = &genesis.config.extra_fields;
    MARKER_KEYS.iter().any(|key| fields.get(*key).is_some_and(|value| !value.is_null()))
}

/// The `mixhash` of a genesis text. UPSTREAM SHIM (`docs/UPSTREAM_SHIMS.md`, item 17): alloy's
/// `Genesis` reads only `mixHash`, while the format names the field `mixhash`, as EIP-7949 does.
pub(crate) fn read_mixhash(raw: &str) -> eyre::Result<Option<B256>> {
    #[derive(Deserialize)]
    struct MixHash {
        mixhash: Option<B256>,
    }
    let mix_hash =
        serde_json::from_str::<MixHash>(raw).map_err(|err| eyre::eyre!("`mixhash`: {err}"))?;
    Ok(mix_hash.mixhash)
}

impl EtcChainSpec {
    /// Builds an ETC chain spec from a genesis in the format ([`is_etc_genesis_format`]): each
    /// fork key is its fork's block, an absent fork never activates and none defaults to another.
    pub(crate) fn from_etc_genesis_format(mut genesis: Genesis) -> eyre::Result<Self> {
        let fields = &genesis.config.extra_fields;
        let format = fields.deserialize_as::<FormatConfig>().map_err(|err| {
            // Name the key: the error of a deserialized map has no path.
            let bad = |key: &&&str| {
                fields.get_deserialized::<Option<u64>>(**key).is_some_and(|v| v.is_err())
            };
            match ["networkId", "ecip1017EraRounds"].iter().chain(&MARKER_KEYS).find(bad) {
                Some(key) => eyre::eyre!("`config.{key}`: {err}"),
                None => err.into(),
            }
        })?;
        let chain_id = genesis.config.chain_id;
        let blocks = EtcForkBlocks {
            homestead: genesis.config.homestead_block,
            gas_reprice: format.gas_reprice_block,
            die_hard: format.die_hard_block,
            gotham: format.gotham_block,
            defuse: format.defuse_difficulty_bomb_block,
            atlantis: format.atlantis_block,
            agharta: format.agharta_block,
            phoenix: format.phoenix_block,
            thanos: format.thanos_block,
            magneto: format.magneto_block,
            mystique: format.mystique_block,
            spiral: format.spiral_block,
            wasp: format.wasp_block,
        };
        let ecip1017_era_rounds = format.ecip1017_era_rounds.unwrap_or(CLASSIC_ECIP1017_ERA_ROUNDS);
        // Not a rule of the format: `etc_evm::rewards::block_era` divides by it.
        eyre::ensure!(ecip1017_era_rounds > 0, "ecip1017EraRounds must be greater than zero");
        let (ecip1010_pause_block, ecip1010_length) = blocks.ecip1010_pause(None);
        genesis.config = blocks.chain_config(chain_id);
        // Header fields the format does not define are ignored like any other unknown key.
        genesis.number = None;
        genesis.parent_hash = None;
        genesis.excess_blob_gas = None;
        genesis.blob_gas_used = None;
        genesis.slot_number = None;
        // ECIP-1131: a genesis in Wasp has a zero base fee; before Wasp the field is ignored.
        if blocks.wasp == Some(0) {
            eyre::ensure!(
                genesis.base_fee_per_gas.is_none_or(|fee| fee == 0),
                "baseFeePerGas of the genesis must be 0 with Wasp at genesis (ECIP-1131)"
            );
        }
        genesis.base_fee_per_gas = (blocks.wasp == Some(0)).then_some(0);
        let params = EtcParams {
            network_id: format.network_id.unwrap_or(chain_id),
            ecip1017_era_rounds,
            ecip1010_pause_block,
            ecip1010_length,
            ..Default::default()
        };
        Ok(Self::new(Chain::from_id(chain_id), genesis, blocks, params))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        difficulty::DifficultyParams,
        tests::{check_fork_ids, CLASSIC_FORK_IDS, MORDOR_FORK_IDS},
        EtcChainSpecParser, EtcHardfork, EtcHardforks, CLASSIC, MORDOR,
    };
    use alloy_primitives::b256;
    use reth_chainspec::{EthChainSpec, EthereumHardfork, EthereumHardforks, ForkCondition};
    use reth_cli::chainspec::ChainSpecParser;
    use serde_json::{json, Value};
    use std::sync::Arc;

    const MAINNET_HASH: B256 =
        b256!("0xd4e56740f876aef8c010b86a40d5f56745a118d0906a34e69aec8c0db1cb8fa3");
    const MORDOR_HASH: B256 =
        b256!("0xa68ebde7932eccb177d38d55dcc6461a019dd795a681e59b5a3e4f3a7259a3f1");

    fn parse(file: &Value) -> eyre::Result<Arc<EtcChainSpec>> {
        EtcChainSpecParser::parse(&file.to_string())
    }

    /// A built-in network written in the format: its genesis with `mixhash`, and a `config` of
    /// the format's keys only.
    fn format_file(preset: &EtcChainSpec, blocks: EtcForkBlocks) -> Value {
        let mut file = serde_json::to_value(preset.genesis()).unwrap();
        let top = file.as_object_mut().unwrap();
        let mix_hash = top.remove("mixHash").unwrap();
        top.insert("mixhash".into(), mix_hash);
        let mut config = json!({
            "chainId": preset.chain_id(),
            "networkId": preset.network_id(),
            "ecip1017EraRounds": preset.ecip1017_era_rounds(),
        });
        let keys = [
            ("homesteadBlock", blocks.homestead),
            ("gasRepriceBlock", blocks.gas_reprice),
            ("dieHardBlock", blocks.die_hard),
            ("gothamBlock", blocks.gotham),
            ("defuseDifficultyBombBlock", blocks.defuse),
            ("atlantisBlock", blocks.atlantis),
            ("aghartaBlock", blocks.agharta),
            ("phoenixBlock", blocks.phoenix),
            ("thanosBlock", blocks.thanos),
            ("magnetoBlock", blocks.magneto),
            ("mystiqueBlock", blocks.mystique),
            ("spiralBlock", blocks.spiral),
            ("waspBlock", blocks.wasp),
        ];
        for (key, block) in keys {
            if let Some(block) = block {
                config[key] = json!(block);
            }
        }
        top.insert("config".into(), config);
        file
    }

    fn mordor_with(edit: impl FnOnce(&mut Value)) -> Value {
        let mut file = format_file(&MORDOR, EtcForkBlocks::mordor());
        edit(&mut file);
        file
    }

    /// The consensus of `spec` is the preset's; pins, checkpoint and boot nodes are not in the
    /// format.
    fn check_rules_match_preset(spec: &EtcChainSpec, preset: &EtcChainSpec) {
        assert_eq!(spec.genesis_header(), preset.genesis_header());
        assert_eq!(spec.genesis().config, preset.genesis().config);
        assert_eq!(spec.genesis().alloc, preset.genesis().alloc);
        assert_eq!(spec.inner.hardforks, preset.inner.hardforks);
        assert_eq!(
            DifficultyParams::from_chain_spec(spec),
            DifficultyParams::from_chain_spec(preset)
        );
        let in_format = EtcParams {
            network_id: preset.network_id(),
            ecip1017_era_rounds: preset.ecip1017_era_rounds(),
            ecip1010_pause_block: preset.ecip1010_pause_block(),
            ecip1010_length: preset.ecip1010_length(),
            ..Default::default()
        };
        assert_eq!(spec.params, in_format);
    }

    #[test]
    fn mainnet_in_the_format_is_classic() {
        let spec = parse(&format_file(&CLASSIC, EtcForkBlocks::classic())).unwrap();
        assert_eq!(spec.genesis_hash(), MAINNET_HASH);
        check_fork_ids(&spec, CLASSIC_FORK_IDS);
        check_rules_match_preset(&spec, &CLASSIC);
    }

    #[test]
    fn mordor_in_the_format_is_mordor() {
        let spec = parse(&mordor_with(|_| {})).unwrap();
        assert_eq!(spec.genesis_hash(), MORDOR_HASH);
        check_fork_ids(&spec, MORDOR_FORK_IDS);
        check_rules_match_preset(&spec, &MORDOR);
    }

    #[test]
    fn unknown_keys_and_fields_are_ignored() {
        let spec = parse(&mordor_with(|file| {
            file["config"]["fooBlock"] = json!(100);
            file["config"]["byzantiumBlock"] = json!(5);
            file["config"]["minimumDifficulty"] = json!(16);
            file["fooField"] = json!("0x1");
        }))
        .unwrap();
        assert_eq!(spec.genesis_hash(), MORDOR_HASH);
        check_rules_match_preset(&spec, &MORDOR);
    }

    #[test]
    fn absent_forks_never_activate_and_none_defaults_to_another() {
        let spec = parse(&mordor_with(|file| {
            file["config"] = json!({ "chainId": 1337, "homesteadBlock": 0, "spiralBlock": 10 });
        }))
        .unwrap();
        // The fork flags; the EVM rule set at Spiral still has the earlier forks' changes.
        assert!(spec.is_etc_fork_active_at_block(EtcHardfork::Spiral, 10));
        for fork in [EtcHardfork::DieHard, EtcHardfork::Atlantis, EtcHardfork::Thanos] {
            assert_eq!(spec.etc_fork_activation(fork), ForkCondition::Never);
        }
        assert_eq!(
            spec.ethereum_fork_activation(EthereumHardfork::Tangerine),
            ForkCondition::Never
        );
        assert_eq!(spec.ecip1010_pause_block(), None);
        assert_eq!(spec.ethash_epoch_length(u64::MAX), 30_000);
    }

    #[test]
    fn the_mix_hash_is_read_from_mixhash() {
        // Mainnet's and Mordor's are zero, so their hashes do not show it.
        let mix_hash = B256::repeat_byte(0x11);
        let spec = parse(&mordor_with(|file| file["mixhash"] = json!(mix_hash))).unwrap();
        assert_eq!(spec.genesis_header().mix_hash, mix_hash);
        assert_ne!(spec.genesis_hash(), MORDOR_HASH);
        // Alloy's `mixHash` is read too; with both, `mixhash` is the one.
        let spec = parse(&mordor_with(|file| {
            file.as_object_mut().unwrap().remove("mixhash");
            file["mixHash"] = json!(mix_hash);
        }))
        .unwrap();
        assert_eq!(spec.genesis_header().mix_hash, mix_hash);
        let spec = parse(&mordor_with(|file| file["mixHash"] = json!(mix_hash))).unwrap();
        assert_eq!(spec.genesis_header().mix_hash, B256::ZERO);
    }

    #[test]
    fn network_id_defaults_to_the_chain_id_and_era_rounds_to_5_000_000() {
        let spec = parse(&mordor_with(|file| {
            let config = file["config"].as_object_mut().unwrap();
            config.remove("networkId");
            config.remove("ecip1017EraRounds");
        }))
        .unwrap();
        assert_eq!(spec.network_id(), 63);
        assert_eq!(spec.ecip1017_era_rounds(), 5_000_000);
    }

    #[test]
    fn zero_era_rounds_is_refused() {
        let error = parse(&mordor_with(|file| file["config"]["ecip1017EraRounds"] = json!(0)));
        assert_eq!(error.unwrap_err().to_string(), "ecip1017EraRounds must be greater than zero");
    }

    /// The ECIP-1010 pause block and length of a file with `config`.
    fn ecip1010(config: Value) -> (Option<u64>, Option<u64>) {
        let spec = parse(&mordor_with(|file| file["config"] = config)).unwrap();
        (spec.ecip1010_pause_block(), spec.ecip1010_length())
    }

    #[test]
    fn the_bomb_is_paused_from_die_hard_to_gotham() {
        let pause = ecip1010(json!({ "chainId": 1337, "dieHardBlock": 300_000,
            "gothamBlock": 700_000, "defuseDifficultyBombBlock": 900_000 }));
        assert_eq!(pause, (Some(300_000), Some(400_000)));
        // Without Gotham the pause never ends; with Gotham at or before Die Hard there is none.
        assert_eq!(ecip1010(json!({ "chainId": 1337, "dieHardBlock": 300 })), (Some(300), None));
        let same = ecip1010(json!({ "chainId": 1337, "dieHardBlock": 300, "gothamBlock": 300 }));
        assert_eq!(same, (Some(300), Some(0)));
        let before = ecip1010(json!({ "chainId": 1337, "dieHardBlock": 300, "gothamBlock": 100 }));
        assert_eq!(before, (Some(300), Some(0)));
    }

    #[test]
    fn etchash_starts_at_thanos() {
        let spec = parse(&mordor_with(|file| {
            file["config"] = json!({ "chainId": 1337, "thanosBlock": 100 });
        }))
        .unwrap();
        assert_eq!(spec.ethash_epoch_length(99), 30_000);
        assert_eq!(spec.ethash_epoch_length(100), 60_000);
    }

    #[test]
    fn homestead_block_alone_is_not_the_format_and_each_marker_key_is() {
        let config = |config: Value| -> Genesis {
            serde_json::from_value(json!({ "config": config, "alloc": {} })).unwrap()
        };
        assert!(!is_etc_genesis_format(&config(json!({ "chainId": 1337, "homesteadBlock": 0 }))));
        for key in MARKER_KEYS {
            assert!(is_etc_genesis_format(&config(json!({ "chainId": 1337, key: 0 }))), "{key}");
            // A null value is no key, as the previous reading takes it.
            assert!(
                !is_etc_genesis_format(&config(json!({ "chainId": 1337, key: null }))),
                "{key}"
            );
        }
    }

    #[test]
    fn header_fields_outside_the_format_are_ignored() {
        let spec = parse(&mordor_with(|file| {
            file["number"] = json!("0x1");
            file["parentHash"] = json!(B256::repeat_byte(0x11));
            file["baseFeePerGas"] = json!("0x7");
        }))
        .unwrap();
        assert_eq!(spec.genesis_hash(), MORDOR_HASH);
    }

    #[test]
    fn a_file_on_disk_is_read_once_with_its_mixhash() {
        let mix_hash = B256::repeat_byte(0x11);
        let path = std::env::temp_dir().join(format!("retc-mixhash-{}.json", std::process::id()));
        std::fs::write(&path, mordor_with(|file| file["mixhash"] = json!(mix_hash)).to_string())
            .unwrap();
        let spec = EtcChainSpecParser::parse(path.to_str().unwrap());
        std::fs::remove_file(&path).unwrap();
        assert_eq!(spec.unwrap().genesis_header().mix_hash, mix_hash);
    }

    #[test]
    fn refusals_in_the_format() {
        let error = |edit: fn(&mut Value)| parse(&mordor_with(edit)).unwrap_err().to_string();
        let ethereum = error(|file| file["config"]["chainId"] = json!(1));
        assert!(ethereum.starts_with("chain id 1 is Ethereum's "), "{ethereum}");
        let fork = error(|file| file["config"]["thanosBlock"] = json!("abc"));
        assert!(fork.starts_with("`config.thanosBlock`: invalid type"), "{fork}");
        let mix_hash = error(|file| file["mixhash"] = json!("0x1234"));
        assert!(mix_hash.starts_with("`mixhash`: invalid string length"), "{mix_hash}");
    }

    /// The genesis of wasp-devnet-0, with Wasp at `wasp`.
    fn wasp_devnet(wasp: Value) -> Value {
        json!({
            "config": {
                "chainId": 655_271_796, "networkId": 655_271_796, "homesteadBlock": 0,
                "gasRepriceBlock": 0, "dieHardBlock": 0, "gothamBlock": 0,
                "defuseDifficultyBombBlock": 0, "atlantisBlock": 0, "aghartaBlock": 0,
                "phoenixBlock": 0, "thanosBlock": 0, "magnetoBlock": 0, "mystiqueBlock": 0,
                "spiralBlock": 0, "waspBlock": wasp, "ecip1017EraRounds": 5_000_000
            },
            "nonce": "0x0",
            "timestamp": "0x6b25c900",
            "extraData": "0x776173702d6465766e65742d30",
            "gasLimit": "0x7a1200",
            "difficulty": "0x1000000",
            "mixhash": B256::ZERO,
            "coinbase": "0x0000000000000000000000000000000000000000",
            "alloc": {}
        })
    }

    #[test]
    fn wasp_devnet_0_activates_wasp_at_its_wasp_block() {
        let spec = parse(&wasp_devnet(json!(100))).unwrap();
        assert_eq!(
            spec.genesis_hash(),
            b256!("0x4ae796ad25dfc961be00469749ee356b1433acdde5d13e6b0befa019514663e8")
        );
        check_fork_ids(
            &spec,
            &[
                (0, [0x3e, 0x50, 0xe5, 0x31], 100),
                (99, [0x3e, 0x50, 0xe5, 0x31], 100),
                (100, [0x25, 0x9d, 0xae, 0x6b], 0),
            ],
        );
        assert_eq!(spec.etc_fork_activation(EtcHardfork::Wasp), ForkCondition::Block(100));
        assert_eq!(
            spec.ethereum_fork_activation(EthereumHardfork::London),
            ForkCondition::Block(100)
        );
        assert_eq!(spec.genesis().config.london_block, Some(100));
        assert_eq!(spec.genesis_header().base_fee_per_gas, None);
        assert_eq!(spec.network_id(), 655_271_796);
        // Before Wasp the genesis base fee is ignored like any header field outside the format.
        let mut file = wasp_devnet(json!(100));
        file["baseFeePerGas"] = json!("0x7");
        assert_eq!(parse(&file).unwrap().genesis_hash(), spec.genesis_hash());
    }

    #[test]
    fn a_genesis_in_wasp_has_a_zero_base_fee_and_refuses_another() {
        let spec = parse(&wasp_devnet(json!(0))).unwrap();
        assert!(spec.is_wasp_active_at_block(0));
        let header = spec.genesis_header();
        assert_eq!(header.base_fee_per_gas, Some(0));
        // 16 items, the base fee encoded as the empty string.
        let items = crate::tests::header_items(header);
        assert_eq!(items.len(), 16);
        assert_eq!(items[15], [0x80]);

        let mut zero = wasp_devnet(json!(0));
        zero["baseFeePerGas"] = json!("0x0");
        assert_eq!(parse(&zero).unwrap().genesis_hash(), spec.genesis_hash());
        let mut other = wasp_devnet(json!(0));
        other["baseFeePerGas"] = json!("0x7");
        assert_eq!(
            parse(&other).unwrap_err().to_string(),
            "baseFeePerGas of the genesis must be 0 with Wasp at genesis (ECIP-1131)"
        );
    }

    #[test]
    fn a_null_wasp_block_does_not_make_the_format() {
        let file = |wasp: Value| {
            json!({ "config": { "chainId": 1337, "byzantiumBlock": 0, "waspBlock": wasp },
                "alloc": {} })
        };
        let genesis = |wasp| serde_json::from_value::<Genesis>(file(wasp)).unwrap();
        assert!(!is_etc_genesis_format(&genesis(Value::Null)));
        assert!(is_etc_genesis_format(&genesis(json!(10))));
        // Read the previous way, a null `waspBlock` schedules nothing.
        let spec = parse(&file(Value::Null)).unwrap();
        assert_eq!(spec.etc_fork_activation(EtcHardfork::Wasp), ForkCondition::Never);
        assert_eq!(spec.etc_fork_activation(EtcHardfork::Atlantis), ForkCondition::Block(0));
    }

    #[test]
    fn a_genesis_without_config_is_not_in_the_format() {
        let genesis: Genesis = serde_json::from_str(r#"{ "alloc": {} }"#).unwrap();
        assert!(!is_etc_genesis_format(&genesis));
    }
}
