//! The networks of the fixtures and their chain specs, built from Retc's own fork schedule.

use alloy_genesis::Genesis;
use etc_chainspec::EtcChainSpec;
use serde::{de, Deserialize, Deserializer};
use std::{
    collections::HashMap,
    fmt,
    sync::{Arc, LazyLock, Mutex},
};

/// The block at which the second fork of a transition network activates.
pub const TRANSITION_BLOCK: u64 = 5;

/// The chain id every fixture runs with.
pub const CHAIN_ID: u64 = 61;

/// An Ethereum Classic fork, named as the fixtures name it, in activation order.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum Fork {
    /// Frontier.
    Frontier,
    /// Homestead.
    Homestead,
    /// Gas Reprice (ECIP-1015).
    GasReprice,
    /// Die Hard (ECIP-1010).
    DieHard,
    /// Gotham (ECIP-1017).
    Gotham,
    /// Defuse Difficulty Bomb (ECIP-1041).
    DefuseDifficultyBomb,
    /// Atlantis.
    Atlantis,
    /// Agharta.
    Agharta,
    /// Phoenix.
    Phoenix,
    /// Thanos.
    Thanos,
    /// Magneto.
    Magneto,
    /// Mystique.
    Mystique,
    /// Spiral.
    Spiral,
    /// Wasp.
    Wasp,
}

impl Fork {
    /// Every fork, in activation order.
    pub const ALL: [Self; 14] = [
        Self::Frontier,
        Self::Homestead,
        Self::GasReprice,
        Self::DieHard,
        Self::Gotham,
        Self::DefuseDifficultyBomb,
        Self::Atlantis,
        Self::Agharta,
        Self::Phoenix,
        Self::Thanos,
        Self::Magneto,
        Self::Mystique,
        Self::Spiral,
        Self::Wasp,
    ];

    /// The name the fixtures give the fork.
    pub const fn name(self) -> &'static str {
        match self {
            Self::Frontier => "Frontier",
            Self::Homestead => "Homestead",
            Self::GasReprice => "GasReprice",
            Self::DieHard => "DieHard",
            Self::Gotham => "Gotham",
            Self::DefuseDifficultyBomb => "DefuseDifficultyBomb",
            Self::Atlantis => "Atlantis",
            Self::Agharta => "Agharta",
            Self::Phoenix => "Phoenix",
            Self::Thanos => "Thanos",
            Self::Magneto => "Magneto",
            Self::Mystique => "Mystique",
            Self::Spiral => "Spiral",
            Self::Wasp => "Wasp",
        }
    }

    /// The fork that activates after this one.
    pub fn next(self) -> Option<Self> {
        Self::ALL.into_iter().find(|fork| *fork > self)
    }

    /// The fork named `name`, if any.
    pub fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|fork| fork.name() == name)
    }

    /// The keys of the fork's activation block in the `config` [`EtcChainSpec::from_genesis`]
    /// reads. Frontier is active from genesis and has none; Wasp has one per EIP.
    const fn genesis_keys(self) -> &'static [&'static str] {
        match self {
            Self::Frontier => &[],
            Self::Homestead => &["homesteadBlock"],
            Self::GasReprice => &["ecip1015Block"],
            Self::DieHard => &["dieHardBlock"],
            Self::Gotham => &["gothamBlock"],
            Self::DefuseDifficultyBomb => &["ecip1041Block"],
            Self::Atlantis => &["atlantisBlock"],
            Self::Agharta => &["aghartaBlock"],
            Self::Phoenix => &["phoenixBlock"],
            Self::Thanos => &["thanosBlock"],
            Self::Magneto => &["magnetoBlock"],
            Self::Mystique => &["mystiqueBlock"],
            Self::Spiral => &["spiralBlock"],
            Self::Wasp => &[
                "eip1153FBlock",
                "eip1559FBlock",
                "eip5656FBlock",
                "eip6780FBlock",
                "eip7702FBlock",
            ],
        }
    }
}

impl fmt::Display for Fork {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.name())
    }
}

/// An unknown fork name is an error of the fixture, never a case to skip.
impl<'de> Deserialize<'de> for Fork {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let name = String::deserialize(deserializer)?;
        Self::from_name(&name).ok_or_else(|| de::Error::custom(format!("unknown fork {name}")))
    }
}

/// The `network` of a fixture: one fork active from genesis, or the transition from one fork to the
/// next at block [`TRANSITION_BLOCK`] (`GasRepriceToDieHardAt5`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Network {
    /// The fork is active from block 0.
    Fork(Fork),
    /// `from` is active from block 0 and `to`, the fork after it, from block [`TRANSITION_BLOCK`].
    Transition {
        /// The fork the chain starts in.
        from: Fork,
        /// The fork that activates at block 5.
        to: Fork,
    },
}

impl Network {
    /// Parses a network name; `None` for any name no fixture of this release uses.
    pub fn from_name(name: &str) -> Option<Self> {
        if let Some(fork) = Fork::from_name(name) {
            return Some(Self::Fork(fork));
        }
        Fork::ALL.into_iter().find_map(|from| {
            let to = from.next()?;
            (name == format!("{from}To{to}At{TRANSITION_BLOCK}"))
                .then_some(Self::Transition { from, to })
        })
    }

    /// Every network: each fork, and each transition from a fork to the next.
    pub fn all() -> impl Iterator<Item = Self> {
        Fork::ALL.into_iter().flat_map(|from| {
            let transition = from.next().map(|to| Self::Transition { from, to });
            std::iter::once(Self::Fork(from)).chain(transition)
        })
    }

    /// The network of the fixture directory `for_<directory>`.
    pub fn from_directory(directory: &str) -> Option<Self> {
        Self::all().find(|network| network.to_string().to_lowercase() == directory)
    }

    /// The fork active at block `number`.
    pub fn fork_at(self, number: u64) -> Fork {
        Fork::ALL
            .into_iter()
            .rev()
            .find(|fork| self.activation(*fork).is_some_and(|block| block <= number))
            .expect("Frontier is active from block 0")
    }

    /// The activation block of `fork`, `None` when the network never reaches it.
    pub fn activation(self, fork: Fork) -> Option<u64> {
        match self {
            Self::Fork(active) => (fork <= active).then_some(0),
            Self::Transition { from, to } => {
                if fork <= from {
                    Some(0)
                } else if fork == to {
                    Some(TRANSITION_BLOCK)
                } else {
                    None
                }
            }
        }
    }

    /// Retc's chain spec for the network: chain id 61 and each fork at the block `activation`
    /// gives, read by [`EtcChainSpec::from_genesis`] (not by the Ethereum Classic genesis format).
    pub fn chain_spec(self) -> Arc<EtcChainSpec> {
        static SPECS: LazyLock<Mutex<HashMap<Network, Arc<EtcChainSpec>>>> =
            LazyLock::new(Default::default);
        let mut specs = SPECS.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        specs.entry(self).or_insert_with(|| Arc::new(self.build_chain_spec())).clone()
    }

    fn build_chain_spec(self) -> EtcChainSpec {
        let mut config = serde_json::Map::new();
        config.insert("chainId".into(), CHAIN_ID.into());
        for fork in Fork::ALL {
            if let Some(block) = self.activation(fork) {
                for key in fork.genesis_keys() {
                    config.insert((*key).into(), block.into());
                }
            }
        }
        let genesis: Genesis = serde_json::from_value(serde_json::json!({
            "config": config,
            "difficulty": "0x20000",
            "gasLimit": "0x7270e00",
            "alloc": {},
        }))
        .expect("a genesis built from the fork table is valid");
        EtcChainSpec::from_genesis(genesis)
            .unwrap_or_else(|err| panic!("the chain spec of {self} is invalid: {err}"))
    }
}

impl fmt::Display for Network {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fork(fork) => fork.fmt(f),
            Self::Transition { from, to } => write!(f, "{from}To{to}At{TRANSITION_BLOCK}"),
        }
    }
}

/// An unknown network name is an error of the fixture, never a case to skip.
impl<'de> Deserialize<'de> for Network {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let name = String::deserialize(deserializer)?;
        Self::from_name(&name).ok_or_else(|| de::Error::custom(format!("unknown network {name}")))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use etc_chainspec::{EtcHardfork, EtcHardforks};
    use reth_chainspec::{EthereumHardfork, EthereumHardforks, ForkCondition};

    /// The activation block the chain spec gives `fork`, from the fork that carries it.
    fn spec_activation(spec: &EtcChainSpec, fork: Fork) -> Option<u64> {
        let condition = match fork {
            Fork::Frontier => ForkCondition::Block(0),
            Fork::Homestead => spec.ethereum_fork_activation(EthereumHardfork::Homestead),
            Fork::GasReprice => spec.ethereum_fork_activation(EthereumHardfork::Tangerine),
            Fork::DieHard => spec.etc_fork_activation(EtcHardfork::DieHard),
            Fork::Gotham => spec.etc_fork_activation(EtcHardfork::Gotham),
            Fork::DefuseDifficultyBomb => spec.etc_fork_activation(EtcHardfork::Defuse),
            Fork::Atlantis => spec.etc_fork_activation(EtcHardfork::Atlantis),
            Fork::Agharta => spec.etc_fork_activation(EtcHardfork::Agharta),
            Fork::Phoenix => spec.etc_fork_activation(EtcHardfork::Phoenix),
            Fork::Thanos => spec.etc_fork_activation(EtcHardfork::Thanos),
            Fork::Magneto => spec.etc_fork_activation(EtcHardfork::Magneto),
            Fork::Mystique => spec.etc_fork_activation(EtcHardfork::Mystique),
            Fork::Spiral => spec.etc_fork_activation(EtcHardfork::Spiral),
            Fork::Wasp => spec.etc_fork_activation(EtcHardfork::Wasp),
        };
        condition.block_number()
    }

    #[test]
    fn every_name_round_trips() {
        assert_eq!(Network::all().count(), 27);
        for network in Network::all() {
            assert_eq!(Network::from_name(&network.to_string()), Some(network));
        }
    }

    #[test]
    fn unknown_names_are_refused() {
        for name in [
            "",
            "frontier",
            "Constantinople",
            "Spiral2",
            "SpiralToHomesteadAt5",
            "WaspToSpiralAt5",
            "SpiralToWaspAt6",
            "FrontierToHomesteadAt6",
            "FrontierToGasRepriceAt5",
        ] {
            assert_eq!(Network::from_name(name), None, "{name}");
        }
    }

    #[test]
    fn every_network_builds_its_schedule() {
        for network in Network::all() {
            let spec = network.chain_spec();
            assert_eq!(spec.inner.chain.id(), CHAIN_ID, "{network}");
            for fork in Fork::ALL {
                assert_eq!(
                    spec_activation(&spec, fork),
                    network.activation(fork),
                    "{network}: {fork}"
                );
            }
        }
    }
}
