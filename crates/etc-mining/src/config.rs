//! The mining configuration, sanitized once with a warning per replaced value.

use alloy_primitives::{Address, Bytes};
use std::time::Duration;
use tracing::warn;

/// Longest extra data a header may carry, in bytes.
pub const MAX_EXTRA_DATA_LEN: usize = 32;
/// Default template recommit interval.
pub const DEFAULT_RECOMMIT: Duration = Duration::from_secs(2);
/// The minimum recommit interval.
pub const MIN_RECOMMIT: Duration = Duration::from_secs(1);
/// Default gas limit that mined blocks vote toward.
pub const DEFAULT_GAS_LIMIT_TARGET: u64 = 30_000_000;
/// Default minimum gas price, 1 gwei.
pub const DEFAULT_GAS_PRICE: u128 = 1_000_000_000;

/// What the miner needs to build and serve work.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MiningConfig {
    etherbase: Address,
    extra_data: Bytes,
    recommit: Duration,
    gas_limit_target: u64,
    gas_price: u128,
    noverify: bool,
}

impl MiningConfig {
    /// Builds a configuration; `None` takes the default. As in the reference behaviour an invalid
    /// value is replaced with a warning: extra data over 32 bytes by none, a recommit interval
    /// below 1s by 1s, a zero gas price by the default. Never fails.
    pub fn new(
        etherbase: Address,
        extra_data: Bytes,
        recommit: Option<Duration>,
        gas_limit_target: Option<u64>,
        gas_price: Option<u128>,
        noverify: bool,
    ) -> Self {
        let extra_data = if extra_data.len() > MAX_EXTRA_DATA_LEN {
            let limit = MAX_EXTRA_DATA_LEN;
            warn!(extra = %extra_data, limit, "Miner extra data exceed limit");
            Bytes::new()
        } else {
            extra_data
        };
        let recommit = match recommit {
            Some(provided) if provided < MIN_RECOMMIT => {
                warn!(?provided, updated = ?MIN_RECOMMIT, "Sanitizing miner recommit interval");
                MIN_RECOMMIT
            }
            Some(provided) => provided,
            None => DEFAULT_RECOMMIT,
        };
        let gas_price = match gas_price {
            Some(0) => {
                let updated = DEFAULT_GAS_PRICE;
                warn!(provided = 0, updated, "Sanitizing invalid miner gas price");
                DEFAULT_GAS_PRICE
            }
            Some(price) => price,
            None => DEFAULT_GAS_PRICE,
        };
        Self {
            etherbase,
            extra_data,
            recommit,
            gas_limit_target: gas_limit_target.unwrap_or(DEFAULT_GAS_LIMIT_TARGET),
            gas_price,
            noverify,
        }
    }

    /// The reward address, zero when none is configured.
    pub const fn etherbase(&self) -> Address {
        self.etherbase
    }

    /// The configured reward address; a zero address counts as none.
    pub fn configured_etherbase(&self) -> Option<Address> {
        (!self.etherbase.is_zero()).then_some(self.etherbase)
    }

    /// The extra data of mined blocks.
    pub const fn extra_data(&self) -> &Bytes {
        &self.extra_data
    }

    /// The interval between template rebuilds.
    pub const fn recommit(&self) -> Duration {
        self.recommit
    }

    /// The gas limit mined blocks vote toward.
    pub const fn gas_limit_target(&self) -> u64 {
        self.gas_limit_target
    }

    /// The minimum gas price in wei.
    pub const fn gas_price(&self) -> u128 {
        self.gas_price
    }

    /// Whether the seal check of submitted solutions is skipped.
    pub const fn noverify(&self) -> bool {
        self.noverify
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn build(extra: Bytes, recommit: Option<Duration>, gas_price: Option<u128>) -> MiningConfig {
        MiningConfig::new(Address::ZERO, extra, recommit, None, gas_price, false)
    }

    #[test]
    fn config_drops_extradata_over_32_bytes() {
        let exact = Bytes::from(vec![1; 32]);
        assert_eq!(build(exact.clone(), None, None).extra_data(), &exact);
        assert!(build(Bytes::from(vec![1; 33]), None, None).extra_data().is_empty());
    }

    #[test]
    fn config_raises_recommit_below_one_second() {
        let short = Duration::from_millis(999);
        assert_eq!(build(Bytes::new(), Some(short), None).recommit(), MIN_RECOMMIT);
        let config = build(Bytes::new(), Some(Duration::from_millis(1500)), None);
        assert_eq!(config.recommit(), Duration::from_millis(1500));
        assert_eq!(build(Bytes::new(), None, None).recommit(), DEFAULT_RECOMMIT);
    }

    #[test]
    fn config_gas_limit_target_defaults_to_30m_and_takes_a_given_value() {
        assert_eq!(build(Bytes::new(), None, None).gas_limit_target(), 30_000_000);
        let config =
            MiningConfig::new(Address::ZERO, Bytes::new(), None, Some(8_000_000), None, false);
        assert_eq!(config.gas_limit_target(), 8_000_000);
    }

    #[test]
    fn config_replaces_a_zero_gas_price_with_the_default() {
        let cases = [(Some(0), DEFAULT_GAS_PRICE), (None, DEFAULT_GAS_PRICE), (Some(7), 7)];
        for (given, expected) in cases {
            assert_eq!(build(Bytes::new(), None, given).gas_price(), expected, "{given:?}");
        }
    }

    #[test]
    fn a_zero_etherbase_counts_as_none() {
        assert_eq!(build(Bytes::new(), None, None).configured_etherbase(), None);
        let etherbase = Address::repeat_byte(0xe7);
        let config = MiningConfig::new(etherbase, Bytes::new(), None, None, None, false);
        assert_eq!(config.configured_etherbase(), Some(etherbase));
    }
}
