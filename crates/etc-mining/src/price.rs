//! The miner's minimum gas price, a cell shared by the pool, the template build and the RPC.

use alloy_consensus::Transaction;
use std::sync::{Arc, RwLock};

/// A shared price in wei; 0 means "not applied". `AtomicU128` is unstable, hence the lock.
#[derive(Debug, Clone, Default)]
pub struct MinerGasPrice(Arc<RwLock<u128>>);

impl MinerGasPrice {
    /// The current price in wei, 0 when none is applied.
    pub fn get(&self) -> u128 {
        *self.0.read().unwrap_or_else(|e| e.into_inner())
    }

    /// Stores a price in wei.
    pub fn set(&self, price: u128) {
        *self.0.write().unwrap_or_else(|e| e.into_inner()) = price;
    }

    /// Whether the current price keeps `tx` out: it is not `local` and pays less per gas. The one
    /// rule of the pool's admission, the template's selection and `miner_setGasPrice`'s pruning.
    pub fn excludes<T: Transaction + ?Sized>(&self, tx: &T, local: bool) -> bool {
        let floor = self.get();
        floor != 0 && !local && tx.priority_fee_or_price() < floor
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloy_consensus::TxLegacy;

    #[test]
    fn price_cell_starts_unapplied() {
        let cell = MinerGasPrice::default();
        assert_eq!(cell.get(), 0);
        let shared = cell.clone();
        shared.set(7);
        assert_eq!(cell.get(), 7);
    }

    #[test]
    fn excludes_only_a_remote_transaction_below_a_set_price() {
        let tx = |gas_price| TxLegacy { gas_price, ..Default::default() };
        let cell = MinerGasPrice::default();
        assert!(!cell.excludes(&tx(0), false), "an unapplied price excludes nothing");
        cell.set(5);
        assert!(cell.excludes(&tx(4), false));
        assert!(!cell.excludes(&tx(4), true), "a local transaction is exempt");
        assert!(!cell.excludes(&tx(5), false), "the price itself is enough");
    }
}
