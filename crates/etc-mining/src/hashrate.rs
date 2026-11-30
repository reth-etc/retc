//! The hash-rate table and the local-rate hook.

use alloy_primitives::B256;
use std::{
    collections::HashMap,
    sync::{
        atomic::{AtomicU64, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

/// A reported rate is dropped once older than this.
pub const RATE_TTL: Duration = Duration::from_secs(10);

/// The local miner's rate in hashes per second; the CPU miner writes its one-minute rate here.
#[derive(Debug, Clone, Default)]
pub struct LocalRate(Arc<AtomicU64>);

impl LocalRate {
    /// The current local rate.
    pub fn get(&self) -> u64 {
        self.0.load(Ordering::Relaxed)
    }

    /// Stores the local rate.
    pub fn set(&self, rate: u64) {
        self.0.store(rate, Ordering::Relaxed);
    }
}

/// Rates reported through `eth_submitHashrate`, by miner id, plus the local rate. Cheap to
/// clone; clones share the same state.
#[derive(Debug, Clone, Default)]
pub struct HashrateTable {
    remote: Arc<Mutex<HashMap<B256, (u64, Instant)>>>,
    local: LocalRate,
}

impl HashrateTable {
    /// An empty table with a local rate of 0.
    pub fn new() -> Self {
        Self::default()
    }

    /// Stores `rate` for `id`, stamped `now`.
    pub fn submit(&self, id: B256, rate: u64, now: Instant) {
        self.remote.lock().unwrap_or_else(|e| e.into_inner()).insert(id, (rate, now));
    }

    /// Drops the entries older than 10 s; called on the service's 5-second tick.
    pub fn prune(&self, now: Instant) {
        self.remote
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .retain(|_, (_, stamp)| now.saturating_duration_since(*stamp) <= RATE_TTL);
    }

    /// The remote rates summed (wrapping on overflow) plus the local rate.
    pub fn total(&self) -> u64 {
        let remote = self.remote.lock().unwrap_or_else(|e| e.into_inner());
        remote.values().fold(self.local.get(), |sum, (rate, _)| sum.wrapping_add(*rate))
    }

    /// The hook the CPU miner writes its rate into.
    pub fn local_rate(&self) -> LocalRate {
        self.local.clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hashrate_entry_expires_after_ten_seconds() {
        let table = HashrateTable::new();
        let start = Instant::now();
        table.submit(B256::with_last_byte(1), 100, start);
        table.prune(start + Duration::from_secs(10));
        assert_eq!(table.total(), 100);
        table.prune(start + Duration::from_secs(10) + Duration::from_millis(1));
        assert_eq!(table.total(), 0);
    }

    #[test]
    fn hashrate_total_sums_live_entries() {
        let table = HashrateTable::new();
        let start = Instant::now();
        table.submit(B256::with_last_byte(1), 100, start);
        table.submit(B256::with_last_byte(2), 250, start + Duration::from_secs(8));
        table.submit(B256::with_last_byte(1), 120, start + Duration::from_secs(9));
        assert_eq!(table.total(), 370);
        table.prune(start + Duration::from_secs(15));
        assert_eq!(table.total(), 370);
        table.prune(start + Duration::from_secs(19) + Duration::from_millis(1));
        assert_eq!(table.total(), 0);
    }

    #[test]
    fn hashrate_total_adds_the_local_rate() {
        let table = HashrateTable::new();
        assert_eq!(table.total(), 0);
        table.local_rate().set(40);
        table.submit(B256::with_last_byte(1), 2, Instant::now());
        assert_eq!(table.total(), 42);
        assert_eq!(table.local_rate().get(), 40);
    }
}
