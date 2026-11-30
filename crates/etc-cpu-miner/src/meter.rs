//! The hash-rate meter: hashes counted by the search threads, reported as a one-minute
//! exponentially weighted rate into `etc-mining`'s local-rate hook.

use etc_mining::hashrate::LocalRate;
use std::{
    sync::{
        atomic::{AtomicU64, Ordering},
        Mutex,
    },
    time::{Duration, Instant},
};

/// Interval at which counted hashes are folded into the rate.
pub const TICK: Duration = Duration::from_secs(5);

/// Time constant of the rate's exponential weighting.
const WINDOW: Duration = Duration::from_secs(60);

/// Counts hashes and keeps their one-minute rate, written into a [`LocalRate`] on each tick.
#[derive(Debug)]
pub struct Meter {
    uncounted: AtomicU64,
    state: Mutex<State>,
    local: LocalRate,
}

#[derive(Debug)]
struct State {
    last_tick: Instant,
    /// Hashes per second; `None` until the first tick.
    rate: Option<f64>,
}

impl Meter {
    /// A meter whose first interval starts at `now`, reporting into `local`.
    pub const fn new(local: LocalRate, now: Instant) -> Self {
        Self {
            uncounted: AtomicU64::new(0),
            state: Mutex::new(State { last_tick: now, rate: None }),
            local,
        }
    }

    /// Records `hashes` computed since the last call.
    pub fn mark(&self, hashes: u64) {
        self.uncounted.fetch_add(hashes, Ordering::Relaxed);
    }

    /// Folds every whole [`TICK`] elapsed up to `now` into the rate and writes it to the
    /// local-rate hook. The hashes go to the first elapsed interval; later ones only decay.
    pub fn tick(&self, now: Instant) {
        let mut state = self.state.lock().unwrap_or_else(|e| e.into_inner());
        let alpha = 1.0 - (-TICK.as_secs_f64() / WINDOW.as_secs_f64()).exp();
        while now.saturating_duration_since(state.last_tick) >= TICK {
            state.last_tick += TICK;
            let hashes = self.uncounted.swap(0, Ordering::Relaxed);
            let instant = hashes as f64 / TICK.as_secs_f64();
            state.rate = Some(match state.rate {
                // The first interval sets the rate, so it does not ramp up from zero.
                None => instant,
                Some(rate) => alpha.mul_add(instant - rate, rate),
            });
        }
        self.local.set(state.rate.unwrap_or(0.0).round() as u64);
    }

    /// The one-minute rate in hashes per second as of the last tick.
    #[cfg(test)]
    pub fn rate(&self) -> f64 {
        self.state.lock().unwrap_or_else(|e| e.into_inner()).rate.unwrap_or(0.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_meter_reports_a_one_minute_rate() {
        let local = LocalRate::default();
        let start = Instant::now();
        let meter = Meter::new(local.clone(), start);

        // Nothing is folded before a whole interval has elapsed.
        meter.mark(6_000);
        meter.tick(start + TICK - Duration::from_millis(1));
        assert_eq!(meter.rate(), 0.0);
        assert_eq!(local.get(), 0);

        // A steady 1,200 H/s for a minute, marked in uneven pieces.
        for i in 1..=12u32 {
            if i > 1 {
                meter.mark(2_000);
                meter.mark(4_000);
            }
            meter.tick(start + TICK * i);
            assert_eq!(local.get(), 1_200, "tick {i}");
        }

        // A minute with no hashes decays the rate by a factor of e, skipped ticks included.
        meter.tick(start + TICK * 24 + Duration::from_millis(1));
        let expected = 1_200.0 * (-1.0f64).exp();
        assert!((meter.rate() - expected).abs() < 1e-6, "rate {}", meter.rate());
        assert_eq!(local.get(), expected.round() as u64);

        // A burst moves the rate by alpha of the gap, not to the instant rate.
        meter.mark(60_000);
        meter.tick(start + TICK * 25);
        let alpha = 1.0 - (-5.0f64 / 60.0).exp();
        let burst = alpha.mul_add(12_000.0 - expected, expected);
        assert!((meter.rate() - burst).abs() < 1e-6, "rate {}", meter.rate());
        assert_eq!(local.get(), burst.round() as u64);
    }
}
