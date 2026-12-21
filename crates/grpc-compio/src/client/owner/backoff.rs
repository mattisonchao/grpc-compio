//! Connection backoff, as gRPC's connection-backoff document describes it:
//! the first retry waits about 1 s, each next one 1.6 times longer, up to
//! 120 s, each spread by ±20 % so that clients don't retry in step.

use std::time::Duration;

/// The shortest a dial may take when no connect timeout is set: gRPC's
/// `MIN_CONNECT_TIMEOUT`. A dial may take longer, as long as the wait the
/// next failure would back off for.
pub(crate) const MIN_CONNECT_TIMEOUT: Duration = Duration::from_secs(20);

/// The backoff settings.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct BackoffConfig {
    pub(crate) initial: Duration,
    pub(crate) multiplier: f64,
    /// The spread of each delay: 0.2 means ±20 %.
    pub(crate) jitter: f64,
    pub(crate) max: Duration,
}

impl Default for BackoffConfig {
    fn default() -> Self {
        BackoffConfig {
            initial: Duration::from_secs(1),
            multiplier: 1.6,
            jitter: 0.2,
            max: Duration::from_secs(120),
        }
    }
}

/// The delays between dial attempts. Its randomness comes from a seed, so a
/// test (or a seeded simulation) gets the same delays every run.
#[derive(Debug, Clone)]
pub(crate) struct Backoff {
    config: BackoffConfig,
    /// The delay before jitter that the next failure waits.
    current: Duration,
    rng: u64,
}

impl Backoff {
    pub(crate) fn new(config: BackoffConfig, seed: u64) -> Self {
        Backoff {
            config,
            current: config.initial,
            rng: seed,
        }
    }

    /// The wait after one more failure in a row.
    pub(crate) fn next_delay(&mut self) -> Duration {
        let base = self.current;
        self.current = crate::util::scale(base, self.config.multiplier).min(self.config.max);
        // A factor in [1 - jitter, 1 + jitter].
        let unit = (self.next_random() >> 11) as f64 / (1u64 << 53) as f64;
        let factor = 1.0 + self.config.jitter * (2.0 * unit - 1.0);
        crate::util::scale(base, factor)
    }

    /// The wait the next failure will back off for, without counting it.
    pub(crate) fn peek_delay(&self) -> Duration {
        self.clone().next_delay()
    }

    /// A dial worked: the next failure waits the initial delay again.
    pub(crate) fn reset(&mut self) {
        self.current = self.config.initial;
    }

    /// splitmix64.
    fn next_random(&mut self) -> u64 {
        self.rng = self.rng.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.rng;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }
}

#[cfg(test)]
mod tests;
