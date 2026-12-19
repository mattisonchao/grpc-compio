//! Adaptive throttling of lookups (gRFC A36): when the lookup service
//! accepts too few requests, the client sends fewer.

use std::collections::VecDeque;
use std::time::{Duration, Instant};

/// How far back requests and accepts count.
const WINDOW: Duration = Duration::from_secs(30);
/// Counts are kept per slice of the window.
const SLICE: Duration = Duration::from_secs(1);
/// Requests may run this many times ahead of accepts before any is
/// throttled.
const RATIO: f64 = 2.0;
/// Keeps the first few requests from being throttled.
const PADDING: f64 = 8.0;

/// Counts lookups sent and accepted over the last 30 s. A new lookup is
/// throttled with probability
/// `max(0, (requests - 2 * accepts) / (requests + 8))`.
#[derive(Debug, Default)]
pub(crate) struct Throttle {
    /// Slices: start, requests, accepts. Oldest first.
    slices: VecDeque<(Instant, u64, u64)>,
}

impl Throttle {
    /// Whether to throttle a lookup about to be sent at `now`; `random` is
    /// uniform in `[0, 1)`. The lookup counts as a request either way.
    pub(crate) fn throttle(&mut self, now: Instant, random: f64) -> bool {
        self.trim(now);
        let (requests, accepts) = self.counts();
        let p = ((requests as f64 - RATIO * accepts as f64) / (requests as f64 + PADDING)).max(0.0);
        self.slice(now).1 += 1;
        random < p
    }

    /// The lookup service accepted a lookup (answered it).
    pub(crate) fn accepted(&mut self, now: Instant) {
        self.trim(now);
        self.slice(now).2 += 1;
    }

    fn counts(&self) -> (u64, u64) {
        self.slices
            .iter()
            .fold((0, 0), |(r, a), s| (r + s.1, a + s.2))
    }

    fn trim(&mut self, now: Instant) {
        while self
            .slices
            .front()
            .is_some_and(|s| now.saturating_duration_since(s.0) >= WINDOW)
        {
            self.slices.pop_front();
        }
    }

    fn slice(&mut self, now: Instant) -> &mut (Instant, u64, u64) {
        let fresh = self
            .slices
            .back()
            .is_none_or(|s| now.saturating_duration_since(s.0) >= SLICE);
        if fresh {
            self.slices.push_back((now, 0, 0));
        }
        self.slices.back_mut().expect("a slice was just made")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn throttles_when_accepts_lag() {
        let mut t = Throttle::default();
        let now = Instant::now();
        // With no answers, the probability climbs: (n - 0) / (n + 8).
        for _ in 0..8 {
            assert!(!t.throttle(now, 0.6));
        }
        // 8 requests, 0 accepts: p = 8 / 16 = 0.5.
        assert!(t.throttle(now, 0.49));
        // 9 requests now: p = 9 / 17.
        assert!(!t.throttle(now, 0.55));
    }

    #[test]
    fn accepts_keep_it_open() {
        let mut t = Throttle::default();
        let now = Instant::now();
        for _ in 0..100 {
            assert!(!t.throttle(now, 0.0));
            t.accepted(now);
        }
    }

    #[test]
    fn old_counts_leave_the_window() {
        let mut t = Throttle::default();
        let start = Instant::now();
        for i in 0..20 {
            t.throttle(start + Duration::from_millis(i * 100), 1.0);
        }
        assert!(t.throttle(start + Duration::from_secs(5), 0.5));
        // 30 s later the window is empty again.
        assert!(!t.throttle(start + Duration::from_secs(36), 0.0));
    }
}
