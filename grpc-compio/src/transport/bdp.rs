//! Adaptive HTTP/2 flow-control windows: a bandwidth-delay product (BDP)
//! estimator, as gRPC's, as a sans-IO state machine.
//!
//! When data arrives and no BDP ping is out, the connection sends a PING and
//! counts the bytes that arrive until its ACK: one round trip's worth. If
//! that sample nearly fills the window (at least 2/3 of it) and the
//! bandwidth it shows is the highest seen, the window is too small to keep
//! the link busy: it grows to twice the sample, up to a cap. The round-trip
//! time is the average of the first ten samples, then a moving average
//! weighted 0.9 towards the newest.
//!
//! Within h2's API:
//!
//! - The bytes counted are the connection's (every frame, read off the
//!   socket), not only DATA payloads: h2 doesn't report what it reads. A
//!   sample starts only when a read brings more than a few control frames.
//! - Stream windows start at their configured size (1 MiB by default, not
//!   HTTP/2's 64 KiB: starting small cost up to a quarter of a single
//!   stream's throughput on fast local links) and grow through a new
//!   `SETTINGS_INITIAL_WINDOW_SIZE`, one change at a time (h2 takes the next
//!   only once the peer acknowledged the last).
//! - The connection window keeps its configured size (16 MiB by default)
//!   and grows only past it: h2 widens it by window updates as received
//!   data is released, a round trip behind, so starting it small would cap
//!   every sample at what it allowed.
//! - Keep-alive and the estimator share h2's one outstanding PING.
//!
//! Windows only grow.

use std::time::Instant;

/// The fewest new bytes that start a sample: more than a few control
/// frames (a PING ACK is 17 bytes), so that the ACK of one BDP ping doesn't
/// start the next. gRPC starts on DATA frames, which h2 doesn't report.
const MIN_START: u64 = 256;

/// The largest window the estimator sets.
pub(crate) const MAX_WINDOW: u32 = 16 * 1024 * 1024;

/// A sample this share of the window or more means the window may be the
/// bottleneck.
const FILL: f64 = 2.0 / 3.0;
/// The window grows to this many samples.
const GROWTH: f64 = 2.0;
/// The weight of a new round-trip sample, after the first ten.
const RTT_WEIGHT: f64 = 0.9;

/// Estimates the bandwidth-delay product of one connection.
#[derive(Debug)]
pub(crate) struct Bdp {
    /// The window in force.
    window: u32,
    /// When the outstanding BDP ping went out.
    pinged_at: Option<Instant>,
    /// Bytes read since then.
    sample: u64,
    /// The byte count last seen.
    seen: u64,
    /// The smoothed round-trip time, in seconds, and the samples in it.
    rtt: f64,
    rtt_samples: u32,
    /// The highest bandwidth seen, in bytes per second.
    max_bandwidth: f64,
    /// A stream window not yet in force: h2 takes a new one only once the
    /// peer has acknowledged the last.
    unsettled: Option<u32>,
}

impl Bdp {
    /// An estimator for a connection whose windows start at `window`.
    pub(crate) fn new(window: u32) -> Self {
        Bdp {
            window,
            pinged_at: None,
            sample: 0,
            seen: 0,
            rtt: 0.0,
            rtt_samples: 0,
            max_bandwidth: 0.0,
            unsettled: None,
        }
    }

    /// The window in force.
    #[cfg(test)]
    pub(crate) fn window(&self) -> u32 {
        self.window
    }

    /// Whether a BDP ping is out.
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    pub(crate) fn pinging(&self) -> bool {
        self.pinged_at.is_some()
    }

    /// The connection has read `total` bytes so far. Returns whether to
    /// send a BDP ping now; `can_ping` is false while another ping is out
    /// (one at a time).
    pub(crate) fn on_read(&mut self, total: u64, now: Instant, can_ping: bool) -> bool {
        let new = total.saturating_sub(self.seen);
        self.seen = total;
        if new == 0 {
            return false;
        }
        if self.pinged_at.is_some() {
            self.sample += new;
            return false;
        }
        if self.window >= MAX_WINDOW || !can_ping || new < MIN_START {
            return false;
        }
        self.pinged_at = Some(now);
        self.sample = new;
        true
    }

    /// The stream window to put in force, until [`settled`](Self::settled).
    pub(crate) fn unsettled(&self) -> Option<u32> {
        self.unsettled
    }

    /// The stream window [`unsettled`](Self::unsettled) gave is in force.
    pub(crate) fn settled(&mut self) {
        self.unsettled = None;
    }

    /// The BDP ping could not be sent after all.
    pub(crate) fn cancel(&mut self) {
        self.pinged_at = None;
    }

    /// The BDP ping's ACK arrived. Returns the new window when it grows.
    pub(crate) fn on_pong(&mut self, now: Instant) -> Option<u32> {
        let sent = self.pinged_at.take()?;
        let rtt = now.saturating_duration_since(sent).as_secs_f64().max(1e-6);
        if self.rtt_samples < 10 {
            self.rtt_samples += 1;
            self.rtt += (rtt - self.rtt) / f64::from(self.rtt_samples);
        } else {
            self.rtt += (rtt - self.rtt) * RTT_WEIGHT;
        }
        let sample = self.sample as f64;
        let bandwidth = sample / (self.rtt * 1.5);
        if bandwidth > self.max_bandwidth {
            self.max_bandwidth = bandwidth;
        }
        if sample >= FILL * f64::from(self.window) && bandwidth >= self.max_bandwidth {
            let grown = (sample * GROWTH).min(f64::from(MAX_WINDOW)) as u32;
            if grown > self.window {
                self.window = grown;
                self.unsettled = Some(grown);
                return Some(grown);
            }
        }
        None
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    /// HTTP/2's default window, the smallest a connection starts with.
    const INITIAL_WINDOW: u32 = 65_535;

    /// One round trip in which `bytes` arrive, `rtt` long. Returns the new
    /// window, if any.
    fn round(
        bdp: &mut Bdp,
        total: &mut u64,
        now: &mut Instant,
        bytes: u64,
        rtt: u64,
    ) -> Option<u32> {
        *total += MIN_START;
        assert!(bdp.on_read(*total, *now, true), "a ping starts the round");
        *total += bytes - MIN_START;
        assert!(!bdp.on_read(*total, *now, true), "one ping at a time");
        *now += Duration::from_millis(rtt);
        bdp.on_pong(*now)
    }

    #[test]
    fn a_full_window_grows_to_twice_the_sample() {
        let mut bdp = Bdp::new(INITIAL_WINDOW);
        let (mut total, mut now) = (0, Instant::now());
        // A round trip that fills the window: it doubles.
        assert_eq!(
            round(&mut bdp, &mut total, &mut now, 60_000, 10),
            Some(120_000)
        );
        assert_eq!(bdp.window(), 120_000);
        // Again.
        assert_eq!(
            round(&mut bdp, &mut total, &mut now, 100_000, 10),
            Some(200_000)
        );
    }

    #[test]
    fn a_window_that_is_not_full_stays() {
        let mut bdp = Bdp::new(INITIAL_WINDOW);
        let (mut total, mut now) = (0, Instant::now());
        assert_eq!(round(&mut bdp, &mut total, &mut now, 30_000, 10), None);
        assert_eq!(bdp.window(), INITIAL_WINDOW);
    }

    #[test]
    fn lower_bandwidth_than_seen_does_not_grow() {
        let mut bdp = Bdp::new(INITIAL_WINDOW);
        let (mut total, mut now) = (0, Instant::now());
        // A fast round: below the fill mark, but sets the bandwidth bar.
        assert_eq!(round(&mut bdp, &mut total, &mut now, 40_000, 1), None);
        // A slower one that fills the window: the link is not the limit.
        assert_eq!(round(&mut bdp, &mut total, &mut now, 50_000, 100), None);
    }

    #[test]
    fn growth_stops_at_the_cap() {
        let mut bdp = Bdp::new(INITIAL_WINDOW);
        let (mut total, mut now) = (0, Instant::now());
        let mut window = INITIAL_WINDOW;
        for _ in 0..20 {
            if let Some(w) = round(&mut bdp, &mut total, &mut now, u64::from(window), 10) {
                window = w;
            }
            if window == MAX_WINDOW {
                break;
            }
        }
        assert_eq!(window, MAX_WINDOW);
        // No more pings once at the cap.
        assert!(!bdp.on_read(total + 10, now, true));
    }

    #[test]
    fn a_configured_window_only_grows() {
        // The 1 MiB default: a round that doesn't fill it leaves it, as a
        // fast local link does, and one that does grows it.
        let mut bdp = Bdp::new(1 << 20);
        let (mut total, mut now) = (0, Instant::now());
        assert_eq!(round(&mut bdp, &mut total, &mut now, 60_000, 1), None);
        assert_eq!(bdp.window(), 1 << 20);
        assert_eq!(
            round(&mut bdp, &mut total, &mut now, 900_000, 20),
            Some(1_800_000)
        );
    }

    #[test]
    fn waits_while_another_ping_is_out_and_ignores_stray_pongs() {
        let mut bdp = Bdp::new(INITIAL_WINDOW);
        let now = Instant::now();
        assert!(!bdp.on_read(1000, now, false));
        assert!(!bdp.pinging());
        assert_eq!(bdp.on_pong(now), None, "no BDP ping out");
        assert!(
            !bdp.on_read(1017, now, true),
            "a PING ACK alone starts nothing"
        );
        assert!(bdp.on_read(2000, now, true));
        assert!(bdp.pinging());
        assert!(!bdp.on_read(2000, now, true), "nothing new");
    }
}
