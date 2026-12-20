//! Connections steered to one server core with `CONNECT core-K` (see the
//! core-routing wire spec): what a steered endpoint dials, and what its
//! last dial learned.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use crate::routing::CoreId;

/// How long a connection steered to a core stays open with no streams.
pub(crate) const STEERED_IDLE: Duration = Duration::from_secs(30);

/// No dial has answered yet.
const NOT_DIALED: u64 = u64::MAX;

/// A dial's answer named no core.
const UNNAMED: u64 = u64::MAX - 1;

/// Calls in a row on a steered connection whose response still names its
/// core as the owner, after which steering to that core stops.
const MAX_MISSED: u32 = 3;

/// The core an endpoint's connections are steered to, and the core the
/// server said serves them (`X-Core-Id`), from the last dial.
#[derive(Clone)]
pub(crate) struct SteerTo {
    core: CoreId,
    /// How long each steered connection stays open with no streams.
    idle: Duration,
    // Written by the dial, read by the channel that made the endpoint: both
    // on one core, but the endpoint is `Send`, so the cell is an atomic.
    served: Arc<AtomicU64>,
    /// Calls in a row whose response still named `core` as the owner.
    missed: Arc<AtomicU32>,
}

impl SteerTo {
    pub(crate) fn new(core: CoreId, idle: Duration) -> Self {
        SteerTo {
            core,
            idle,
            served: Arc::new(AtomicU64::new(NOT_DIALED)),
            missed: Arc::default(),
        }
    }

    /// How long each steered connection stays open with no streams.
    pub(crate) fn idle(&self) -> Duration {
        self.idle
    }

    /// The core to steer to.
    pub(crate) fn core(&self) -> CoreId {
        self.core
    }

    /// A new connection is being dialed with no answer to read (HTTP/3 has
    /// no `X-Core-Id`): steering to the core is tried again, as an HTTP/2
    /// dial does on each `X-Core-Id`, and calls that missed it before
    /// count no more.
    #[cfg(feature = "http3")]
    pub(crate) fn redialed(&self) {
        self.served.store(NOT_DIALED, Ordering::Relaxed);
        self.missed.store(0, Ordering::Relaxed);
    }

    /// Records the core a dial's answer named, if it named one.
    pub(crate) fn served_by(&self, core: Option<CoreId>) {
        let value = core.map_or(UNNAMED, |core| u64::from(core.get()));
        self.served.store(value, Ordering::Relaxed);
    }

    /// A call on a steered connection came back naming `hint` as its owner.
    /// Over HTTP/3 there is no `X-Core-Id`: when calls on a connection
    /// steered to core K keep naming K as their owner, steering didn't reach
    /// K (the server has fewer cores, or doesn't steer), so steering to K
    /// stops, as when `X-Core-Id` names another core.
    pub(crate) fn heard(&self, hint: Option<CoreId>) {
        if hint != Some(self.core) {
            self.missed.store(0, Ordering::Relaxed);
            return;
        }
        let missed = self.missed.fetch_add(1, Ordering::Relaxed) + 1;
        if missed >= MAX_MISSED && self.reaches() {
            tracing::debug!(core = %self.core, "steered calls still hop; steering to the core stops");
            self.served_by(None);
        }
    }

    /// Whether steering reaches the core: no dial has said otherwise. A
    /// server with fewer cores serves a connection steered past them on the
    /// core that accepted it, and names that one.
    pub(crate) fn reaches(&self) -> bool {
        match self.served.load(Ordering::Relaxed) {
            NOT_DIALED => true,
            served => served == u64::from(self.core.get()),
        }
    }
}

impl fmt::Debug for SteerTo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SteerTo")
            .field("core", &self.core)
            .field("reaches", &self.reaches())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn steering_stops_after_calls_in_a_row_still_name_the_core() {
        let steer = SteerTo::new(CoreId::new(3), STEERED_IDLE);
        steer.heard(Some(CoreId::new(3)));
        steer.heard(Some(CoreId::new(3)));
        // A call that reached its owner (no hint) resets the count, and so
        // does one whose key moved to another core.
        steer.heard(None);
        steer.heard(Some(CoreId::new(3)));
        steer.heard(Some(CoreId::new(3)));
        steer.heard(Some(CoreId::new(1)));
        steer.heard(Some(CoreId::new(3)));
        steer.heard(Some(CoreId::new(3)));
        assert!(steer.reaches());
        steer.heard(Some(CoreId::new(3)));
        assert!(!steer.reaches(), "three in a row");
    }

    #[cfg(feature = "http3")]
    #[test]
    fn a_new_http3_dial_tries_the_core_again_with_a_fresh_count() {
        let steer = SteerTo::new(CoreId::new(3), STEERED_IDLE);
        for _ in 0..3 {
            steer.heard(Some(CoreId::new(3)));
        }
        assert!(!steer.reaches());
        steer.redialed();
        assert!(steer.reaches());
        steer.heard(Some(CoreId::new(3)));
        steer.heard(Some(CoreId::new(3)));
        assert!(steer.reaches());
    }

    /// Its debug form names the core and whether steering reaches it.
    #[test]
    fn debug_names_the_core_and_whether_it_is_reached() {
        let steer = SteerTo::new(CoreId::new(3), STEERED_IDLE);
        let text = format!("{steer:?}");
        assert!(text.starts_with("SteerTo"), "{text}");
        assert!(text.contains("reaches: true"), "{text}");
        steer.served_by(Some(CoreId::new(0)));
        assert!(format!("{steer:?}").contains("reaches: false"));
    }

    #[test]
    fn reaches_until_a_dial_names_another_core() {
        let steer = SteerTo::new(CoreId::new(3), STEERED_IDLE);
        assert!(steer.reaches());
        let seen = steer.clone();
        steer.served_by(Some(CoreId::new(3)));
        assert!(seen.reaches());
        steer.served_by(Some(CoreId::new(0)));
        assert!(!seen.reaches());
        steer.served_by(None);
        assert!(!seen.reaches());
        steer.served_by(Some(CoreId::new(3)));
        assert!(seen.reaches());
    }
}
