//! Connections steered to one server core with `CONNECT core-K` (see the
//! core-routing wire spec): what a steered endpoint dials, and what its
//! last dial learned.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use crate::routing::CoreId;

/// How long a connection steered to a core stays open with no streams.
pub(crate) const STEERED_IDLE: Duration = Duration::from_secs(30);

/// No dial has answered yet.
const NOT_DIALED: u64 = u64::MAX;

/// A dial's answer named no core.
const UNNAMED: u64 = u64::MAX - 1;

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
}

impl SteerTo {
    pub(crate) fn new(core: CoreId, idle: Duration) -> Self {
        SteerTo {
            core,
            idle,
            served: Arc::new(AtomicU64::new(NOT_DIALED)),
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

    /// Records the core a dial's answer named, if it named one.
    pub(crate) fn served_by(&self, core: Option<CoreId>) {
        let value = core.map_or(UNNAMED, |core| u64::from(core.get()));
        self.served.store(value, Ordering::Relaxed);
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
