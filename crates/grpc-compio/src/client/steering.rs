//! Connections steered to one server slot with `CONNECT slot-K` (see the
//! slot-routing wire spec): what a steered endpoint dials, and what its
//! last dial learned.

use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering};
use std::time::Duration;

use crate::routing::SlotId;

/// How long a connection steered to a slot stays open with no streams.
pub(crate) const STEERED_IDLE: Duration = Duration::from_secs(30);

/// No dial has answered yet.
const NOT_DIALED: u64 = u64::MAX;

/// A dial's answer named no slot.
const UNNAMED: u64 = u64::MAX - 1;

/// Calls in a row on a steered connection whose response still names its
/// slot as the owner, after which steering to that slot stops.
const MAX_MISSED: u32 = 3;

/// The slot an endpoint's connections are steered to, and the slot the
/// server said serves them (`X-Slot-Id`), from the last dial.
#[derive(Clone)]
pub(crate) struct SteerTo {
    slot: SlotId,
    /// How long each steered connection stays open with no streams.
    idle: Duration,
    // Written by the dial, read by the channel that made the endpoint: both
    // on one slot, but the endpoint is `Send`, so the cell is an atomic.
    served: Arc<AtomicU64>,
    /// Calls in a row whose response still named `slot` as the owner.
    missed: Arc<AtomicU32>,
}

impl SteerTo {
    pub(crate) fn new(slot: SlotId, idle: Duration) -> Self {
        SteerTo {
            slot,
            idle,
            served: Arc::new(AtomicU64::new(NOT_DIALED)),
            missed: Arc::default(),
        }
    }

    /// How long each steered connection stays open with no streams.
    pub(crate) fn idle(&self) -> Duration {
        self.idle
    }

    /// The slot to steer to.
    pub(crate) fn slot(&self) -> SlotId {
        self.slot
    }

    /// A new connection is being dialed with no answer to read (HTTP/3 has
    /// no `X-Slot-Id`): steering to the slot is tried again, as an HTTP/2
    /// dial does on each `X-Slot-Id`, and calls that missed it before
    /// count no more.
    #[cfg(feature = "http3")]
    pub(crate) fn redialed(&self) {
        self.served.store(NOT_DIALED, Ordering::Relaxed);
        self.missed.store(0, Ordering::Relaxed);
    }

    /// Records the slot a dial's answer named, if it named one.
    pub(crate) fn served_by(&self, slot: Option<SlotId>) {
        let value = slot.map_or(UNNAMED, |slot| u64::from(slot.get()));
        self.served.store(value, Ordering::Relaxed);
    }

    /// A call on a steered connection came back naming `hint` as its owner.
    /// Over HTTP/3 there is no `X-Slot-Id`: when calls on a connection
    /// steered to slot K keep naming K as their owner, steering didn't reach
    /// K (the server has fewer slots, or doesn't steer), so steering to K
    /// stops, as when `X-Slot-Id` names another slot.
    pub(crate) fn heard(&self, hint: Option<SlotId>) {
        if hint != Some(self.slot) {
            self.missed.store(0, Ordering::Relaxed);
            return;
        }
        let missed = self.missed.fetch_add(1, Ordering::Relaxed) + 1;
        if missed >= MAX_MISSED && self.reaches() {
            tracing::debug!(slot = %self.slot, "steered calls still hop; steering to the slot stops");
            self.served_by(None);
        }
    }

    /// Whether steering reaches the slot: no dial has said otherwise. A
    /// server with fewer slots serves a connection steered past them on the
    /// slot that accepted it, and names that one.
    pub(crate) fn reaches(&self) -> bool {
        match self.served.load(Ordering::Relaxed) {
            NOT_DIALED => true,
            served => served == u64::from(self.slot.get()),
        }
    }
}

impl fmt::Debug for SteerTo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SteerTo")
            .field("slot", &self.slot)
            .field("reaches", &self.reaches())
            .finish()
    }
}

#[cfg(test)]
mod tests;
