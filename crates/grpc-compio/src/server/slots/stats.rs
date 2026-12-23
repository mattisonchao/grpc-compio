//! What each slot is doing: [`SlotsStats`].

use std::fmt;
use std::sync::Arc;

use crate::routing::{Slot, SlotId};

/// A live view of a set of slots, from
/// [`SlotsHandle::stats`](super::SlotsHandle::stats), and what a
/// [`SlotsObserver`](super::SlotsObserver) is told: the set's name, each
/// slot's open connections and calls, and the calls handed between slots
/// ([`Server::route_by`](crate::server::Server::route_by)). Read it from
/// any thread, for example in a metrics callback (grpc-compio-otel's
/// `OtelSlots`).
///
/// Cheap to clone; it stays readable after the slots end, with the
/// counts the slots left.
#[derive(Clone)]
pub struct SlotsStats {
    name: Arc<str>,
    slots: Arc<[Slot]>,
}

impl SlotsStats {
    pub(super) fn new(name: &str, slots: &[Slot]) -> Self {
        SlotsStats {
            name: Arc::from(name),
            slots: Arc::from(slots),
        }
    }

    /// The set's name: `data` for `Slots::new("data", 4)`, and a
    /// [`Slot`](super::Slot)'s own name. Several sets may share one.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Each slot's counts now, in slot order.
    pub fn slots(&self) -> impl Iterator<Item = SlotStats> + '_ {
        self.slots.iter().map(|slot| {
            let counts = slot.counters().read();
            SlotStats {
                slot: slot.id(),
                cpu: slot.cpu(),
                connections: counts.connections,
                calls_in_flight: counts.calls,
                routed_in: counts.routed_in,
                routed_out: counts.routed_out,
            }
        })
    }
}

impl fmt::Debug for SlotsStats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let slots: Vec<SlotStats> = self.slots().collect();
        f.debug_struct("SlotsStats")
            .field("name", &self.name)
            .field("slots", &slots)
            .finish()
    }
}

/// One slot's counts, from [`SlotsStats::slots`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct SlotStats {
    /// The slot.
    pub slot: SlotId,
    /// The CPU it is pinned to; `None` when unpinned.
    pub cpu: Option<usize>,
    /// The connections it serves now.
    pub connections: u64,
    /// The calls running on it now, handed-in ones included.
    pub calls_in_flight: u64,
    /// The calls other slots handed to it, since it started.
    pub routed_in: u64,
    /// The calls it handed to other slots, since it started.
    pub routed_out: u64,
}
