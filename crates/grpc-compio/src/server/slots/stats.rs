//! What each slot is doing: [`SlotsStats`].

use std::fmt;
use std::sync::Arc;

use crate::routing::{SlotGroup, SlotId};

/// A live view of the slots, from
/// [`SlotsHandle::stats`](super::SlotsHandle::stats): each slot's
/// open connections and calls, and the calls handed between slots
/// ([`Server::route_by`](crate::server::Server::route_by)). Read it from
/// any thread, for example in a metrics callback
/// (grpc-compio-otel's `OtelMetrics::per_slot`).
///
/// Cheap to clone; it stays readable after the slots end, with the
/// counts the slots left.
#[derive(Clone)]
pub struct SlotsStats {
    group: SlotGroup,
    cpus: Arc<[Option<usize>]>,
}

impl SlotsStats {
    pub(super) fn new(group: SlotGroup, cpus: Arc<[Option<usize>]>) -> Self {
        SlotsStats { group, cpus }
    }

    /// Of no slots.
    pub(super) fn none() -> Self {
        SlotsStats::new(SlotGroup::new(1), Arc::from([]))
    }

    /// Each slot's counts now, in slot order.
    pub fn slots(&self) -> impl Iterator<Item = SlotStats> + '_ {
        self.cpus.iter().enumerate().map(|(index, &cpu)| {
            let slot = SlotId::new(u32::try_from(index).expect("fewer than 2^32 slots"));
            let counts = self.group.counters(slot).read();
            SlotStats {
                slot,
                cpu,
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
        f.debug_list().entries(self.slots()).finish()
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
