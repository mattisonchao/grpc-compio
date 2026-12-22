//! What each slot of a [`SlotGroup`] counts for per-slot metrics: its
//! open connections and calls, and the calls handed between slots. Each
//! slot writes its own counters; a scrape reads them from any thread.

use std::sync::atomic::{AtomicU64, Ordering};

use super::group::SlotGroup;
use super::slots::SlotId;

/// One slot's counters. Atomics because a scrape reads them from another
/// thread; each is written by its own slot only, and nothing orders by
/// them, so every access is `Relaxed`.
#[derive(Debug, Default)]
pub(crate) struct SlotCounters {
    connections: AtomicU64,
    calls: AtomicU64,
    routed_in: AtomicU64,
    routed_out: AtomicU64,
}

/// What a slot's counters read at one moment.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Counts {
    pub(crate) connections: u64,
    pub(crate) calls: u64,
    pub(crate) routed_in: u64,
    pub(crate) routed_out: u64,
}

/// What an [`Open`] counts.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Gauge {
    /// A connection the slot serves.
    Connections,
    /// A call running on the slot.
    Calls,
}

impl SlotCounters {
    fn gauge(&self, gauge: Gauge) -> &AtomicU64 {
        match gauge {
            Gauge::Connections => &self.connections,
            Gauge::Calls => &self.calls,
        }
    }

    /// The counts now.
    pub(crate) fn read(&self) -> Counts {
        Counts {
            connections: self.connections.load(Ordering::Relaxed),
            calls: self.calls.load(Ordering::Relaxed),
            routed_in: self.routed_in.load(Ordering::Relaxed),
            routed_out: self.routed_out.load(Ordering::Relaxed),
        }
    }

    /// Counts a call handed to this slot.
    pub(crate) fn routed_in(&self) {
        self.routed_in.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a call this slot handed to another.
    pub(crate) fn routed_out(&self) {
        self.routed_out.fetch_add(1, Ordering::Relaxed);
    }
}

/// Counts one connection or call open on a slot, until dropped.
pub(crate) struct Open {
    group: SlotGroup,
    id: SlotId,
    gauge: Gauge,
}

impl Open {
    /// Counts one more `gauge` on slot `id` of `group`.
    pub(crate) fn new(group: &SlotGroup, id: SlotId, gauge: Gauge) -> Self {
        group
            .counters(id)
            .gauge(gauge)
            .fetch_add(1, Ordering::Relaxed);
        Open {
            group: group.clone(),
            id,
            gauge,
        }
    }
}

impl Drop for Open {
    fn drop(&mut self) {
        self.group
            .counters(self.id)
            .gauge(self.gauge)
            .fetch_sub(1, Ordering::Relaxed);
    }
}
