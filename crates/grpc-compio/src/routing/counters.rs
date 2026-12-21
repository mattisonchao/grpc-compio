//! What each core of a [`CoreGroup`] counts for per-core metrics: its
//! open connections and calls, and the calls handed between cores. Each
//! core writes its own counters; a scrape reads them from any thread.

use std::sync::atomic::{AtomicU64, Ordering};

use super::cores::CoreId;
use super::group::CoreGroup;

/// One core's counters. Atomics because a scrape reads them from another
/// thread; each is written by its own core only, and nothing orders by
/// them, so every access is `Relaxed`.
#[derive(Debug, Default)]
pub(crate) struct CoreCounters {
    connections: AtomicU64,
    calls: AtomicU64,
    routed_in: AtomicU64,
    routed_out: AtomicU64,
}

/// What a core's counters read at one moment.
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
    /// A connection the core serves.
    Connections,
    /// A call running on the core.
    Calls,
}

impl CoreCounters {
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

    /// Counts a call handed to this core.
    pub(crate) fn routed_in(&self) {
        self.routed_in.fetch_add(1, Ordering::Relaxed);
    }

    /// Counts a call this core handed to another.
    pub(crate) fn routed_out(&self) {
        self.routed_out.fetch_add(1, Ordering::Relaxed);
    }
}

/// Counts one connection or call open on a core, until dropped.
pub(crate) struct Open {
    group: CoreGroup,
    id: CoreId,
    gauge: Gauge,
}

impl Open {
    /// Counts one more `gauge` on core `id` of `group`.
    pub(crate) fn new(group: &CoreGroup, id: CoreId, gauge: Gauge) -> Self {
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
