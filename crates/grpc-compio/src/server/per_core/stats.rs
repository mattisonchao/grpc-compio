//! What each core of a per-core server is doing: [`PerCoreStats`].

use std::fmt;
use std::sync::Arc;

use crate::routing::{CoreGroup, CoreId};

/// A live view of a per-core server's cores, from
/// [`PerCoreServer::stats`](super::PerCoreServer::stats): each core's
/// open connections and calls, and the calls handed between cores
/// ([`Server::route_by`](crate::server::Server::route_by)). Read it from
/// any thread, for example in a metrics callback
/// (grpc-compio-otel's `OtelMetrics::per_core`).
///
/// Cheap to clone; it stays readable after the server stops, with the
/// counts the cores left.
#[derive(Clone)]
pub struct PerCoreStats {
    group: CoreGroup,
    cpus: Arc<[Option<usize>]>,
}

impl PerCoreStats {
    pub(super) fn new(group: CoreGroup, cpus: Arc<[Option<usize>]>) -> Self {
        PerCoreStats { group, cpus }
    }

    /// Each core's counts now, in core order.
    pub fn cores(&self) -> impl Iterator<Item = CoreStats> + '_ {
        self.cpus.iter().enumerate().map(|(index, &cpu)| {
            let core = CoreId::new(u32::try_from(index).expect("fewer than 2^32 cores"));
            let counts = self.group.counters(core).read();
            CoreStats {
                core,
                cpu,
                connections: counts.connections,
                calls_in_flight: counts.calls,
                routed_in: counts.routed_in,
                routed_out: counts.routed_out,
            }
        })
    }

    /// Each core's CPU, by core index.
    pub(super) fn cpus(&self) -> &[Option<usize>] {
        &self.cpus
    }
}

impl fmt::Debug for PerCoreStats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_list().entries(self.cores()).finish()
    }
}

/// One core's counts, from [`PerCoreStats::cores`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct CoreStats {
    /// The core.
    pub core: CoreId,
    /// The CPU it is pinned to; `None` when unpinned.
    pub cpu: Option<usize>,
    /// The connections it serves now.
    pub connections: u64,
    /// The calls running on it now, handed-in ones included.
    pub calls_in_flight: u64,
    /// The calls other cores handed to it, since it started.
    pub routed_in: u64,
    /// The calls it handed to other cores, since it started.
    pub routed_out: u64,
}
