//! Cores: [`CoreId`] numbers one, [`Core`] is one core of a per-core server.

use std::fmt;

#[cfg(feature = "server")]
use super::group::CoreGroup;

/// A core in a group of `N` cores, numbered `0..N`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct CoreId(u32);

impl CoreId {
    /// The core numbered `index`.
    pub const fn new(index: u32) -> Self {
        CoreId(index)
    }

    /// This core's number.
    pub const fn get(self) -> u32 {
        self.0
    }

    /// This core's number, as an index into a per-core list.
    pub const fn index(self) -> usize {
        self.0 as usize
    }
}

impl From<u32> for CoreId {
    fn from(index: u32) -> Self {
        CoreId(index)
    }
}

impl From<CoreId> for u32 {
    fn from(id: CoreId) -> Self {
        id.0
    }
}

impl fmt::Display for CoreId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

/// One core of a server that serves on several cores: what
/// [`PerCore`](crate::server::PerCore) passes each core's
/// closure, for [`Server::core`](crate::server::Server::core).
///
/// The cores of one server know each other, so a call that arrived on one
/// can run on another (see [`Server::route_by`](crate::server::Server::route_by)).
/// To run the cores yourself (your own threads, or tasks on compio-sim),
/// make them with [`Core::group`] and give each
/// core's server one.
///
/// Cheap to clone, and `Send + Sync`.
#[cfg(feature = "server")]
#[derive(Clone)]
pub struct Core {
    group: CoreGroup,
    id: CoreId,
    /// The CPU the core is pinned to, if it is.
    cpu: Option<usize>,
}

#[cfg(feature = "server")]
impl Core {
    /// The `count` cores of a new group, `0..count`, in order.
    ///
    /// # Panics
    ///
    /// If `count` is zero.
    pub fn group(count: u32) -> impl ExactSizeIterator<Item = Core> + Send + 'static {
        let group = CoreGroup::new(count);
        (0..count).map(move |index| Core {
            group: group.clone(),
            id: CoreId::new(index),
            cpu: None,
        })
    }

    /// This core's id.
    pub fn id(&self) -> CoreId {
        self.id
    }

    /// The CPU this core runs on, when its server pinned it there
    /// ([`CpuPlacement`](crate::server::CpuPlacement)); `None` when the
    /// kernel schedules it freely, and for cores made with [`Core::group`].
    pub fn cpu(&self) -> Option<usize> {
        self.cpu
    }

    /// This core, pinned to `cpu`.
    pub(crate) fn with_cpu(self, cpu: Option<usize>) -> Self {
        Core { cpu, ..self }
    }

    /// The number of cores in its group.
    pub fn count(&self) -> u32 {
        self.group.len()
    }

    /// The group the core belongs to.
    pub(crate) fn core_group(&self) -> &CoreGroup {
        &self.group
    }
}

#[cfg(feature = "server")]
impl fmt::Debug for Core {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Core")
            .field("id", &self.id)
            .field("count", &self.count())
            .field("cpu", &self.cpu)
            .finish()
    }
}

#[cfg(all(test, feature = "server"))]
mod tests;
