//! Slots: [`SlotId`] numbers one, [`Slot`] is one slot of a per-slot server.

use std::fmt;

#[cfg(feature = "server")]
use super::group::SlotGroup;

/// A slot in a group of `N` slots, numbered `0..N`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct SlotId(u32);

impl SlotId {
    /// The slot numbered `index`.
    pub const fn new(index: u32) -> Self {
        SlotId(index)
    }

    /// This slot's number.
    pub const fn get(self) -> u32 {
        self.0
    }

    /// This slot's number, as an index into a per-slot list.
    pub const fn index(self) -> usize {
        self.0 as usize
    }
}

impl From<u32> for SlotId {
    fn from(index: u32) -> Self {
        SlotId(index)
    }
}

impl From<SlotId> for u32 {
    fn from(id: SlotId) -> Self {
        id.0
    }
}

impl fmt::Display for SlotId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

/// One slot of a server that serves on several slots.
///
/// A slot is one compio runtime (one OS thread, many tasks) in a group of
/// `N`, numbered `0..N`. Its state is only touched on its thread; other
/// slots reach it through its inbox.
/// [`PerSlot`](crate::server::PerSlot) makes one OS thread per slot, once,
/// at server start; under compio-sim a slot is a simulated core.
///
/// This is what
/// [`PerSlot`](crate::server::PerSlot) passes each slot's
/// closure, for [`Server::slot`](crate::server::Server::slot).
///
/// The slots of one server know each other, so a call that arrived on one
/// can run on another (see [`Server::route_by`](crate::server::Server::route_by)).
/// To run the slots yourself (your own threads, or tasks on compio-sim),
/// make them with [`Slot::group`] and give each
/// slot's server one.
///
/// A runtime you build yourself for a slot needs room for many wakes from
/// other threads: `RuntimeBuilder::sync_queue_size(65_536)` (grpc-compio's
/// own runtimes use that). A call that runs on another slot wakes tasks of
/// the slot that holds its connection while it holds the connection's
/// lock, and with compio's default of 64 a full queue can deadlock the two
/// slots under load.
///
/// Cheap to clone, and `Send + Sync`.
#[cfg(feature = "server")]
#[derive(Clone)]
pub struct Slot {
    group: SlotGroup,
    id: SlotId,
    /// The CPU the slot is pinned to, if it is.
    cpu: Option<usize>,
}

#[cfg(feature = "server")]
impl Slot {
    /// The `count` slots of a new group, `0..count`, in order.
    ///
    /// # Panics
    ///
    /// If `count` is zero.
    pub fn group(count: u32) -> impl ExactSizeIterator<Item = Slot> + Send + 'static {
        let group = SlotGroup::new(count);
        (0..count).map(move |index| Slot {
            group: group.clone(),
            id: SlotId::new(index),
            cpu: None,
        })
    }

    /// A new set of slots, slot `i` on `cpus[i]`.
    pub(crate) fn set(cpus: &[Option<usize>]) -> Vec<Slot> {
        let count = u32::try_from(cpus.len()).expect("fewer than 2^32 slots");
        let slots = Slot::group(count).zip(cpus);
        slots.map(|(slot, &cpu)| slot.with_cpu(cpu)).collect()
    }

    /// This slot's id.
    pub fn id(&self) -> SlotId {
        self.id
    }

    /// The CPU this slot runs on, when its server pinned it there
    /// ([`SlotPlacement`](crate::server::SlotPlacement)); `None` when the
    /// kernel schedules it freely, and for slots made with [`Slot::group`].
    pub fn cpu(&self) -> Option<usize> {
        self.cpu
    }

    /// This slot, pinned to `cpu`.
    pub(crate) fn with_cpu(self, cpu: Option<usize>) -> Self {
        Slot { cpu, ..self }
    }

    /// The number of slots in its group.
    pub fn count(&self) -> u32 {
        self.group.len()
    }

    /// The group the slot belongs to.
    pub(crate) fn slot_group(&self) -> &SlotGroup {
        &self.group
    }
}

#[cfg(feature = "server")]
impl fmt::Debug for Slot {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Slot")
            .field("id", &self.id)
            .field("count", &self.count())
            .field("cpu", &self.cpu)
            .finish()
    }
}

#[cfg(all(test, feature = "server"))]
mod tests;
