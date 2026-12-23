//! [`SlotContext`]: the slot a closure, a handler or a mailbox runs on.

use std::fmt;
use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::Arc;

use super::bridge::{AnyPosts, Bridged, End, FarSlots};
use super::mailbox::{Mailbox, MailboxRef, mailbox_ref};
use super::post::Close;
use crate::routing::{Slot as RoutingSlot, SlotId};

/// The mailboxes of a set, and its side of a bridge, if it has them.
#[derive(Clone, Default)]
pub(super) struct Boxes {
    pub(super) posts: Option<AnyPosts>,
    /// The same, to close.
    pub(super) closes: Arc<[Arc<dyn Close>]>,
    pub(super) end: Option<End>,
}

/// The slot the current code runs on: what [`Slots`](super::Slots) passes
/// its closures, for the services to keep.
///
/// `M` is the slot's [`Mailbox`]; `()` for slots without one. Cheap to
/// clone, and it stays on its slot (`!Send`).
pub struct SlotContext<M = ()> {
    slot: RoutingSlot,
    name: Arc<str>,
    local: Rc<M>,
    boxes: Boxes,
}

impl<M> SlotContext<M> {
    pub(super) fn new(slot: RoutingSlot, name: Arc<str>, local: Rc<M>, boxes: Boxes) -> Self {
        SlotContext {
            slot,
            name,
            local,
            boxes,
        }
    }

    /// This slot's id.
    pub fn id(&self) -> SlotId {
        self.slot.id()
    }

    /// The number of slots.
    pub fn count(&self) -> u32 {
        self.slot.count()
    }

    /// The CPU this slot is pinned to; `None` when the kernel schedules it
    /// freely ([`Cpus::Any`](super::Cpus::Any)).
    pub fn cpu(&self) -> Option<usize> {
        self.slot.cpu()
    }

    /// This slot as routing knows it.
    pub(super) fn routing(&self) -> &RoutingSlot {
        &self.slot
    }

    /// The same slot, for a closure that was added before the mailbox.
    pub(super) fn without_mailbox(&self) -> SlotContext {
        SlotContext::new(
            self.slot.clone(),
            self.name.clone(),
            Rc::new(()),
            Boxes::default(),
        )
    }
}

impl<M: Mailbox> SlotContext<M> {
    /// This slot's own mailbox value: a direct call, with no message and no
    /// waiting. Other slots' are reached through [`mailbox`](Self::mailbox).
    pub fn local(&self) -> &M {
        &self.local
    }

    /// The mailbox of slot `id`, to [`mail`](MailboxRef::mail) it.
    pub fn mailbox(&self, id: impl Into<SlotId>) -> MailboxRef<M::Message> {
        mailbox_ref(&self.boxes, id.into(), Some(self.name.clone()))
    }
}

impl<M: Bridged> SlotContext<M> {
    /// The slots at the other side of this set's
    /// [`SlotBridge`](super::SlotBridge). Without one
    /// ([`Slots::bridge`](super::Slots::bridge)), mail to them
    /// fails.
    pub fn bridge(&self) -> FarSlots<M::Peer> {
        FarSlots {
            end: self.boxes.end.clone(),
            from: self.name.clone(),
            peer: PhantomData,
        }
    }
}

impl<M> Clone for SlotContext<M> {
    fn clone(&self) -> Self {
        SlotContext {
            slot: self.slot.clone(),
            name: self.name.clone(),
            local: self.local.clone(),
            boxes: self.boxes.clone(),
        }
    }
}

impl<M> fmt::Debug for SlotContext<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SlotContext")
            .field("name", &self.name)
            .field("id", &self.id())
            .field("count", &self.count())
            .field("cpu", &self.cpu())
            .finish()
    }
}
