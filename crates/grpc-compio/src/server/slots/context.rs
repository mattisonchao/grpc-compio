//! [`SlotContext`]: the slot a closure, a handler or a mailbox runs on.

use std::fmt;
use std::future::Future;
use std::marker::PhantomData;
use std::rc::Rc;
use std::sync::Arc;

use super::bridge::{AnyPosts, Bridged, End, FarSlots};
use super::mailbox::{Mailbox, MailboxRef, mailbox_ref};
use super::post::Close;
use super::tasks::Tasks;
use crate::BoxError;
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
    /// The name of the set the slot is in.
    set: Arc<str>,
    local: Rc<M>,
    boxes: Boxes,
    /// The tasks [`spawn`](Self::spawn) runs.
    tasks: Rc<Tasks>,
}

impl SlotContext {
    /// Slot `slot`, named `name`, of the set `set`, without a mailbox.
    pub(super) fn new(slot: RoutingSlot, name: Arc<str>, set: Arc<str>, tasks: Rc<Tasks>) -> Self {
        SlotContext {
            slot,
            name,
            set,
            local: Rc::new(()),
            boxes: Boxes::default(),
            tasks,
        }
    }
}

impl<M> SlotContext<M> {
    /// The same slot, with mailbox `local` and the set's `boxes`.
    pub(super) fn with_mailbox<N>(&self, local: Rc<N>, boxes: Boxes) -> SlotContext<N> {
        SlotContext {
            slot: self.slot.clone(),
            name: self.name.clone(),
            set: self.set.clone(),
            local,
            boxes,
            tasks: self.tasks.clone(),
        }
    }

    /// Runs `task` on this slot, beside its servers and mailbox; the slot
    /// stands or falls with it, as with
    /// [`HandlerPanics::Propagate`](crate::server::HandlerPanics::Propagate)
    /// for a handler.
    ///
    /// A task that panics or returns an error fails the slot, as a server
    /// that does: every slot of the set stops, and the
    /// [`SlotsHandle`](super::SlotsHandle) returns the error (`slot <name>
    /// panicked` for a panic). A panic stops this slot at once, since its
    /// state may be half updated; after an error, its calls in flight get
    /// their grace, as on the other slots. A task that returns `Ok` just
    /// ends.
    ///
    /// When the slots stop, a task still running is cancelled once the
    /// servers have stopped (after a graceful shutdown's drain). It is
    /// dropped, with all it holds, before the mailbox's
    /// [`stop`](Mailbox::stop) runs and before the slots have ended; one
    /// spawned after that never runs.
    ///
    /// ```no_run
    /// # use grpc_compio::server::{NamedService, Server, Service, Slots};
    /// # async fn flush_the_log() -> std::io::Result<()> { Ok(()) }
    /// # async fn run<S>(service: fn() -> S) -> Result<(), grpc_compio::transport::Error>
    /// # where S: Service + NamedService {
    /// Slots::new("api", 4)
    ///     .add_server(move |slot| {
    ///         // If flushing fails, the slots stop with its error.
    ///         slot.spawn(flush_the_log());
    ///         Server::builder()
    ///             .listen("[::]:50051".parse().unwrap())
    ///             .add_service(service())
    ///     })
    ///     .serve()
    ///     .await
    /// # }
    /// ```
    pub fn spawn<F, E>(&self, task: F)
    where
        F: Future<Output = Result<(), E>> + 'static,
        E: Into<BoxError>,
    {
        self.tasks
            .spawn(async move { task.await.map_err(Into::into) });
    }

    /// The tasks [`spawn`](Self::spawn) runs on this slot.
    pub(super) fn tasks(&self) -> &Tasks {
        &self.tasks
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

    /// The name of the set this slot is in: `data` for the slots of
    /// `Slots::new("data", 4)`, and a [`Slot`](super::Slot)'s own name. What
    /// [`SlotsStats::name`](super::SlotsStats::name) gives for the set.
    pub fn slots_name(&self) -> &str {
        &self.set
    }

    /// This slot as routing knows it.
    pub(super) fn routing(&self) -> &RoutingSlot {
        &self.slot
    }

    /// The same slot, for a closure that was added before the mailbox.
    pub(super) fn without_mailbox(&self) -> SlotContext {
        self.with_mailbox(Rc::new(()), Boxes::default())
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
            set: self.set.clone(),
            local: self.local.clone(),
            boxes: self.boxes.clone(),
            tasks: self.tasks.clone(),
        }
    }
}

impl<M> fmt::Debug for SlotContext<M> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SlotContext")
            .field("name", &self.name)
            .field("slots", &self.set)
            .field("id", &self.id())
            .field("count", &self.count())
            .field("cpu", &self.cpu())
            .finish()
    }
}
