//! Mailboxes: typed messages between slots. [`Mailbox`] is what the
//! application implements, [`MailboxRef`] how anyone sends.

use std::fmt;
use std::future::{Future, poll_fn};
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use super::bridge::{AnyPosts, End};
use super::context::{Boxes, SlotContext};
use super::into::Making;
use super::post::{Close, Post, Refused, Ticket};
use crate::routing::{Slot as RoutingSlot, SlotId};
use crate::rt;

/// How long a message may keep others waiting before each warning.
const WARN_EVERY: Duration = Duration::from_secs(10);

/// One slot's state that other slots can message: the shards a slot owns,
/// say. [`Slots::mailbox`](super::Slots::mailbox) makes one on each slot.
///
/// Code on the slot, such as its services' handlers, calls it directly
/// ([`SlotContext::local`]): gRPC calls don't go through the mailbox. Other
/// slots, and code outside the slots, [`mail`](MailboxRef::mail) it a
/// message.
///
/// There is no reply: put a oneshot sender in the message for that, and
/// await it in a handler or a task, never in `on_message`, where two slots
/// that ask each other would both wait. A slot that stops drops the messages
/// it didn't handle, and so their senders: the wait then ends with an error.
///
/// It lives longer than the servers: it is made before its slot's servers,
/// takes messages until the servers of every slot have stopped, handles
/// those already in the mailbox, and stops. A panic in it stops all the
/// slots, as a slot's failure does.
///
/// ```
/// use std::cell::RefCell;
/// use std::collections::HashSet;
///
/// use grpc_compio::server::{Mailbox, SlotContext};
///
/// #[derive(Default)]
/// struct Shards(RefCell<HashSet<u64>>);
///
/// enum Command {
///     Open(u64),
///     Close(u64),
/// }
///
/// impl Mailbox for Shards {
///     type Message = Command;
///
///     async fn on_message(&self, _slot: &SlotContext<Self>, message: Command) {
///         match message {
///             Command::Open(shard) => self.0.borrow_mut().insert(shard),
///             Command::Close(shard) => self.0.borrow_mut().remove(&shard),
///         };
///     }
/// }
/// ```
pub trait Mailbox: Sized + 'static {
    /// What others send it.
    type Message: Send + 'static;

    /// Handles one message. The next waits until this one is done; they come
    /// in the order they went in ([`MailboxRef`]). Spawn a task for work the
    /// others shouldn't wait for.
    fn on_message(
        &self,
        slot: &SlotContext<Self>,
        message: Self::Message,
    ) -> impl Future<Output = ()>;

    /// Runs once on every slot when a graceful shutdown starts, before the
    /// first server begins to stop: to end calls that don't end by
    /// themselves, such as long streams, which would hold their server up.
    /// Does nothing by default.
    ///
    /// The servers wait until it has returned on every slot, for at most the
    /// shutdown's grace, or the first server's
    /// ([`shutdown_grace`](crate::server::Server::shutdown_grace)); without
    /// one, for as long as it takes. Until then they take new calls, and the
    /// mailbox handles its messages, so note here that the slot stops if
    /// calls that start now should end too.
    ///
    /// It doesn't run when a slot failed, since all stop at once then, nor
    /// when the slots stop before they all served. A panic in it is a
    /// slot's failure.
    fn on_shutdown(&self, slot: &SlotContext<Self>) -> impl Future<Output = ()> {
        let _ = slot;
        async {}
    }

    /// Runs last, once the servers have stopped and the messages are
    /// handled: to flush and close. Does nothing by default.
    fn stop(&self, slot: &SlotContext<Self>) -> impl Future<Output = ()> {
        let _ = slot;
        async {}
    }
}

/// One slot's mailbox, to send to: from
/// [`SlotContext::mailbox`] or [`SlotsHandle::mailbox`](super::SlotsHandle::mailbox).
///
/// It can be kept, cloned and used from any thread, such as by the slots of
/// another [`Slots`](super::Slots). It doesn't keep its slot running.
///
/// Messages are handled in the order they went in, whoever sent them: if one
/// [`mail`](Self::mail) returned `Ok` before another to the same slot began,
/// from any slot or across a [`SlotBridge`](super::SlotBridge), its message is
/// handled first. So when a control slot tells slot 2 that it owns a key, and
/// then slot 0 that the key is on slot 2, slot 2 knows before any mail slot 0
/// sends it about the key.
///
/// A mailbox holds 1,024 messages.
pub struct MailboxRef<T> {
    to: To<T>,
    /// The slot that sends, for the log.
    from: Option<Arc<str>>,
}

/// Where a [`MailboxRef`] sends.
enum To<T> {
    Slot(Arc<Post<T>>),
    /// Slot `id` at the other side of a bridge, which may not have started.
    Far {
        end: End,
        id: SlotId,
    },
    /// Nowhere.
    None(MailErrorKind),
}

impl<T> Clone for To<T> {
    fn clone(&self) -> Self {
        match self {
            To::Slot(post) => To::Slot(post.clone()),
            To::Far { end, id } => To::Far {
                end: end.clone(),
                id: *id,
            },
            To::None(reason) => To::None(*reason),
        }
    }
}

impl<T: Send + 'static> MailboxRef<T> {
    /// Slot `id`'s at the other side of the bridge at `end`, if there is
    /// one.
    pub(super) fn far(end: Option<End>, id: SlotId, from: Arc<str>) -> Self {
        MailboxRef {
            to: end.map_or(To::None(MailErrorKind::NoBridge), |end| To::Far { end, id }),
            from: Some(from),
        }
    }

    /// The mailbox now; or why there is none.
    fn post(&self) -> Result<Arc<Post<T>>, MailErrorKind> {
        match &self.to {
            To::Slot(post) => Ok(post.clone()),
            To::Far { end, id } => find(&end.far().ok_or(MailErrorKind::NotStarted)?, *id),
            To::None(reason) => Err(*reason),
        }
    }

    /// Puts `message` in the mailbox, waiting while it is full. `Ok` says it
    /// is in the mailbox, not that it was handled.
    ///
    /// A slot that mails from its own `on_message` handles nothing while it
    /// waits. Two that mail each other so, with both mailboxes full, wait
    /// for ever, and so does one that mails itself: use
    /// [`try_mail`](Self::try_mail) there, or mail from a task. A mailbox
    /// kept full by one message for 10 seconds is logged.
    ///
    /// Dropped while it waits, it sends nothing.
    ///
    /// # Errors
    ///
    /// The message back, if the slot has stopped, or stops first.
    pub async fn mail(&self, message: T) -> Result<(), MailError<T>> {
        let post = match &self.to {
            To::Far { end, id } => match end.started().await {
                Some(posts) => find(&posts, *id),
                None => Err(MailErrorKind::NotStarted),
            },
            _ => self.post(),
        };
        let post = match post {
            Ok(post) => post,
            Err(reason) => return Err(MailError::new(message, reason)),
        };
        let mut ticket = Ticket::new(&post);
        let mut message = Some(message);
        let sent =
            poll_fn(|cx| post.poll_send(&mut ticket, &mut message, self.from.as_deref(), cx));
        match (sent.await, message) {
            (Err(refused), Some(message)) => Err(MailError::new(message, refused.into())),
            _ => Ok(()),
        }
    }

    /// Puts `message` in the mailbox if there is room now.
    ///
    /// # Errors
    ///
    /// The message back, if the mailbox is full
    /// ([`is_full`](MailError::is_full)) or the slot has stopped.
    pub fn try_mail(&self, message: T) -> Result<(), MailError<T>> {
        match self.post() {
            Ok(post) => post
                .try_send(message)
                .map_err(|(message, refused)| MailError::new(message, refused.into())),
            Err(reason) => Err(MailError::new(message, reason)),
        }
    }
}

impl<T> Clone for MailboxRef<T> {
    fn clone(&self) -> Self {
        MailboxRef {
            to: self.to.clone(),
            from: self.from.clone(),
        }
    }
}

impl<T> fmt::Debug for MailboxRef<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut out = f.debug_tuple("MailboxRef");
        match &self.to {
            To::Slot(post) => out.field(post),
            To::Far { id, .. } => out.field(&format_args!("slot {id} across the bridge")),
            To::None(reason) => out.field(reason),
        };
        out.finish()
    }
}

/// A message that wasn't sent, and why.
#[must_use]
pub struct MailError<T> {
    message: T,
    kind: MailErrorKind,
}

/// Why a message wasn't sent: [`MailError::kind`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum MailErrorKind {
    /// The mailbox is full ([`MailboxRef::try_mail`] only).
    Full,
    /// The slot has stopped.
    Stopped,
    /// There is no slot with that number.
    NoSlot,
    /// The other side of the bridge hasn't started
    /// ([`MailboxRef::try_mail`]), or this side stopped before it did.
    NotStarted,
    /// These slots joined no [`SlotBridge`](super::SlotBridge).
    NoBridge,
}

impl From<Refused> for MailErrorKind {
    fn from(refused: Refused) -> Self {
        match refused {
            Refused::Full => MailErrorKind::Full,
            Refused::Closed => MailErrorKind::Stopped,
        }
    }
}

impl<T> MailError<T> {
    fn new(message: T, kind: MailErrorKind) -> Self {
        MailError { message, kind }
    }

    /// Why it wasn't sent.
    pub fn kind(&self) -> MailErrorKind {
        self.kind
    }

    /// The mailbox was full ([`MailboxRef::try_mail`] only); otherwise the
    /// slot has stopped, or there is none with that number.
    pub fn is_full(&self) -> bool {
        self.kind == MailErrorKind::Full
    }

    /// The message.
    pub fn into_message(self) -> T {
        self.message
    }
}

impl<T> fmt::Debug for MailError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("MailError").field(&self.kind).finish()
    }
}

impl<T> fmt::Display for MailError<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self.kind {
            MailErrorKind::NoSlot => "there is no slot with that number",
            MailErrorKind::NoBridge => "these slots joined no SlotBridge (bridge)",
            MailErrorKind::NotStarted => "the other side of the bridge hasn't started",
            MailErrorKind::Full => "the slot's mailbox is full",
            MailErrorKind::Stopped => "the slot has stopped",
        })
    }
}

impl<T> std::error::Error for MailError<T> {}

/// The mailboxes of a set of slots.
type Posts<T> = Vec<Arc<Post<T>>>;

/// Slot `id`'s of `boxes`, whose messages are `T`.
pub(super) fn mailbox_ref<T: Send + 'static>(
    boxes: &Boxes,
    id: SlotId,
    from: Option<Arc<str>>,
) -> MailboxRef<T> {
    let post = match &boxes.posts {
        Some(posts) => find(posts, id),
        None => Err(MailErrorKind::NoSlot), // coverage: unreachable (only sets with mailboxes get here)
    };
    MailboxRef {
        to: post.map_or_else(To::None, To::Slot),
        from,
    }
}

/// Slot `id`'s mailbox of `posts`, whose messages are `T`.
fn find<T: Send + 'static>(posts: &AnyPosts, id: SlotId) -> Result<Arc<Post<T>>, MailErrorKind> {
    let posts = posts.downcast_ref::<Posts<T>>();
    let post = posts.and_then(|posts| posts.get(id.index()));
    post.cloned().ok_or(MailErrorKind::NoSlot)
}

/// A slot's `mailbox` closure.
pub(super) type Maker<M> = Box<dyn FnOnce(SlotContext) -> Making<M> + Send>;

/// Makes the mailboxes for the slots with these names.
pub(super) type MailMaker<M> = Box<dyn FnOnce(&[String], Option<End>) -> Mail<M>>;

/// The mailboxes of a set, and what starts each on its slot.
pub(super) struct Mail<M> {
    pub(super) boxes: Boxes,
    pub(super) starters: Vec<Starter<M>>,
}

/// Starts one slot's mailbox, on that slot. Dropped instead, it closes it.
pub(super) type Starter<M> = Box<
    dyn FnOnce(RoutingSlot, Arc<str>, Arc<str>) -> Making<(SlotContext<M>, Option<Running>)> + Send,
>;

/// Slots without mailboxes.
pub(super) fn none() -> MailMaker<()> {
    Box::new(|names, _| Mail {
        boxes: Boxes::default(),
        starters: names
            .iter()
            .map(|_| {
                Box::new(|slot, name, set| {
                    let context = SlotContext::new(slot, name, set, Rc::new(()), Boxes::default());
                    Box::pin(std::future::ready(Ok((context, None)))) as Making<_>
                }) as Starter<()>
            })
            .collect(),
    })
}

/// Mailboxes that `make`'s closures make, one each.
pub(super) fn some<M: Mailbox>(mut make: impl FnMut() -> Maker<M> + 'static) -> MailMaker<M> {
    Box::new(move |names, end| {
        let posts: Posts<M::Message> = names
            .iter()
            .map(|name| Arc::new(Post::new(name.clone())))
            .collect();
        let any: AnyPosts = Arc::new(posts.clone());
        if let Some(end) = &end {
            end.fill(any.clone());
        }
        let boxes = Boxes {
            posts: Some(any),
            closes: posts.iter().map(|post| post.clone() as _).collect(),
            end: end.clone(),
        };
        let starters = posts
            .into_iter()
            .map(|post| {
                starter(
                    make(),
                    Closing(post.clone(), end.clone()),
                    post,
                    boxes.clone(),
                )
            })
            .collect();
        Mail { boxes, starters }
    })
}

fn starter<M: Mailbox>(
    make: Maker<M>,
    closing: Closing,
    post: Arc<Post<M::Message>>,
    boxes: Boxes,
) -> Starter<M> {
    Box::new(move |slot, name, set| {
        Box::pin(async move {
            let making = make(SlotContext::new(
                slot.clone(),
                name.clone(),
                set.clone(),
                Rc::new(()),
                Boxes::default(),
            ));
            let context = SlotContext::new(slot, name, set, Rc::new(making.await?), boxes);
            let told = context.clone();
            let running = Running {
                on_shutdown: Some(Box::pin(async move {
                    told.local().on_shutdown(&told).await;
                })),
                task: rt::spawn(handle_messages(context.clone(), post)),
                closing,
            };
            Ok((context, Some(running)))
        })
    })
}

/// Handles a slot's messages, one at a time, until the mailbox is closed
/// and empty; then stops it.
async fn handle_messages<M: Mailbox>(slot: SlotContext<M>, post: Arc<Post<M::Message>>) {
    while let Some(message) = poll_fn(|cx| post.poll_receive(cx)).await {
        let mut handling = pin!(slot.local().on_message(&slot, message));
        // Most messages are done at once: a timer only for the others.
        let done = poll_fn(|cx| std::task::Poll::Ready(handling.as_mut().poll(cx).is_ready()));
        if done.await {
            continue;
        }
        let since = rt::now();
        while rt::timeout(WARN_EVERY, handling.as_mut()).await.is_err() {
            // coverage: unreachable (it takes 10 s; compio-sim runs it: two_slots_flooding_each_other)
            if let Some((waiting, first)) = post.waiting() {
                tracing::warn!(
                    "slot {}'s mailbox is full, and its on_message has been at one message for \
                     {:?}: {waiting} waiting to mail it, the first from {first}",
                    post.name,
                    rt::now() - since,
                );
            }
        }
    }
    slot.local().stop(&slot).await;
}

/// Closes a mailbox when dropped, with what is in it.
struct Closing(Arc<dyn Close>, Option<End>);

impl Closing {
    fn close(&self, discard: bool) {
        self.0.close(discard);
        if let Some(end) = &self.1 {
            end.stopping();
        }
    }
}

impl Drop for Closing {
    fn drop(&mut self) {
        self.close(true);
    }
}

/// A mailbox handling its messages on this slot. Dropped, it ends where it
/// is.
pub(super) struct Running {
    /// [`Mailbox::on_shutdown`], until it is taken to run.
    pub(super) on_shutdown: Option<Pin<Box<dyn Future<Output = ()>>>>,
    pub(super) task: rt::JoinHandle<()>,
    closing: Closing,
}

impl Running {
    /// Takes no more messages; `discard`s those it has, or handles them
    /// first. Its task ends after that.
    pub(super) fn close(&self, discard: bool) {
        self.closing.close(discard);
    }
}
