//! [`SlotBridge`]: joins the mailboxes of two sets of slots, whichever
//! starts first.

use std::any::{Any, TypeId};
use std::fmt;
use std::marker::PhantomData;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};

use super::mailbox::{Mailbox, MailboxRef};
use crate::routing::SlotId;
use crate::rt;
use crate::transport::Error;

/// A [`Mailbox`] whose slots talk to those of another set, over a
/// [`SlotBridge`]. Each of the two names the other:
///
/// ```
/// # use grpc_compio::server::{Bridged, Mailbox, SlotContext};
/// # struct Control;
/// # struct Shards;
/// # impl Mailbox for Control { type Message = (); async fn on_message(&self, _: &SlotContext<Self>, _: ()) {} }
/// # impl Mailbox for Shards { type Message = (); async fn on_message(&self, _: &SlotContext<Self>, _: ()) {} }
/// impl Bridged for Control {
///     type Peer = Shards;
/// }
/// impl Bridged for Shards {
///     type Peer = Control;
/// }
/// ```
pub trait Bridged: Mailbox {
    /// The mailbox at the other side.
    type Peer: Bridged<Peer = Self>;
}

/// Joins the mailboxes of two sets of slots ([`Slots`](super::Slots) or
/// [`Slot`](super::Slot)), so that each can [`mail`](MailboxRef::mail) the
/// other's, whichever starts first.
///
/// Give a clone, or a reference, to each with
/// [`bridge`](super::Slots::bridge); their code then reaches the
/// other side with [`SlotContext::bridge`](super::SlotContext::bridge). It
/// has two sides: another set that joins fails with [`Error::Config`], unless
/// the one on its side has ended; then it takes its place, and mail across
/// goes to it. It keeps neither side running.
///
/// It carries messages. For gRPC calls between two servers, see
/// [`ServerBridge`](crate::server::ServerBridge).
pub struct SlotBridge<A: Bridged<Peer = B>, B: Bridged<Peer = A>> {
    link: Arc<Link>,
    sides: PhantomData<fn() -> (A, B)>,
}

impl<A: Bridged<Peer = B>, B: Bridged<Peer = A>> SlotBridge<A, B> {
    /// A bridge neither side has joined.
    pub fn new() -> Self {
        SlotBridge {
            link: Arc::default(),
            sides: PhantomData,
        }
    }

    pub(super) fn link(&self) -> &Arc<Link> {
        &self.link
    }
}

impl<A: Bridged<Peer = B>, B: Bridged<Peer = A>> Default for SlotBridge<A, B> {
    fn default() -> Self {
        SlotBridge::new()
    }
}

impl<A: Bridged<Peer = B>, B: Bridged<Peer = A>> Clone for SlotBridge<A, B> {
    fn clone(&self) -> Self {
        SlotBridge {
            link: self.link.clone(),
            sides: PhantomData,
        }
    }
}

impl<A: Bridged<Peer = B>, B: Bridged<Peer = A>> fmt::Debug for SlotBridge<A, B> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.link.lock();
        let joined = state.sides.iter().flatten().filter(|side| !side.left);
        let joined = joined.count();
        f.debug_struct("SlotBridge")
            .field("joined", &joined)
            .finish()
    }
}

/// Marks a bridge's first mailbox type; never named.
#[derive(Debug)]
pub struct First;
/// Marks a bridge's second mailbox type; never named.
#[derive(Debug)]
pub struct Second;

/// Says a mailbox is one of a bridge's two, `A` or `B`.
pub trait OneOf<A, B, Which> {}
impl<A, B> OneOf<A, B, First> for A {}
impl<A, B> OneOf<A, B, Second> for B {}

/// The slots at the other side of a [`SlotBridge`], from
/// [`SlotContext::bridge`](super::SlotContext::bridge).
pub struct FarSlots<P: Mailbox> {
    /// `None`: this set joined no bridge.
    pub(super) end: Option<End>,
    pub(super) from: Arc<str>,
    pub(super) peer: PhantomData<fn() -> P>,
}

impl<P: Mailbox> FarSlots<P> {
    /// The mailbox of the other side's slot `id`. Mail waits for the other
    /// side to start, until this side stops.
    pub fn mailbox(&self, id: impl Into<SlotId>) -> MailboxRef<P::Message> {
        MailboxRef::far(self.end.clone(), id.into(), self.from.clone())
    }
}

impl<P: Mailbox> fmt::Debug for FarSlots<P> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FarSlots").finish_non_exhaustive()
    }
}

/// One side of a link.
#[derive(Clone)]
pub(super) struct End {
    link: Arc<Link>,
    side: usize,
    /// Which set to join the bridge this is: not to take the one that took
    /// its place for itself.
    joined: u64,
}

/// A set's mailboxes, whatever their message type.
pub(super) type AnyPosts = Arc<dyn Any + Send + Sync>;

/// What the sides share.
#[derive(Default)]
pub(super) struct Link(Mutex<Sides>);

#[derive(Default)]
struct Sides {
    sides: [Option<Side>; 2],
    waiting: Vec<(u64, Waker)>,
    next: u64,
    joined: u64,
}

struct Side {
    mailbox: TypeId,
    /// Its mailboxes, once made.
    posts: Option<AnyPosts>,
    /// It has begun to stop: it waits for the other side no more.
    stopping: bool,
    /// It has ended: another set may take its place. Until then its
    /// mailboxes stay, closed.
    left: bool,
    joined: u64,
}

impl Link {
    fn lock(&self) -> MutexGuard<'_, Sides> {
        // Nothing panics under the lock.
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Joins a set whose mailboxes are `M`, which are still to be made.
    pub(super) fn join<M: Bridged>(self: &Arc<Self>) -> Result<End, Error> {
        let mailbox = TypeId::of::<M>();
        let mut state = self.lock();
        let is_mine = |side: &Option<Side>| side.as_ref().is_some_and(|s| s.mailbox == mailbox);
        // Its two mailbox types have a side each, given as they first join.
        let mine = state.sides.iter().position(is_mine);
        let side = mine.or_else(|| state.sides.iter().position(Option::is_none));
        let is_free = |side: &usize| state.sides[*side].as_ref().is_none_or(|s| s.left);
        let Some(side) = side.filter(is_free) else {
            return Err(Error::Config(
                "this SlotBridge has a set of slots on that side already; it joins two".to_owned(),
            ));
        };
        state.joined += 1;
        let joined = state.joined;
        state.sides[side] = Some(Side {
            mailbox,
            posts: None,
            stopping: false,
            left: false,
            joined,
        });
        Ok(End {
            link: self.clone(),
            side,
            joined,
        })
    }

    fn change(&self, change: impl FnOnce(&mut Sides)) {
        let wakers: Vec<Waker> = {
            let mut state = self.lock();
            change(&mut state);
            state.waiting.iter().map(|(_, w)| w.clone()).collect()
        };
        rt::wake_all(wakers);
    }
}

impl End {
    /// Changes this set's side, unless another set took its place.
    fn change(&self, change: impl FnOnce(&mut Side)) {
        self.link.change(|state| {
            let side = state.sides[self.side].as_mut();
            if let Some(side) = side.filter(|side| side.joined == self.joined) {
                change(side);
            }
        });
    }

    /// This side's mailboxes are made.
    pub(super) fn fill(&self, posts: AnyPosts) {
        self.change(|side| side.posts = Some(posts));
    }

    /// This side stops.
    pub(super) fn stopping(&self) {
        self.change(|side| side.stopping = true);
    }

    /// This side has ended.
    pub(super) fn leave(&self) {
        self.change(|side| (side.stopping, side.left) = (true, true));
    }

    /// The other side's mailboxes, if it has started.
    pub(super) fn far(&self) -> Option<AnyPosts> {
        let state = self.link.lock();
        state.sides[1 - self.side].as_ref()?.posts.clone()
    }

    /// The other side's mailboxes once it has started; `None` if this side
    /// stops first.
    pub(super) async fn started(&self) -> Option<AnyPosts> {
        let mut waiting = Waiting {
            end: self,
            key: None,
        };
        std::future::poll_fn(|cx| waiting.poll(cx)).await
    }
}

/// Someone waiting for the other side to start, until dropped.
struct Waiting<'a> {
    end: &'a End,
    key: Option<u64>,
}

impl Waiting<'_> {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Option<AnyPosts>> {
        let mut state = self.end.link.lock();
        let far = state.sides[1 - self.end.side].as_ref();
        if let Some(posts) = far.and_then(|side| side.posts.clone()) {
            return Poll::Ready(Some(posts));
        }
        if state.sides[self.end.side]
            .as_ref()
            .is_none_or(|s| s.stopping || s.joined != self.end.joined)
        {
            return Poll::Ready(None);
        }
        let waker = rt::remote_waker(cx.waker());
        let key = self.key.get_or_insert_with(|| {
            state.next += 1;
            state.next
        });
        state.waiting.retain(|(other, _)| other != key);
        state.waiting.push((*key, waker));
        Poll::Pending
    }
}

impl Drop for Waiting<'_> {
    fn drop(&mut self) {
        if let Some(key) = self.key {
            self.end
                .link
                .lock()
                .waiting
                .retain(|(other, _)| *other != key);
        }
    }
}
