use std::cell::RefCell;
use std::collections::VecDeque;
use std::fmt;
use std::future::poll_fn;
use std::marker::PhantomData;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use futures_core::Stream;

use super::state::{Event, WatcherId};
use super::{Command, Shared, XdsError};
use crate::resource::XdsResource;

/// What a watch receives.
#[derive(Debug)]
#[non_exhaustive]
pub enum WatchUpdate<T> {
    /// A new or changed resource.
    Resource(Rc<T>),
    /// The resource does not exist: the server never sent it in time, or
    /// deleted it.
    DoesNotExist,
    /// The server sent an invalid version, or the management server could
    /// not be reached (the stream failed before any response, with the
    /// reason). A resource received earlier stays valid. A stream that ends
    /// after a response is not an error: the client reconnects quietly.
    Error(XdsError),
}

/// A watch on one resource. Dropping it unsubscribes, once no other watch
/// on the same resource remains.
pub struct ResourceWatch<T> {
    pub(super) id: WatcherId,
    pub(super) slot: Rc<WatchSlot>,
    pub(super) shared: Option<Rc<Shared>>,
    pub(super) _type: PhantomData<fn() -> T>,
}

impl<T> fmt::Debug for ResourceWatch<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResourceWatch")
            .field("id", &self.id)
            .finish()
    }
}

impl<T: XdsResource> ResourceWatch<T> {
    /// The next update. Never `None` while the client is alive.
    pub async fn next(&mut self) -> Option<WatchUpdate<T>> {
        poll_fn(|cx| self.poll_update(cx)).await
    }

    /// Polls for the next update.
    pub fn poll_update(&mut self, cx: &mut Context<'_>) -> Poll<Option<WatchUpdate<T>>> {
        let mut q = self.slot.state.borrow_mut();
        match q.events.pop_front() {
            Some(ev) => Poll::Ready(Some(match ev {
                Event::Resource(r) => match r.downcast::<T>() {
                    Ok(r) => WatchUpdate::Resource(r),
                    // One resource type, two kinds: a server-side listener
                    // watched as a client one, or the other way round.
                    Err(_) => WatchUpdate::Error(XdsError(Rc::from(format!(
                        "the resource is not a {}",
                        std::any::type_name::<T>()
                            .rsplit("::")
                            .next()
                            .unwrap_or("resource")
                    )))),
                },
                Event::DoesNotExist => WatchUpdate::DoesNotExist,
                Event::Error(m) => WatchUpdate::Error(XdsError(m)),
            })),
            None => {
                q.waker = Some(cx.waker().clone());
                Poll::Pending
            }
        }
    }
}

impl<T: XdsResource> Stream for ResourceWatch<T> {
    type Item = WatchUpdate<T>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut().poll_update(cx)
    }
}

impl<T> Drop for ResourceWatch<T> {
    fn drop(&mut self) {
        if let Some(shared) = &self.shared {
            shared.watchers.borrow_mut().remove(&self.id);
            shared.command(Command::Unwatch { id: self.id });
        }
    }
}

#[derive(Default)]
pub(super) struct WatchSlot {
    state: RefCell<SlotState>,
}

#[derive(Default)]
struct SlotState {
    events: VecDeque<Event>,
    waker: Option<Waker>,
}

impl WatchSlot {
    pub(super) fn push(&self, ev: Event) {
        let mut s = self.state.borrow_mut();
        s.events.push_back(ev);
        if let Some(w) = s.waker.take() {
            w.wake();
        }
    }
}
