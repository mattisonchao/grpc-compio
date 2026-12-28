//! A one-shot broadcast that also counts its listeners.
//!
//! The owner of a [`Shutdown`] hands a [`Watch`] to each task that must
//! stop when it fires, fires it once, and can then wait until every watch
//! is dropped (every such task has ended).

use std::cell::{Cell, RefCell};
use std::fmt;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

#[derive(Default)]
struct Inner {
    fired: Cell<bool>,
    watches: RefCell<Watches>,
    /// The owner waiting in [`Shutdown::poll_drained`].
    drained: Cell<Option<Waker>>,
}

/// The wakers of the live watches, one slot each; freed slots are reused.
#[derive(Default)]
struct Watches {
    slots: Vec<Option<Waker>>,
    free: Vec<usize>,
    live: usize,
}

/// The owner's end.
#[derive(Default)]
pub(crate) struct Shutdown(Rc<Inner>);

/// A task's end: tells it when the shutdown fired, and keeps the owner's
/// [`Shutdown::poll_drained`] waiting while it lives.
pub(crate) struct Watch {
    inner: Rc<Inner>,
    slot: usize,
}

impl fmt::Debug for Shutdown {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Shutdown")
            .field("fired", &self.0.fired.get())
            .field("watches", &self.0.watches.borrow().live)
            .finish()
    }
}

impl fmt::Debug for Watch {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Watch")
            .field("fired", &self.inner.fired.get())
            .finish()
    }
}

impl Shutdown {
    /// A new watch.
    pub(crate) fn watch(&self) -> Watch {
        let mut watches = self.0.watches.borrow_mut();
        watches.live += 1;
        let slot = match watches.free.pop() {
            Some(slot) => slot,
            None => {
                watches.slots.push(None);
                watches.slots.len() - 1
            }
        };
        Watch {
            inner: self.0.clone(),
            slot,
        }
    }

    /// Fires: every watch sees it, now and later.
    pub(crate) fn fire(&self) {
        self.0.fired.set(true);
        // Taken out first: a woken task may drop its watch at once.
        let wakers: Vec<Waker> = self
            .0
            .watches
            .borrow_mut()
            .slots
            .iter_mut()
            .filter_map(Option::take)
            .collect();
        wakers.into_iter().for_each(Waker::wake);
    }

    /// Ready once no watch is left; until then `cx` is woken as the last
    /// one goes. One owner waits: a second waker replaces the first.
    pub(crate) fn poll_drained(&self, cx: &mut Context<'_>) -> Poll<()> {
        if self.0.watches.borrow().live == 0 {
            return Poll::Ready(());
        }
        self.0.drained.set(Some(cx.waker().clone()));
        Poll::Pending
    }
}

impl Watch {
    /// Ready once the shutdown fired.
    pub(crate) fn poll_fired(&self, cx: &mut Context<'_>) -> Poll<()> {
        if self.inner.fired.get() {
            return Poll::Ready(());
        }
        let mut watches = self.inner.watches.borrow_mut();
        let slot = &mut watches.slots[self.slot];
        if !slot.as_ref().is_some_and(|w| w.will_wake(cx.waker())) {
            *slot = Some(cx.waker().clone());
        }
        Poll::Pending
    }

    /// Runs `future` to its end, or `None` if the shutdown fires first.
    pub(crate) async fn until<F: Future>(&self, future: F) -> Option<F::Output> {
        let mut future = pin!(future);
        poll_fn(|cx| {
            if self.poll_fired(cx).is_ready() {
                return Poll::Ready(None);
            }
            future.as_mut().poll(cx).map(Some)
        })
        .await
    }
}

impl Drop for Watch {
    fn drop(&mut self) {
        let mut watches = self.inner.watches.borrow_mut();
        watches.slots[self.slot] = None;
        watches.free.push(self.slot);
        watches.live -= 1;
        let last = watches.live == 0;
        drop(watches);
        if last && let Some(owner) = self.inner.drained.take() {
            owner.wake();
        }
    }
}

#[cfg(test)]
mod tests;
