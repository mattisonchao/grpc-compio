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
    /// The owner waiting in [`Shutdown::drained`].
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
/// [`Shutdown::drained`] waiting while it lives.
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

    /// Completes once no watch is left.
    #[cfg_attr(not(feature = "http3"), allow(dead_code))]
    pub(crate) async fn drained(&self) {
        poll_fn(|cx| {
            if self.0.watches.borrow().live == 0 {
                return Poll::Ready(());
            }
            self.0.drained.set(Some(cx.waker().clone()));
            Poll::Pending
        })
        .await;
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
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Wake;

    use super::*;

    struct Count(AtomicUsize);

    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::Relaxed);
        }
    }

    fn counter() -> (Arc<Count>, Waker) {
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let waker = Waker::from(count.clone());
        (count, waker)
    }

    #[test]
    fn fire_wakes_every_watch_once() {
        let shutdown = Shutdown::default();
        let (count, waker) = counter();
        let mut cx = Context::from_waker(&waker);
        let watches: Vec<_> = (0..3).map(|_| shutdown.watch()).collect();
        for watch in &watches {
            assert!(watch.poll_fired(&mut cx).is_pending());
            // Polling again keeps one waker.
            assert!(watch.poll_fired(&mut cx).is_pending());
        }
        shutdown.fire();
        assert_eq!(count.0.load(Ordering::Relaxed), 3);
        for watch in &watches {
            assert!(watch.poll_fired(&mut cx).is_ready());
        }
        // A watch made after the shutdown sees it too.
        assert!(shutdown.watch().poll_fired(&mut cx).is_ready());
    }

    #[test]
    fn drained_waits_for_every_watch() {
        let shutdown = Shutdown::default();
        let (count, waker) = counter();
        let mut cx = Context::from_waker(&waker);
        let a = shutdown.watch();
        let b = shutdown.watch();
        let mut drained = Box::pin(shutdown.drained());
        assert!(drained.as_mut().poll(&mut cx).is_pending());
        drop(a);
        assert_eq!(count.0.load(Ordering::Relaxed), 0);
        // Slots are reused.
        let c = shutdown.watch();
        assert_eq!(c.slot, 0);
        drop(b);
        drop(c);
        assert_eq!(count.0.load(Ordering::Relaxed), 1);
        assert!(drained.as_mut().poll(&mut cx).is_ready());
    }

    /// A shutdown prints whether it fired and how many watch it.
    #[test]
    fn shutdowns_print_their_state() {
        let shutdown = Shutdown::default();
        let watch = shutdown.watch();
        assert_eq!(
            format!("{shutdown:?}"),
            "Shutdown { fired: false, watches: 1 }"
        );
        shutdown.fire();
        assert_eq!(format!("{watch:?}"), "Watch { fired: true }");
    }
}
