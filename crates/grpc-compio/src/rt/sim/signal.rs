//! Wake-ups between the test body and the nodes' processes, which share
//! one thread under compio-sim.

use std::cell::RefCell;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Poll, Waker};

/// Wakes the tasks waiting for some state to change; each waiter checks
/// its own condition again when woken.
#[derive(Debug, Clone, Default)]
pub(super) struct Changes(Rc<RefCell<Vec<Waker>>>);

impl Changes {
    /// Wakes every waiter.
    pub(super) fn notify(&self) {
        for waker in self.0.take() {
            waker.wake();
        }
    }

    /// Waits until `ready` holds, checking it at every change.
    pub(super) async fn until(&self, mut ready: impl FnMut() -> bool) {
        poll_fn(|cx| {
            if ready() {
                return Poll::Ready(());
            }
            let mut wakers = self.0.borrow_mut();
            if !wakers.iter().any(|w| w.will_wake(cx.waker())) {
                wakers.push(cx.waker().clone());
            }
            Poll::Pending
        })
        .await;
    }
}

/// A one-shot signal: once fired, every wait completes.
#[derive(Debug, Clone, Default)]
pub(super) struct Signal {
    fired: Rc<RefCell<bool>>,
    changes: Changes,
}

impl Signal {
    pub(super) fn fire(&self) {
        *self.fired.borrow_mut() = true;
        self.changes.notify();
    }

    pub(super) async fn wait(self) {
        let fired = self.fired.clone();
        self.changes.until(|| *fired.borrow()).await;
    }
}
