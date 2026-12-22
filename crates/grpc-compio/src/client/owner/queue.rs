//! The command queue of an owner: anyone on its slot pushes, its driver
//! drains everything queued on each wakeup.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::task::{Context, Poll, Waker};

pub(crate) struct Queue<C> {
    items: RefCell<VecDeque<C>>,
    driver: Cell<Option<Waker>>,
}

impl<C> Default for Queue<C> {
    fn default() -> Self {
        Queue {
            items: RefCell::new(VecDeque::new()),
            driver: Cell::new(None),
        }
    }
}

impl<C> Queue<C> {
    /// Queues `command` and wakes the driver.
    pub(crate) fn push(&self, command: C) {
        self.items.borrow_mut().push_back(command);
        if let Some(waker) = self.driver.take() {
            waker.wake();
        }
    }

    /// Moves every queued command to `out`. Ready when there was any;
    /// otherwise the driver is woken by the next push.
    pub(crate) fn poll_drain(&self, cx: &mut Context<'_>, out: &mut Vec<C>) -> Poll<()> {
        let mut items = self.items.borrow_mut();
        if items.is_empty() {
            self.driver.set(Some(cx.waker().clone()));
            return Poll::Pending;
        }
        out.extend(items.drain(..));
        Poll::Ready(())
    }

    /// Hands every queued command to `take`, in order, without waiting.
    /// `take` must not push to this queue.
    pub(crate) fn drain_with(&self, mut take: impl FnMut(C)) {
        let mut items = self.items.borrow_mut();
        for command in items.drain(..) {
            take(command);
        }
    }
}

#[cfg(test)]
mod tests;
