//! The command queue of an owner: anyone on its core pushes, its driver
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
mod tests {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Wake;

    use super::*;

    struct Count(AtomicUsize);

    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn drains_in_order_and_wakes_on_push() {
        let queue = Queue::default();
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let waker = Waker::from(count.clone());
        let mut cx = Context::from_waker(&waker);
        let mut out = Vec::new();
        assert!(queue.poll_drain(&mut cx, &mut out).is_pending());
        queue.push(1);
        queue.push(2);
        assert_eq!(count.0.load(Ordering::SeqCst), 1, "woken once");
        assert!(queue.poll_drain(&mut cx, &mut out).is_ready());
        assert_eq!(out, [1, 2]);
        assert!(queue.poll_drain(&mut cx, &mut out).is_pending());
    }

    #[test]
    fn drains_without_waiting() {
        let queue = Queue::default();
        let mut out = Vec::new();
        queue.drain_with(|c| out.push(c));
        assert!(out.is_empty());
        queue.push(1);
        queue.push(2);
        queue.drain_with(|c| out.push(c));
        assert_eq!(out, [1, 2]);
        queue.drain_with(|c| out.push(c));
        assert_eq!(out, [1, 2]);
    }
}
