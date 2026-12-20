//! A core-local command queue: how other tasks talk to an owner.
//!
//! Senders push without waiting; the owner's driver drains everything
//! queued on each wakeup. Pushing wakes the driver at most once until it
//! next polls. Nothing here is `Send`.

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::fmt;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

struct Queue<T> {
    items: RefCell<VecDeque<T>>,
    waker: Cell<Option<Waker>>,
}

/// The owner's end.
pub(crate) struct Commands<T>(Rc<Queue<T>>);

/// Another task's end.
pub(crate) struct CommandSender<T>(Rc<Queue<T>>);

impl<T> Clone for CommandSender<T> {
    fn clone(&self) -> Self {
        CommandSender(self.0.clone())
    }
}

impl<T> fmt::Debug for Commands<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Commands")
            .field("queued", &self.0.items.borrow().len())
            .finish()
    }
}

impl<T> fmt::Debug for CommandSender<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CommandSender")
    }
}

impl<T> Commands<T> {
    pub(crate) fn new() -> Self {
        Commands(Rc::new(Queue {
            items: RefCell::new(VecDeque::new()),
            waker: Cell::new(None),
        }))
    }

    pub(crate) fn sender(&self) -> CommandSender<T> {
        CommandSender(self.0.clone())
    }

    /// Takes every queued command, in order, into `into`. With none queued
    /// it arranges for `cx` to be woken by the next one and returns
    /// `Pending`.
    pub(crate) fn poll_drain(&self, cx: &mut Context<'_>, into: &mut Vec<T>) -> Poll<()> {
        let mut items = self.0.items.borrow_mut();
        if items.is_empty() {
            drop(items);
            self.0.waker.set(Some(cx.waker().clone()));
            return Poll::Pending;
        }
        into.extend(items.drain(..));
        Poll::Ready(())
    }
}

impl<T> CommandSender<T> {
    /// Queues `command` and wakes the owner.
    pub(crate) fn send(&self, command: T) {
        self.0.items.borrow_mut().push_back(command);
        if let Some(waker) = self.0.waker.take() {
            waker.wake();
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

    #[test]
    fn drains_in_order_and_wakes_once_per_poll() {
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let waker = Waker::from(count.clone());
        let mut cx = Context::from_waker(&waker);
        let commands = Commands::new();
        let sender = commands.sender();
        let mut out = Vec::new();
        assert!(commands.poll_drain(&mut cx, &mut out).is_pending());
        sender.send(1);
        sender.clone().send(2);
        sender.send(3);
        // One wake for the three.
        assert_eq!(count.0.load(Ordering::Relaxed), 1);
        assert!(commands.poll_drain(&mut cx, &mut out).is_ready());
        assert_eq!(out, [1, 2, 3]);
        assert!(commands.poll_drain(&mut cx, &mut out).is_pending());
        // Sending after the owner is gone is harmless.
        drop(commands);
        sender.send(4);
    }

    /// A queue prints how many commands wait in it.
    #[test]
    fn queues_print_what_waits() {
        let commands = Commands::new();
        let sender = commands.sender();
        sender.send(1);
        assert_eq!(format!("{commands:?}"), "Commands { queued: 1 }");
        assert_eq!(format!("{sender:?}"), "CommandSender");
    }
}
