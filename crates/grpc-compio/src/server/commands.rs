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
mod tests;
