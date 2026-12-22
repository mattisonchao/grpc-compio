//! [`Post`]: the bounded queue behind one slot's mailbox.
//!
//! Senders on any thread wait their turn for room: a message taken out makes
//! room for the first who waits, and nobody passes those already waiting.
//! Closed, it hands every message still outside back to its sender.

use std::collections::VecDeque;
use std::fmt;
use std::sync::{Mutex, MutexGuard};
use std::task::{Context, Poll, Waker};

use crate::rt::{self, RemoteWaker};

/// How many messages a mailbox holds.
pub(super) const CAPACITY: usize = 1024;

pub(super) struct Post<T> {
    /// The slot's name.
    pub(super) name: String,
    state: Mutex<State<T>>,
}

struct State<T> {
    queue: VecDeque<T>,
    closed: bool,
    /// The slot's loop, waiting for a message.
    receiver: Option<RemoteWaker>,
    /// Who waits for room, in order.
    waiting: VecDeque<Waiting>,
    next: u64,
}

struct Waiting {
    key: u64,
    waker: Waker,
    /// Room is kept for it.
    granted: bool,
    from: String,
}

impl<T> State<T> {
    /// Whether a message may come in now, past nobody who waits.
    fn has_room(&self) -> bool {
        self.queue.len() + self.waiting.len() < CAPACITY
    }

    /// Keeps room for as many of those waiting as there is; their wakers.
    fn grant(&mut self) -> Vec<Waker> {
        let mut room = CAPACITY.saturating_sub(self.queue.len());
        let mut wakers = Vec::new();
        for waiting in &mut self.waiting {
            if room == 0 {
                break;
            }
            room -= 1;
            if !waiting.granted {
                waiting.granted = true;
                wakers.push(waiting.waker.clone());
            }
        }
        wakers
    }
}

/// Why a message didn't go in.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Refused {
    Full,
    Closed,
}

impl<T> Post<T> {
    pub(super) fn new(name: String) -> Self {
        Post {
            name,
            state: Mutex::new(State {
                queue: VecDeque::new(),
                closed: false,
                receiver: None,
                waiting: VecDeque::new(),
                next: 0,
            }),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State<T>> {
        // No message is dropped or run under the lock: nothing panics.
        self.state.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Puts `message` in if there is room and nobody waits for it.
    pub(super) fn try_send(&self, message: T) -> Result<(), (T, Refused)> {
        let mut state = self.lock();
        if state.closed {
            return Err((message, Refused::Closed));
        }
        if !state.has_room() {
            return Err((message, Refused::Full));
        }
        state.queue.push_back(message);
        let receiver = state.receiver.as_ref().map(|w| w.waker().clone());
        drop(state);
        rt::wake_all(receiver);
        Ok(())
    }

    /// Puts `message` in once there is room; back in `message` if closed
    /// first. `ticket` holds the sender's place between polls.
    pub(super) fn poll_send(
        &self,
        ticket: &mut Ticket<'_, T>,
        message: &mut Option<T>,
        from: Option<&str>,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), Refused>> {
        let mut state = self.lock();
        if state.closed {
            return Poll::Ready(Err(Refused::Closed));
        }
        let at = ticket
            .key
            .and_then(|key| state.waiting.iter().position(|w| w.key == key));
        let goes = match at {
            Some(at) => state.waiting[at].granted,
            None => state.has_room(),
        };
        if goes {
            if let Some(at) = at {
                state.waiting.remove(at);
                ticket.key = None;
            }
            state.queue.extend(message.take());
            let receiver = state.receiver.as_ref().map(|w| w.waker().clone());
            drop(state);
            rt::wake_all(receiver);
            return Poll::Ready(Ok(()));
        }
        let waker = rt::remote_waker(cx.waker());
        match at {
            Some(at) => state.waiting[at].waker = waker,
            None => {
                let key = state.next;
                state.next += 1;
                state.waiting.push_back(Waiting {
                    key,
                    waker,
                    granted: false,
                    from: from.unwrap_or("outside the slots").to_owned(),
                });
                ticket.key = Some(key);
            }
        }
        Poll::Pending
    }

    /// The next message; `None` once closed and empty.
    pub(super) fn poll_receive(&self, cx: &mut Context<'_>) -> Poll<Option<T>> {
        let mut state = self.lock();
        if let Some(message) = state.queue.pop_front() {
            let wakers = state.grant();
            drop(state);
            rt::wake_all(wakers);
            return Poll::Ready(Some(message));
        }
        if state.closed {
            return Poll::Ready(None);
        }
        RemoteWaker::store(&mut state.receiver, cx.waker());
        Poll::Pending
    }

    /// Who waits for room: how many, and the first.
    pub(super) fn waiting(&self) -> Option<(usize, String)> {
        let state = self.lock();
        let first = state.waiting.front()?;
        Some((state.waiting.len(), first.from.clone()))
    }
}

/// Closing a [`Post`], whatever its message type.
pub(super) trait Close: Send + Sync {
    /// Takes no more messages; `discard` drops those inside too, which the
    /// slot otherwise still handles.
    fn close(&self, discard: bool);
}

impl<T: Send> Close for Post<T> {
    fn close(&self, discard: bool) {
        let mut state = self.lock();
        state.closed = true;
        let mut wakers: Vec<Waker> = state.waiting.drain(..).map(|w| w.waker).collect();
        wakers.extend(state.receiver.take().map(|w| w.waker().clone()));
        let dropped = if discard {
            std::mem::take(&mut state.queue)
        } else {
            VecDeque::new()
        };
        drop(state);
        rt::wake_all(wakers);
        // Outside the lock: a message's drop may run anything.
        drop(dropped);
    }
}

/// A sender's place among those waiting; dropped, it leaves, and room kept
/// for it goes to the next.
pub(super) struct Ticket<'a, T> {
    post: &'a Post<T>,
    key: Option<u64>,
}

impl<'a, T> Ticket<'a, T> {
    pub(super) fn new(post: &'a Post<T>) -> Self {
        Ticket { post, key: None }
    }
}

impl<T> Drop for Ticket<'_, T> {
    fn drop(&mut self) {
        let Some(key) = self.key else {
            return;
        };
        let mut state = self.post.lock();
        state.waiting.retain(|w| w.key != key);
        let wakers = state.grant();
        drop(state);
        rt::wake_all(wakers);
    }
}

impl<T> fmt::Debug for Post<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.lock();
        f.debug_struct("Post")
            .field("slot", &self.name)
            .field("messages", &state.queue.len())
            .field("waiting", &state.waiting.len())
            .field("closed", &state.closed)
            .finish()
    }
}

#[cfg(test)]
mod tests;
