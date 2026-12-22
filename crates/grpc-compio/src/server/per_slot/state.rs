//! What the slots of a [`PerSlotServer`](super::PerSlotServer) share: their
//! bind results, how they ended, and the shutdown signal.

use std::future::poll_fn;
use std::io;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Poll, Waker};
use std::time::Duration;

use crate::transport::Error;

/// A slot's bind result (or why it stopped before binding), handed to the
/// task waiting in [`PerSlot::start`](crate::server::PerSlot::start) on
/// another thread or slot.
#[derive(Debug, Default)]
pub(super) struct Bound(Mutex<(Option<BindResult>, Option<Waker>)>);

/// The address a slot bound, or why it stopped.
type BindResult = Result<SocketAddr, Error>;

impl Bound {
    pub(super) fn set(&self, result: Result<SocketAddr, Error>) {
        let mut guard = self.0.lock().unwrap_or_else(|e| e.into_inner());
        guard.0 = Some(result);
        // coverage: unreachable (race: the bind result arrives before or after a waiter registers)
        if let Some(waker) = guard.1.take() {
            waker.wake();
        }
    }

    pub(super) async fn wait(&self) -> Result<SocketAddr, Error> {
        poll_fn(|cx| {
            let mut guard = self.0.lock().unwrap_or_else(|e| e.into_inner());
            match guard.0.take() {
                Some(result) => Poll::Ready(result),
                None => {
                    guard.1 = Some(crate::rt::remote_waker(cx.waker()));
                    Poll::Pending
                }
            }
        })
        .await
    }
}

/// How many slots still run, and the first error a slot ended with.
#[derive(Debug)]
pub(super) struct Finished(Mutex<FinishedState>);

#[derive(Debug)]
struct FinishedState {
    running: usize,
    error: Option<Error>,
    waiters: Vec<Waker>,
}

impl Finished {
    pub(super) fn new(slots: usize) -> Self {
        Finished(Mutex::new(FinishedState {
            running: slots,
            error: None,
            waiters: Vec::new(),
        }))
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, FinishedState> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Counts `slots` that never started as stopped.
    pub(super) fn abandon(&self, slots: usize) {
        let waiters = {
            let mut state = self.lock();
            state.running -= slots;
            if state.running > 0 {
                return;
            }
            std::mem::take(&mut state.waiters)
        };
        for waker in waiters {
            waker.wake();
        }
    }

    pub(super) fn poll_done(&self, cx: &mut std::task::Context<'_>) -> Poll<()> {
        let mut state = self.lock();
        if state.running == 0 {
            Poll::Ready(())
        } else {
            state.waiters.push(crate::rt::remote_waker(cx.waker()));
            Poll::Pending
        }
    }

    pub(super) fn take_result(&self) -> Result<(), Error> {
        match self.lock().error.take() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    }
}

/// Records how one slot ended. Dropped without a result, as when the slot
/// panics, it records that.
#[derive(Debug)]
pub(super) struct Done(Option<Arc<Finished>>);

impl Done {
    pub(super) fn new(finished: &Arc<Finished>) -> Self {
        Done(Some(finished.clone()))
    }

    pub(super) fn record(mut self, result: Result<(), Error>) {
        if let Some(finished) = self.0.take() {
            finished.finish(result);
        } // coverage: unreachable (a `Done` is always built holding its value)
    }
}

impl Drop for Done {
    fn drop(&mut self) {
        if let Some(finished) = self.0.take() {
            finished.finish(Err(Error::Io(io::Error::other("a server slot panicked"))));
        }
    }
}

impl Finished {
    /// Counts one slot as stopped with `result`.
    pub(super) fn finish(&self, result: Result<(), Error>) {
        let waiters = {
            let mut state = self.lock();
            if let Err(error) = result
                && state.error.is_none()
            {
                state.error = Some(error);
            }
            state.running -= 1;
            if state.running > 0 {
                return;
            }
            std::mem::take(&mut state.waiters)
        };
        for waker in waiters {
            waker.wake();
        }
    }
}

/// A shutdown signal shared by every slot's thread.
#[derive(Debug, Default)]
pub(super) struct Shutdown {
    fired: AtomicBool,
    /// The grace this shutdown gives, overriding the slots' own; set
    /// before `fired`.
    grace: Mutex<Option<Duration>>,
    waiters: Mutex<Vec<Waker>>,
}

impl Shutdown {
    pub(super) fn fire(&self, grace: Option<Duration>) {
        {
            // Under the lock: of two shutdowns at once, one counts.
            let mut guard = self.grace.lock().unwrap_or_else(|e| e.into_inner());
            if self.fired.load(Ordering::Acquire) {
                return;
            }
            *guard = grace;
            self.fired.store(true, Ordering::Release);
        }
        let waiters = std::mem::take(&mut *self.waiters.lock().unwrap_or_else(|e| e.into_inner()));
        for waker in waiters {
            waker.wake();
        }
    }

    /// Completes once fired, with the grace it overrides the slots' with.
    pub(super) async fn wait(self: Arc<Self>) -> Option<Duration> {
        poll_fn(|cx| {
            if self.fired.load(Ordering::Acquire) {
                return Poll::Ready(());
            }
            self.waiters
                .lock()
                .unwrap_or_else(|e| e.into_inner()) // coverage: unreachable (nothing panics while holding this lock)
                .push(crate::rt::remote_waker(cx.waker()));
            // Check again: `fire` may have run between the load and the push.
            if self.fired.load(Ordering::Acquire) {
                Poll::Ready(()) // coverage: unreachable (race: `fire` runs between the load and the push)
            } else {
                Poll::Pending
            }
        })
        .await;
        *self.grace.lock().unwrap_or_else(|e| e.into_inner())
    }
}

/// Attaches the steering program once every slot's router has steering on:
/// with a slot issuing random connection IDs, the program could send that
/// slot's datagrams elsewhere.
#[cfg(feature = "http3")]
#[derive(Debug)]
pub(super) struct SteeringVotes {
    // Counted across the slots, once each at start.
    votes: std::sync::atomic::AtomicUsize,
    slots: usize,
    /// A duplicate of one of the group's sockets: any socket of a
    /// reuseport group attaches the program for the whole group.
    socket: std::net::UdpSocket,
}

#[cfg(feature = "http3")]
impl SteeringVotes {
    /// Votes for `slots` slots, attaching through `socket`, a duplicate of
    /// one of the group's sockets.
    pub(super) fn new(slots: usize, socket: std::net::UdpSocket) -> Self {
        SteeringVotes {
            votes: std::sync::atomic::AtomicUsize::new(0),
            slots,
            socket,
        }
    }

    /// Counts one slot's vote; the last one attaches the program.
    pub(super) fn vote(&self) {
        if self.votes.fetch_add(1, Ordering::AcqRel) + 1 == self.slots {
            crate::transport::http3::reuseport::steer(&self.socket);
        }
    }
}
