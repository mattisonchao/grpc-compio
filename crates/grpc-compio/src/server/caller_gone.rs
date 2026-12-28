//! What tells the handler of a shielded service that its caller is gone.

use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Poll, Waker};

use super::shutdown::Watch;

/// Tells a handler of a shielded service that its caller is gone: the
/// client reset the call, its connection broke, or the call's deadline
/// passed. The handler runs on regardless (see the `shielded()` option of
/// a generated server, and [`Service::is_shielded`]); this is how it learns
/// that nobody waits for its answer any more, so it stops wherever it waits
/// for something that may never come.
///
/// A handler finds it with [`Request::caller_gone`], or, serving [`Call`]s
/// itself, in the call's extensions. Only the calls of a shielded service
/// have one. Clones tell the same.
///
/// [`Service::is_shielded`]: super::Service::is_shielded
/// [`Request::caller_gone`]: crate::Request::caller_gone
/// [`Call`]: super::Call
///
/// ```rust
/// use grpc_compio::server::CallerGone;
///
/// async fn wait_for_the_lock(caller: Option<CallerGone>) {
///     let Some(caller) = caller else { return };
///     if caller.is_gone() {
///         return; // nobody waits for the answer: give up the wait
///     }
///     // `caller.gone().await` completes as the caller goes.
/// }
/// ```
#[derive(Clone, Debug, Default)]
pub struct CallerGone(Arc<Inner>);

// Atomics and a lock: the token lives in the request's extensions, which
// must be `Send` and `Sync`, so a handler may take it to another thread.
// It fires once per call, off the data path.
#[derive(Debug, Default)]
struct Inner {
    gone: AtomicBool,
    /// The tasks waiting in [`CallerGone::gone`], one each.
    waiters: Mutex<Vec<Waiter>>,
}

/// A task waiting for the token. It may run on another thread than the
/// slot that fires the token, so it is woken through its runtime's wake
/// gate ([`rt::remote_waker`](crate::rt::remote_waker)).
#[derive(Debug)]
struct Waiter {
    /// The task's own waker: a task polled again is not added twice.
    task: Waker,
    /// The one that wakes it from any thread.
    remote: Waker,
}

impl CallerGone {
    /// Whether the caller is gone.
    pub fn is_gone(&self) -> bool {
        self.0.gone.load(Ordering::Acquire)
    }

    /// Completes once the caller is gone (at once if it is already).
    pub fn gone(&self) -> impl Future<Output = ()> + '_ {
        std::future::poll_fn(move |cx| {
            // Checked under the lock: `fire` sets it and takes the waiters
            // under it, so no waiter is added too late.
            let mut waiters = self.waiters();
            if self.is_gone() {
                return Poll::Ready(());
            }
            let task = cx.waker();
            if !waiters.iter().any(|waiter| waiter.task.will_wake(task)) {
                waiters.push(Waiter {
                    task: task.clone(),
                    remote: crate::rt::remote_waker(task),
                });
            }
            Poll::Pending
        })
    }

    /// The caller went: every waiter wakes.
    pub(crate) fn fire(&self) {
        let waiters = {
            let mut waiters = self.waiters();
            self.0.gone.store(true, Ordering::Release);
            std::mem::take(&mut *waiters)
        };
        for waiter in waiters {
            waiter.remote.wake();
        }
    }

    fn waiters(&self) -> MutexGuard<'_, Vec<Waiter>> {
        self.0
            .waiters
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// What a call of a shielded service carries: the token its handler gets,
/// and its mark on the slot, which keeps the slot serving until the handler
/// ends (see [`CallStop::shield`](super::stop::CallStop::shield)).
pub(crate) struct Shield {
    pub(crate) caller: CallerGone,
    _held: Watch,
}

impl Shield {
    pub(crate) fn new(held: Watch) -> Self {
        Shield {
            caller: CallerGone::default(),
            _held: held,
        }
    }
}

#[cfg(test)]
mod tests;
