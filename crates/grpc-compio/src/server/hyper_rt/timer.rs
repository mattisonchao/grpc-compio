//! hyper's timer over `rt`, so that the simulator controls hyper's time as
//! it does ours.
//!
//! hyper wants its sleeps `Send + Sync`, and `rt`'s timers belong to their
//! slot. So each sleep's `rt` timer runs in a small task on the slot that
//! asked for it, and the sleep hyper holds only shares a little state with
//! that task: when it fired, the deadline, and who waits.

use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use crate::rt;

/// hyper's [`Timer`](hyper::rt::Timer), on `rt`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct RtTimer;

impl hyper::rt::Timer for RtTimer {
    fn sleep(&self, duration: Duration) -> Pin<Box<dyn hyper::rt::Sleep>> {
        self.sleep_until(crate::util::later(rt::now(), duration))
    }

    fn sleep_until(&self, deadline: Instant) -> Pin<Box<dyn hyper::rt::Sleep>> {
        Box::pin(RtSleep::new(deadline))
    }

    fn now(&self) -> Instant {
        rt::now()
    }

    fn reset(&self, sleep: &mut Pin<Box<dyn hyper::rt::Sleep>>, new_deadline: Instant) {
        match sleep.as_mut().downcast_mut_pin::<RtSleep>() {
            Some(ours) => ours.reset(new_deadline),
            // coverage: unreachable (hyper resets only the sleeps this timer made)
            None => *sleep = self.sleep_until(new_deadline),
        }
    }
}

/// What a sleep and its timer task share.
#[derive(Debug)]
struct Shared {
    deadline: Instant,
    fired: bool,
    /// The sleep is gone: the task ends.
    dropped: bool,
    /// Whoever polls the sleep.
    sleeper: Option<Waker>,
    /// The timer task, to re-arm or end.
    task: Option<Waker>,
}

/// Shared between the sleep and its task, which may sit on different
/// threads as far as hyper's bounds go (both stay on the slot in fact):
/// hence a lock, held only for a few field updates.
#[derive(Debug, Clone)]
struct Handle(Arc<Mutex<Shared>>);

impl Handle {
    fn lock(&self) -> MutexGuard<'_, Shared> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// One of hyper's sleeps.
#[derive(Debug)]
struct RtSleep(Handle);

impl RtSleep {
    fn new(deadline: Instant) -> Self {
        let handle = Handle(Arc::new(Mutex::new(Shared {
            deadline,
            fired: false,
            dropped: false,
            sleeper: None,
            task: None,
        })));
        rt::spawn(timing(handle.clone())).detach();
        RtSleep(handle)
    }

    /// Fires at `deadline` instead, even if it fired already.
    fn reset(self: Pin<&mut Self>, deadline: Instant) {
        let mut shared = self.0.lock();
        shared.deadline = deadline;
        shared.fired = false;
        if let Some(task) = shared.task.take() {
            task.wake();
        }
    }
}

impl hyper::rt::Sleep for RtSleep {}

impl Future for RtSleep {
    type Output = ();

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        let mut shared = self.0.lock();
        if shared.fired {
            return Poll::Ready(());
        }
        shared.sleeper = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl Drop for RtSleep {
    fn drop(&mut self) {
        let mut shared = self.0.lock();
        shared.dropped = true;
        if let Some(task) = shared.task.take() {
            task.wake();
        }
    }
}

/// An `rt` timer, armed for a deadline.
type Armed = Pin<Box<dyn Future<Output = ()>>>;

/// The task behind a sleep: waits for its deadline on `rt`, fires it, and
/// waits again after a reset, until the sleep is dropped.
async fn timing(handle: Handle) {
    #[cfg(compio_sim)]
    let _live = Live::new();
    let mut armed: Option<(Instant, Armed)> = None;
    std::future::poll_fn(|cx| {
        loop {
            let deadline = {
                let mut shared = handle.lock();
                if shared.dropped {
                    return Poll::Ready(());
                }
                shared.task = Some(cx.waker().clone());
                if shared.fired {
                    return Poll::Pending;
                }
                shared.deadline
            };
            let timer = match &mut armed {
                Some((at, timer)) if *at == deadline => timer,
                _ => {
                    &mut armed
                        .insert((deadline, Box::pin(rt::sleep_until(deadline))))
                        .1
                }
            };
            if timer.as_mut().poll(cx).is_pending() {
                return Poll::Pending;
            }
            armed = None;
            let mut shared = handle.lock();
            // A reset while the timer ran: wait for the new deadline.
            if shared.deadline != deadline {
                // coverage: unreachable (race: only a reset from another thread lands between the timer firing and this check; hyper's sleeps stay on their slot)
                continue;
            }
            shared.fired = true;
            if let Some(sleeper) = shared.sleeper.take() {
                sleeper.wake();
            }
        }
    })
    .await;
}

#[cfg(compio_sim)]
thread_local! {
    /// The timer tasks alive in the simulation on this thread.
    static LIVE: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

/// Counts a timer task while it lives.
#[cfg(compio_sim)]
struct Live;

#[cfg(compio_sim)]
impl Live {
    fn new() -> Self {
        LIVE.with(|live| live.set(live.get() + 1));
        Live
    }
}

#[cfg(compio_sim)]
impl Drop for Live {
    fn drop(&mut self) {
        LIVE.with(|live| live.set(live.get() - 1));
    }
}

/// How many of hyper's timer tasks are alive on this thread's simulation:
/// one per sleep hyper holds, so none once its connections are gone.
#[cfg(compio_sim)]
pub fn live_timers() -> usize {
    LIVE.with(std::cell::Cell::get)
}
#[cfg(test)]
mod tests;
