//! Virtual time.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use super::executor;
use crate::rt::Elapsed;

/// Pending timers, by the virtual time they fire at.
#[derive(Default)]
pub(crate) struct Timers {
    heap: BinaryHeap<Reverse<(Duration, u64)>>,
    wakers: HashMap<u64, Waker>,
    next_id: u64,
}

impl Timers {
    /// Registers a timer, or updates the waker of `id`.
    fn register(&mut self, id: Option<u64>, at: Duration, waker: &Waker) -> u64 {
        let id = id.unwrap_or_else(|| {
            let id = self.next_id;
            self.next_id += 1;
            self.heap.push(Reverse((at, id)));
            id
        });
        self.wakers.insert(id, waker.clone());
        id
    }

    fn cancel(&mut self, id: u64) {
        self.wakers.remove(&id);
    }

    /// The earliest deadline of a live timer.
    pub(crate) fn next_deadline(&mut self) -> Option<Duration> {
        while let Some(Reverse((at, id))) = self.heap.peek().copied() {
            if self.wakers.contains_key(&id) {
                return Some(at);
            }
            self.heap.pop();
        }
        None
    }

    /// Removes and returns the wakers of every timer due by `now`.
    pub(crate) fn take_due(&mut self, now: Duration) -> Vec<Waker> {
        let mut due = Vec::new();
        while let Some(Reverse((at, id))) = self.heap.peek().copied() {
            if at > now {
                break;
            }
            self.heap.pop();
            if let Some(waker) = self.wakers.remove(&id) {
                due.push(waker);
            }
        }
        due
    }
}

/// The current virtual time.
pub fn now() -> Instant {
    executor::with(|sim| sim.now())
}

/// A future that is ready at a virtual instant.
#[derive(Debug)]
pub(crate) struct Sleep {
    deadline: Instant,
    id: Option<u64>,
}

impl Sleep {
    pub(crate) fn until(deadline: Instant) -> Self {
        Sleep { deadline, id: None }
    }
}

impl Future for Sleep {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        executor::with(|sim| {
            if sim.now() >= self.deadline {
                if let Some(id) = self.id.take() {
                    sim.timers.borrow_mut().cancel(id);
                }
                return Poll::Ready(());
            }
            let at = self.deadline.saturating_duration_since(sim.start);
            let id = sim.timers.borrow_mut().register(self.id, at, cx.waker());
            self.id = Some(id);
            Poll::Pending
        })
    }
}

impl Drop for Sleep {
    fn drop(&mut self) {
        if let Some(id) = self.id.take() {
            // The simulation may already be gone when a timer outlives it.
            let _ = executor::try_with(|sim| sim.timers.borrow_mut().cancel(id));
        }
    }
}

/// Waits for `duration` of virtual time.
pub async fn sleep(duration: Duration) {
    sleep_until(now() + duration).await;
}

/// Waits until the virtual instant `deadline`.
pub async fn sleep_until(deadline: Instant) {
    Sleep::until(deadline).await;
}

/// Runs `future` for at most `duration` of virtual time.
pub async fn timeout<F: Future>(duration: Duration, future: F) -> Result<F::Output, Elapsed> {
    timeout_at(now() + duration, future).await
}

/// Runs `future` until the virtual instant `deadline` at most.
pub async fn timeout_at<F: Future>(deadline: Instant, future: F) -> Result<F::Output, Elapsed> {
    let mut future = std::pin::pin!(future);
    let mut sleep = std::pin::pin!(Sleep::until(deadline));
    std::future::poll_fn(|cx| {
        if let Poll::Ready(output) = future.as_mut().poll(cx) {
            return Poll::Ready(Ok(output));
        }
        if sleep.as_mut().poll(cx).is_ready() {
            return Poll::Ready(Err(Elapsed));
        }
        Poll::Pending
    })
    .await
}
