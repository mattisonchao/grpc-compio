//! Runs a runtime's woken tasks, and polls its driver between rounds, in a
//! way that keeps compio-driver 0.12 from marking the runtime idle.
//!
//! compio's `block_on` runs one round of the woken tasks, then polls the
//! driver: with a zero timeout when tasks were woken during the round, else
//! waiting for I/O. A task woken during a round is common on the request
//! path (a call's task wakes its connection's task, which already ran), so
//! most rounds end in the zero-timeout poll. That poll asks for a
//! completion, finds none, and compio-driver 0.12 then returns before it
//! marks the runtime awake again. So the next wake from the runtime's own
//! thread writes its eventfd, and the poll after reads it back: a `write`,
//! a `read` and an extra `io_uring_enter` for nothing.
//!
//! A poll made after the driver was notified asks for no completion: it
//! submits what the round queued, reaps what is there, and marks the
//! runtime awake. Notifying a runtime that is awake costs no syscall. So
//! [`TickWhileHot`] runs the rounds itself: after a round that left tasks
//! woken, it notifies the driver and polls it with a zero timeout, as
//! `block_on` would, so the I/O a round queued still reaches the kernel
//! before the next round. After [`MAX_ROUNDS`] it hands back to `block_on`.
//!
//! `block_on` wakes its own future through the same notification, which
//! those polls take. So the future gets a waker of its own, which notes the
//! wake: a wake taken by one of these polls is made again before handing
//! back, and `block_on` polls the future instead of waiting.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll, Wake, Waker};
use std::time::Duration;

/// The most rounds [`TickWhileHot`] runs per poll of its future.
pub(super) const MAX_ROUNDS: usize = 8;

/// `future`, run by `block_on` on `runtime`; each time it is polled, the
/// runtime's woken tasks run until none is left, for at most
/// [`MAX_ROUNDS`] rounds, with a driver poll after each round that left
/// tasks woken.
pub(super) struct TickWhileHot<'a, F> {
    runtime: &'a compio::runtime::Runtime,
    future: Pin<&'a mut F>,
    /// The waker `future` is polled with.
    waker: Waker,
    woken: Arc<Woken>,
}

/// Wakes `block_on`'s future: notes the wake, then notifies the driver.
struct Woken {
    woken: AtomicBool,
    driver: Waker,
}

impl Wake for Woken {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woken.store(true, Ordering::Release);
        self.driver.wake_by_ref();
    }
}

impl<'a, F: Future> TickWhileHot<'a, F> {
    pub(super) fn new(runtime: &'a compio::runtime::Runtime, future: Pin<&'a mut F>) -> Self {
        let woken = Arc::new(Woken {
            woken: AtomicBool::new(false),
            driver: runtime.waker(),
        });
        TickWhileHot {
            runtime,
            future,
            waker: Waker::from(woken.clone()),
            woken,
        }
    }
}

impl<F: Future> Future for TickWhileHot<'_, F> {
    type Output = F::Output;

    fn poll(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<F::Output> {
        let this = &mut *self;
        this.woken.woken.store(false, Ordering::Release);
        let output = this
            .future
            .as_mut()
            .poll(&mut Context::from_waker(&this.waker));
        if output.is_pending() {
            // `block_on` polls this future once per turn of its loop,
            // outside its own round and its own driver poll.
            for _ in 0..MAX_ROUNDS {
                if !this.runtime.run() {
                    break;
                }
                this.woken.driver.wake_by_ref();
                this.runtime.poll_with(Some(Duration::ZERO));
            }
            if this.woken.woken.load(Ordering::Acquire) {
                // Taken by a poll above: `block_on` must not wait.
                this.woken.driver.wake_by_ref();
            }
        }
        output
    }
}
