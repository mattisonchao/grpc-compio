//! Cancelling an outgoing call from anywhere.

#[allow(clippy::wildcard_imports)]
use super::*;

#[derive(Debug, Default)]
pub(super) struct CancelState {
    fired: AtomicBool,
    waiter: Mutex<Option<Waker>>,
}

impl CancelState {
    fn waiter(&self) -> std::sync::MutexGuard<'_, Option<Waker>> {
        self.waiter.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl CancellationHandle {
    /// Aborts the call: unless it already ended normally, its stream is
    /// reset with `RST_STREAM`. Takes `self` so a handle fires at most once.
    pub fn cancel(self) {
        self.shared.fired.store(true, Ordering::Release);
        let parked = self.shared.waiter().take();
        if let Some(waker) = parked {
            waker.wake();
        }
    }

    /// `true` once any clone of this handle has been cancelled.
    #[cfg(any(feature = "client", test))]
    pub(crate) fn is_cancelled(&self) -> bool {
        self.shared.fired.load(Ordering::Acquire)
    }

    /// Completes when the handle is cancelled.
    #[cfg(any(feature = "client", test))]
    pub(crate) fn cancelled(&self) -> impl Future<Output = ()> + '_ {
        std::future::poll_fn(move |cx| {
            if self.is_cancelled() {
                return Poll::Ready(());
            }
            self.shared.waiter().replace(cx.waker().clone());
            // `cancel` may have fired after the first check but before the
            // waker was stored, in which case nobody will wake us.
            if self.is_cancelled() {
                Poll::Ready(()) // coverage: unreachable (a race between two atomic checks)
            } else {
                Poll::Pending
            }
        })
    }
}
