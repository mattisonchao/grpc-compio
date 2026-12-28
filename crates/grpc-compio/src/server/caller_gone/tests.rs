use std::pin::pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Poll, Wake, Waker};

use super::*;

/// Counts its wakes.
#[derive(Default)]
struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn every_waiter_wakes_once_as_the_caller_goes() {
    let caller = CallerGone::default();
    let clone = caller.clone();
    let (a, b) = (Arc::new(Count::default()), Arc::new(Count::default()));
    let (wa, wb) = (Waker::from(a.clone()), Waker::from(b.clone()));
    let mut first = pin!(caller.gone());
    let mut second = pin!(clone.gone());
    assert!(!caller.is_gone());
    assert!(
        first
            .as_mut()
            .poll(&mut Context::from_waker(&wa))
            .is_pending()
    );
    // Polled again by the same task: one waker kept.
    assert!(
        first
            .as_mut()
            .poll(&mut Context::from_waker(&wa))
            .is_pending()
    );
    assert!(
        second
            .as_mut()
            .poll(&mut Context::from_waker(&wb))
            .is_pending()
    );
    caller.fire();
    assert_eq!(a.0.load(Ordering::SeqCst), 1);
    assert_eq!(b.0.load(Ordering::SeqCst), 1);
    assert!(clone.is_gone());
    let mut cx = Context::from_waker(&wa);
    assert_eq!(first.as_mut().poll(&mut cx), Poll::Ready(()));
    assert_eq!(second.as_mut().poll(&mut cx), Poll::Ready(()));
}

/// A task on another thread's runtime waits for the token: the slot's
/// thread wakes it through that runtime's wake gate, and it ends.
#[test]
fn a_waiter_on_another_runtime_wakes_as_the_caller_goes() {
    let caller = CallerGone::default();
    let waiting = {
        let caller = caller.clone();
        std::thread::spawn(move || crate::rt::block_on(async move { caller.gone().await }))
    };
    // The caller goes once the other runtime's task waits.
    while caller.waiters().is_empty() {
        std::thread::yield_now();
    }
    let waiter = caller.waiters()[0].remote.clone();
    assert!(
        !waiter.will_wake(&caller.waiters()[0].task),
        "a waker of that runtime's gate"
    );
    caller.fire();
    waiting.join().expect("the waiting task ended");
}
