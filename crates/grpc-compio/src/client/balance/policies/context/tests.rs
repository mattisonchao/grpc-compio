use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Wake;

use super::*;

struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn a_wake_reaches_the_registered_driver_once() {
    let waker = PolicyWaker::detached();
    let count = Arc::new(Count(AtomicUsize::new(0)));
    let driver = Waker::from(count.clone());
    let mut cx = Context::from_waker(&driver);
    assert!(!waker.poll_woken(&mut cx));
    let clone = BuildContext::new(1, waker.clone()).with_seed(2);
    clone.waker().wake();
    assert_eq!(count.0.load(Ordering::SeqCst), 1);
    assert!(waker.poll_woken(&mut cx));
    assert!(!waker.poll_woken(&mut cx), "taken");
    // A wake with no driver registered is kept for the next poll.
    let lone = PolicyWaker::detached();
    lone.wake();
    assert!(lone.poll_woken(&mut cx));
}
