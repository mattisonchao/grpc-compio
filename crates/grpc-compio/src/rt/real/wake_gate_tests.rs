use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Wake, Waker};

use super::*;

/// Counts its wakes.
#[derive(Default)]
struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

fn counting() -> (Arc<Count>, Waker) {
    let count = Arc::new(Count::default());
    (count.clone(), Waker::from(count))
}

#[test]
fn a_wake_after_the_gate_closed_is_dropped() {
    let (count, waker) = counting();
    let closer = open();
    let remote = remote_waker(&waker);
    remote.wake_by_ref();
    assert_eq!(count.0.load(Ordering::SeqCst), 1);
    drop(closer);
    remote.wake();
    assert_eq!(count.0.load(Ordering::SeqCst), 1, "woke a closed runtime");
}

#[test]
fn without_a_gate_the_waker_is_as_it_was() {
    let (_, waker) = counting();
    assert!(remote_waker(&waker).will_wake(&waker));
}

#[test]
fn a_remote_waker_is_kept_while_the_task_is_the_same() {
    let (_, first) = counting();
    let (_, second) = counting();
    let _closer = open();
    let mut slot = None;
    RemoteWaker::store(&mut slot, &first);
    let kept = slot.as_ref().unwrap().waker().clone();
    RemoteWaker::store(&mut slot, &first.clone());
    assert!(slot.as_ref().unwrap().waker().will_wake(&kept));
    RemoteWaker::store(&mut slot, &second);
    assert!(!slot.as_ref().unwrap().waker().will_wake(&kept));
    assert_eq!(format!("{:?}", slot.unwrap()), "RemoteWaker { .. }");
}

/// A `Drop` that has nothing to wake, while its thread panics, does nothing.
#[test]
#[cfg(feature = "server")]
fn waking_nobody_while_panicking_is_fine() {
    struct WakesNobody;
    impl Drop for WakesNobody {
        fn drop(&mut self) {
            assert!(std::thread::panicking());
            wake_all([]);
        }
    }
    let panics = std::panic::catch_unwind(|| {
        let _guard = WakesNobody;
        panic!("on purpose");
    });
    assert!(panics.is_err());
}
