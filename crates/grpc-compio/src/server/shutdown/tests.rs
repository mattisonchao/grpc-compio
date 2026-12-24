use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::Wake;

use super::*;

struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::Relaxed);
    }
}

fn counter() -> (Arc<Count>, Waker) {
    let count = Arc::new(Count(AtomicUsize::new(0)));
    let waker = Waker::from(count.clone());
    (count, waker)
}

#[test]
fn fire_wakes_every_watch_once() {
    let shutdown = Shutdown::default();
    let (count, waker) = counter();
    let mut cx = Context::from_waker(&waker);
    let watches: Vec<_> = (0..3).map(|_| shutdown.watch()).collect();
    for watch in &watches {
        assert!(watch.poll_fired(&mut cx).is_pending());
        // Polling again keeps one waker.
        assert!(watch.poll_fired(&mut cx).is_pending());
    }
    shutdown.fire();
    assert_eq!(count.0.load(Ordering::Relaxed), 3);
    for watch in &watches {
        assert!(watch.poll_fired(&mut cx).is_ready());
    }
    // A watch made after the shutdown sees it too.
    assert!(shutdown.watch().poll_fired(&mut cx).is_ready());
}

#[test]
fn drained_waits_for_every_watch() {
    let shutdown = Shutdown::default();
    let (count, waker) = counter();
    let mut cx = Context::from_waker(&waker);
    let a = shutdown.watch();
    let b = shutdown.watch();
    let mut drained = std::pin::pin!(shutdown.drained());
    assert!(drained.as_mut().poll(&mut cx).is_pending());
    drop(a);
    assert_eq!(count.0.load(Ordering::Relaxed), 0);
    // Slots are reused.
    let c = shutdown.watch();
    assert_eq!(c.slot, 0);
    drop(b);
    drop(c);
    assert_eq!(count.0.load(Ordering::Relaxed), 1);
    assert!(drained.as_mut().poll(&mut cx).is_ready());
}

/// A shutdown prints whether it fired and how many watch it.
#[test]
fn shutdowns_print_their_state() {
    let shutdown = Shutdown::default();
    let watch = shutdown.watch();
    assert_eq!(
        format!("{shutdown:?}"),
        "Shutdown { fired: false, watches: 1 }"
    );
    shutdown.fire();
    assert_eq!(format!("{watch:?}"), "Watch { fired: true }");
}
