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
fn drains_in_order_and_wakes_on_push() {
    let queue = Queue::default();
    let count = Arc::new(Count(AtomicUsize::new(0)));
    let waker = Waker::from(count.clone());
    let mut cx = Context::from_waker(&waker);
    let mut out = Vec::new();
    assert!(queue.poll_drain(&mut cx, &mut out).is_pending());
    queue.push(1);
    queue.push(2);
    assert_eq!(count.0.load(Ordering::SeqCst), 1, "woken once");
    assert!(queue.poll_drain(&mut cx, &mut out).is_ready());
    assert_eq!(out, [1, 2]);
    assert!(queue.poll_drain(&mut cx, &mut out).is_pending());
}

#[test]
fn drains_without_waiting() {
    let queue = Queue::default();
    let mut out = Vec::new();
    queue.drain_with(|c| out.push(c));
    assert!(out.is_empty());
    queue.push(1);
    queue.push(2);
    queue.drain_with(|c| out.push(c));
    assert_eq!(out, [1, 2]);
    queue.drain_with(|c| out.push(c));
    assert_eq!(out, [1, 2]);
}
