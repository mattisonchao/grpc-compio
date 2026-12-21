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

#[test]
fn drains_in_order_and_wakes_once_per_poll() {
    let count = Arc::new(Count(AtomicUsize::new(0)));
    let waker = Waker::from(count.clone());
    let mut cx = Context::from_waker(&waker);
    let commands = Commands::new();
    let sender = commands.sender();
    let mut out = Vec::new();
    assert!(commands.poll_drain(&mut cx, &mut out).is_pending());
    sender.send(1);
    sender.clone().send(2);
    sender.send(3);
    // One wake for the three.
    assert_eq!(count.0.load(Ordering::Relaxed), 1);
    assert!(commands.poll_drain(&mut cx, &mut out).is_ready());
    assert_eq!(out, [1, 2, 3]);
    assert!(commands.poll_drain(&mut cx, &mut out).is_pending());
    // Sending after the owner is gone is harmless.
    drop(commands);
    sender.send(4);
}

/// A queue prints how many commands wait in it.
#[test]
fn queues_print_what_waits() {
    let commands = Commands::new();
    let sender = commands.sender();
    sender.send(1);
    assert_eq!(format!("{commands:?}"), "Commands { queued: 1 }");
    assert_eq!(format!("{sender:?}"), "CommandSender");
}
