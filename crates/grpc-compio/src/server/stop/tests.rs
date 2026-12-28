use std::task::{Context, Waker};

use super::*;

#[test]
fn the_shorter_grace_wins_and_cancel_reaches_every_call() {
    let stop = CallStop::default();
    assert_eq!(stop.grace(), None);
    stop.start(None);
    assert_eq!(stop.grace(), None);
    stop.start(Some(Duration::from_secs(5)));
    stop.start(Some(Duration::from_secs(2)));
    stop.start(Some(Duration::from_secs(3)));
    stop.start(None);
    assert_eq!(stop.grace(), Some(Duration::from_secs(2)));
    let mut cx = Context::from_waker(Waker::noop());
    let call = stop.watch();
    assert!(call.poll_fired(&mut cx).is_pending());
    stop.cancel();
    assert!(call.poll_fired(&mut cx).is_ready());
    assert!(stop.watch().poll_fired(&mut cx).is_ready());
}

#[test]
fn starting_fires_the_start_watches_now_and_later() {
    let stop = CallStop::default();
    let mut cx = Context::from_waker(Waker::noop());
    let stream = stop.watch_start();
    assert!(stream.poll_fired(&mut cx).is_pending());
    stop.start(None);
    assert!(stream.poll_fired(&mut cx).is_ready());
    assert!(stop.watch_start().poll_fired(&mut cx).is_ready());
    // Starting cancels nothing.
    assert!(stop.watch().poll_fired(&mut cx).is_pending());
}
