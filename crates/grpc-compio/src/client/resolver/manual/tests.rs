use std::pin::pin;
use std::task::{Context, Poll, Waker};

use super::*;

/// Polls the resolver's `next` once.
fn poll_next(resolver: &mut ManualResolver) -> Poll<Result<Vec<SocketAddr>, std::io::Error>> {
    let mut next = pin!(Resolver::next(resolver));
    next.as_mut().poll(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn a_manual_resolver_hands_over_the_latest_push() {
    let pusher = ManualResolver::new();
    let mut resolver = pusher.clone();
    // Nothing pushed yet: the channel waits.
    assert!(poll_next(&mut resolver).is_pending());
    let a: SocketAddr = "10.0.0.1:1".parse().unwrap();
    let b: SocketAddr = "10.0.0.2:1".parse().unwrap();
    // Only the latest push counts, and it wakes the waiting channel.
    pusher.update([a]);
    pusher.update([a, b]);
    match poll_next(&mut resolver) {
        Poll::Ready(Ok(addresses)) => assert_eq!(addresses, [a, b]),
        other => panic!("expected the addresses, got {other:?}"),
    }
    assert!(poll_next(&mut resolver).is_pending());
    pusher.fail("no such host");
    match poll_next(&mut resolver) {
        Poll::Ready(Err(e)) => assert_eq!(e.to_string(), "no such host"),
        other => panic!("expected the error, got {other:?}"),
    }
}

#[test]
fn a_manual_resolver_counts_resolve_now_and_shows_its_state() {
    let pusher = ManualResolver::new();
    let mut resolver = pusher.clone();
    assert_eq!(pusher.resolve_now_count(), 0);
    Resolver::resolve_now(&mut resolver);
    Resolver::resolve_now(&mut resolver);
    assert_eq!(pusher.resolve_now_count(), 2);
    pusher.update(["10.0.0.1:1".parse().unwrap()]);
    let debug = format!("{pusher:?}");
    assert!(debug.starts_with("ManualResolver"), "{debug}");
    assert!(debug.contains("resolve_now: 2"), "{debug}");
}
