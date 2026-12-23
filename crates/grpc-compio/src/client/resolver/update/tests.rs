use std::pin::pin;
use std::task::{Context, Poll, Waker};

use super::*;
use crate::client::resolver::ManualResolver;

#[test]
fn with_registry_forwards_to_its_resolver_and_brings_the_registry() {
    let pusher = ManualResolver::new();
    // A plain resolver brings no registry.
    assert!(NameResolver::lb_registry(&pusher).is_none());
    let mut resolver = WithRegistry::new(pusher.clone(), Registry::default());
    assert!(resolver.lb_registry().is_some());
    resolver.resolve_now();
    assert_eq!(pusher.resolve_now_count(), 1);
    let addr: SocketAddr = "10.0.0.1:1".parse().unwrap();
    pusher.update([addr]);
    let mut next = pin!(resolver.next());
    match next.as_mut().poll(&mut Context::from_waker(Waker::noop())) {
        Poll::Ready(Ok(update)) => assert_eq!(update.endpoints[0].addresses, [addr]),
        other => panic!("expected the update, got {other:?}"),
    }
}
