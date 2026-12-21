use super::super::testing::{Harness, S, config, endpoints, kind};
use super::*;

fn lazy(child: &str) -> Harness {
    let mut h = Harness::new(r#"[{"round_robin": {}}]"#);
    h.config = Rc::new(LazyConfig {
        child: config(child),
    });
    h.lb = h.config.build(&BuildContext::detached(3));
    h
}

#[test]
fn builds_the_child_on_the_first_call() {
    let mut h = lazy(r#"[{"round_robin": {}}]"#);
    h.update(endpoints([1, 2])).unwrap();
    assert!(h.connects().is_empty());
    assert_eq!(h.state(), S::Idle);
    assert_eq!(kind(&h.pick()), "exit idle");
    // An endpoint some other policy connected is remembered.
    h.set(2, SubchannelState::Ready);
    h.update(endpoints([1, 2, 3])).unwrap();
    h.exit_idle();
    // Connecting a ready endpoint again does nothing.
    assert_eq!(h.connects(), [1, 2, 3]);
    assert_eq!(h.state(), S::Ready);
    assert_eq!(h.picked(), 2);
    // From now on it passes everything through.
    h.set(1, SubchannelState::Ready);
    assert_eq!(h.spread(10).len(), 2);
}

#[test]
fn exit_idle_reaches_a_lazy_child_that_waits_for_calls() {
    let mut h = lazy(r#"[{"ring_hash_experimental": {}}]"#);
    h.update(endpoints([1])).unwrap();
    h.exit_idle();
    assert_eq!(h.connects(), [1]);
}
