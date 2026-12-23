use super::super::testing::{Harness, S, config, endpoints, failure, kind};
use super::*;

fn sharding(child: &str, lazy: bool) -> Harness {
    let mut h = Harness::new(r#"[{"round_robin": {}}]"#);
    h.config = Rc::new(EndpointShardingConfig {
        child: config(child),
        lazy,
    });
    h.lb = h.config.build(&BuildContext::detached(5));
    h
}

const PF: &str = r#"[{"pick_first": {}}]"#;

#[test]
fn a_child_per_endpoint_taken_in_turn() {
    let mut h = sharding(PF, false);
    h.update(endpoints([1, 2, 3])).unwrap();
    // Every pick_first child connects its endpoint.
    assert_eq!(h.connects(), [1, 2, 3]);
    assert_eq!(h.state(), S::Connecting);
    // The state of an endpoint no child has changes nothing.
    h.set(9, SubchannelState::Ready);
    assert_eq!(h.state(), S::Connecting);
    h.ready([1, 3]);
    let s = h.spread(100);
    assert_eq!((s[&1], s[&3]), (50, 50));
    h.set(1, failure("x"));
    h.set(3, failure("y"));
    // Endpoint 2 is still connecting.
    assert_eq!(h.state(), S::Connecting);
    h.set(2, failure("z"));
    // pick_first children that lose their endpoint go idle until a call.
    assert_eq!(h.state(), S::Idle);
    // Removed endpoints lose their child at once.
    h.update(endpoints([2])).unwrap();
    h.set(2, SubchannelState::Ready);
    assert_eq!(h.spread(5).keys().copied().collect::<Vec<_>>(), [2]);
}

#[test]
fn lazy_children_connect_on_the_first_call() {
    let mut h = sharding(PF, true);
    h.update(endpoints([1, 2])).unwrap();
    assert!(h.connects().is_empty());
    assert_eq!(h.state(), S::Idle);
    assert_eq!(kind(&h.pick()), "exit idle");
    h.exit_idle();
    assert_eq!(h.connects(), [1, 2]);
    h.set(2, SubchannelState::Ready);
    assert_eq!(h.picked(), 2);
}
