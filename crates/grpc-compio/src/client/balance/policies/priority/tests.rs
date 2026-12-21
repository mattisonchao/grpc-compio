use super::super::children::CHILD_RETENTION;
use super::super::testing::{Harness, S, config_errors, endpoint_at, failure, kind};
use super::*;

/// Children `p0`, `p1`, `p2` of round_robin, in that order.
const THREE: &str = r#"[{"priority_experimental": {
    "children": {
        "p0": {"config": [{"round_robin": {}}]},
        "p1": {"config": [{"round_robin": {}}]},
        "p2": {"config": [{"round_robin": {}}], "ignore_reresolution_requests": true}
    },
    "priorities": ["p0", "p1", "p2"]}}]"#;

/// Endpoint 1 in p0, 2 in p1, 3 in p2.
fn three() -> Vec<super::super::EndpointState> {
    vec![
        endpoint_at(1, &["p0"]),
        endpoint_at(2, &["p1"]),
        endpoint_at(3, &["p2"]),
    ]
}

#[test]
fn config_errors_name_fields() {
    let e = config_errors(r#"[{"priority_experimental": {}}]"#);
    assert_eq!(e.len(), 2);
    let e = config_errors(
        r#"[{"priority_experimental": {"children": {"a": {"config": [{"round_robin": {}}]}},
            "priorities": ["a", "b", "a"]}}]"#,
    );
    assert_eq!(
        e,
        [
            (
                "loadBalancingConfig[0].priority_experimental.priorities[1]".to_owned(),
                "no child named \"b\"".to_owned()
            ),
            (
                "loadBalancingConfig[0].priority_experimental.priorities[2]".to_owned(),
                "priority \"a\" is listed twice".to_owned()
            ),
        ]
    );
    let e = config_errors(
        r#"[{"priority_experimental": {"children": {"a": {}}, "priorities": ["a"]}}]"#,
    );
    assert_eq!(
        e[0].0,
        "loadBalancingConfig[0].priority_experimental.children.a.config"
    );
}

#[test]
fn uses_the_first_child_and_makes_others_lazily() {
    let mut h = Harness::new(THREE);
    h.update(three()).unwrap();
    // Only p0 is made, and connects endpoint 1.
    assert_eq!(h.connects(), [1]);
    assert_eq!(h.state(), S::Connecting);
    h.set(1, SubchannelState::Ready);
    assert_eq!(h.state(), S::Ready);
    assert_eq!(h.picked(), 1);
}

#[test]
fn failing_child_fails_over_to_the_next() {
    let mut h = Harness::new(THREE);
    h.update(three()).unwrap();
    h.connects();
    h.set(1, SubchannelState::Connecting);
    h.set(1, failure("p0 down"));
    // p1 is made and tried.
    assert_eq!(h.connects(), [2]);
    assert_eq!(h.state(), S::Connecting);
    h.set(2, SubchannelState::Ready);
    assert_eq!(h.picked(), 2);
    // p0 comes back: it takes over again.
    h.set(1, SubchannelState::Ready);
    assert_eq!(h.picked(), 1);
}

#[test]
fn connecting_child_gets_the_failover_timeout() {
    let mut h = Harness::new(THREE);
    h.update(three()).unwrap();
    h.connects();
    h.set(1, SubchannelState::Connecting);
    assert_eq!(h.state(), S::Connecting);
    assert_eq!(h.lb.poll_timeout(), Some(h.start + FAILOVER_TIMEOUT));
    h.advance(Duration::from_secs(9));
    assert!(h.connects().is_empty());
    h.advance(Duration::from_secs(1));
    // p0 timed out: p1 is tried.
    assert_eq!(h.connects(), [2]);
    h.set(2, SubchannelState::Connecting);
    h.advance(FAILOVER_TIMEOUT);
    assert_eq!(h.connects(), [3]);
    h.set(3, failure("p2 down"));
    // Everything failing: the last priority's failure shows.
    assert_eq!(h.state(), S::Failure("p2 down".into()));
    // p1 connects: it is used.
    h.set(2, SubchannelState::Ready);
    assert_eq!(h.picked(), 2);
}

#[test]
fn ready_child_that_reconnects_restarts_the_timer() {
    let mut h = Harness::new(THREE);
    h.update(three()).unwrap();
    h.set(1, SubchannelState::Ready);
    h.advance(Duration::from_secs(60));
    assert_eq!(h.lb.poll_timeout(), None);
    // Losing its only endpoint makes the round_robin child idle, then
    // connecting.
    h.set(1, SubchannelState::Idle);
    h.set(1, SubchannelState::Connecting);
    assert_eq!(h.state(), S::Connecting);
    assert_eq!(h.lb.poll_timeout(), Some(h.now + FAILOVER_TIMEOUT));
    h.connects();
    h.advance(FAILOVER_TIMEOUT);
    assert_eq!(h.connects(), [2]);
}

#[test]
fn lower_children_are_kept_then_removed() {
    let mut h = Harness::new(THREE);
    h.update(three()).unwrap();
    h.set(1, failure("p0 down"));
    h.set(2, SubchannelState::Ready);
    assert_eq!(h.picked(), 2);
    // p0 is back: p1 is deactivated, kept for the retention time.
    h.set(1, SubchannelState::Ready);
    h.advance(CHILD_RETENTION - Duration::from_secs(1));
    h.set(1, failure("p0 down again"));
    // p1 still exists, ready: used at once.
    assert_eq!(h.picked(), 2);
    h.set(1, SubchannelState::Ready);
    h.connects();
    h.advance(CHILD_RETENTION);
    // p1 was removed: when p0 fails, a new p1 starts from idle.
    h.set(1, failure("p0 down"));
    assert_eq!(h.state(), S::Ready, "endpoint 2 is still ready");
    assert_eq!(h.picked(), 2);
}

#[test]
fn reresolution_requests_can_be_ignored() {
    let mut h = Harness::new(THREE);
    h.update(three()).unwrap();
    h.set(1, failure("p0 down"));
    assert_eq!(h.resolutions(), 1);
    h.set(2, failure("p1 down"));
    assert_eq!(h.resolutions(), 1);
    // p2 ignores them.
    h.set(3, failure("p2 down"));
    assert_eq!(h.resolutions(), 0);
}

#[test]
fn removed_priority_is_deactivated_and_config_changes_reach_children() {
    let mut h = Harness::new(THREE);
    h.update(three()).unwrap();
    h.set(1, SubchannelState::Ready);
    let two = r#"[{"priority_experimental": {
        "children": {
            "p0": {"config": [{"pick_first": {}}]},
            "p1": {"config": [{"round_robin": {}}]}
        },
        "priorities": ["p1", "p0"]}}]"#;
    h.reconfigure(two, vec![endpoint_at(1, &["p0"]), endpoint_at(2, &["p1"])])
        .unwrap();
    // p1 is now first: it is made and connects.
    assert!(h.connects().contains(&2));
    assert_eq!(h.state(), S::Connecting);
    h.set(2, SubchannelState::Ready);
    assert_eq!(h.picked(), 2);
    // p0 became a pick_first child that knows endpoint 1 is ready.
    h.set(2, failure("p1 down"));
    assert_eq!(h.picked(), 1);
}

#[test]
fn exit_idle_reaches_the_current_child() {
    let mut h = Harness::new(
        r#"[{"priority_experimental": {
        "children": {"p0": {"config": [{"ring_hash_experimental": {}}]}},
        "priorities": ["p0"]}}]"#,
    );
    h.update(vec![endpoint_at(1, &["p0"])]).unwrap();
    assert_eq!(h.state(), S::Idle);
    assert!(h.connects().is_empty());
    h.exit_idle();
    assert_eq!(h.connects(), [1]);
    // ring_hash counts it as connecting now: picks wait.
    assert_eq!(kind(&h.pick()), "queue");
}

#[test]
fn empty_priorities_fail() {
    let mut h = Harness::new(r#"[{"priority_experimental": {"children": {}, "priorities": []}}]"#);
    assert!(h.update(vec![]).is_err());
    assert!(matches!(h.state(), S::Failure(_)));
}
