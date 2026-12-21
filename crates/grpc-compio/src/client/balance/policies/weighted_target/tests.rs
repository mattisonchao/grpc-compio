use std::time::Duration;

use super::super::children::CHILD_RETENTION;
use super::super::testing::{Harness, S, config_errors, endpoint_at, failure};
use super::*;

const AB: &str = r#"[{"weighted_target_experimental": {"targets": {
    "a": {"weight": 1, "childPolicy": [{"round_robin": {}}]},
    "b": {"weight": 3, "childPolicy": [{"round_robin": {}}]}}}}]"#;

fn ab() -> Vec<super::super::EndpointState> {
    vec![
        endpoint_at(1, &["a"]),
        endpoint_at(2, &["a"]),
        endpoint_at(3, &["b"]),
    ]
}

#[test]
fn config_errors_name_fields() {
    let e = config_errors(r#"[{"weighted_target_experimental": {}}]"#);
    assert_eq!(
        e[0].0,
        "loadBalancingConfig[0].weighted_target_experimental.targets"
    );
    let e = config_errors(
        r#"[{"weighted_target_experimental": {"targets": {"a": {"weight": 0, "childPolicy": [{"round_robin": {}}]}}}}]"#,
    );
    assert_eq!(
        e[0].0,
        "loadBalancingConfig[0].weighted_target_experimental.targets.a.weight"
    );
    let e =
        config_errors(r#"[{"weighted_target_experimental": {"targets": {"a": {"weight": 1}}}}]"#);
    assert_eq!(
        e[0].0,
        "loadBalancingConfig[0].weighted_target_experimental.targets.a.childPolicy"
    );
}

#[test]
fn splits_calls_by_weight_over_ready_targets() {
    let mut h = Harness::new(AB);
    h.update(ab()).unwrap();
    assert_eq!(h.connects(), [1, 2, 3]);
    assert_eq!(h.state(), S::Connecting);
    h.set(1, SubchannelState::Connecting);
    assert_eq!(h.state(), S::Connecting);
    h.ready([1, 2, 3]);
    let s = h.spread(4000);
    let a = s[&1] + s[&2];
    assert!((850..1150).contains(&a), "{s:?}");
    assert!(
        (s[&1] as i64 - s[&2] as i64).abs() <= 1,
        "a's endpoints take turns"
    );
    // Only ready targets get calls.
    h.set(3, failure("b down"));
    assert_eq!(h.spread(100).len(), 2);
    h.set(1, failure("x"));
    h.set(2, failure("y"));
    assert!(matches!(h.state(), S::Failure(_)));
}

#[test]
fn removed_target_is_kept_for_a_while() {
    let mut h = Harness::new(AB);
    h.update(ab()).unwrap();
    h.ready([1, 2, 3]);
    let only_b = r#"[{"weighted_target_experimental": {"targets": {
        "b": {"weight": 3, "childPolicy": [{"round_robin": {}}]}}}}]"#;
    h.reconfigure(only_b, ab()).unwrap();
    assert_eq!(h.spread(20).keys().copied().collect::<Vec<_>>(), [3]);
    assert!(h.lb.poll_timeout().is_some());
    h.advance(CHILD_RETENTION + Duration::from_secs(1));
    assert_eq!(h.lb.poll_timeout(), None);
    // Back: a new child, which learns endpoints 1 and 2 are ready.
    h.reconfigure(AB, ab()).unwrap();
    assert_eq!(h.spread(400).len(), 3);
}

#[test]
fn exit_idle_reaches_idle_targets() {
    let mut h = Harness::new(
        r#"[{"weighted_target_experimental": {"targets": {
            "a": {"weight": 1, "childPolicy": [{"ring_hash_experimental": {}}]}}}}]"#,
    );
    h.update(vec![endpoint_at(1, &["a"])]).unwrap();
    assert!(h.connects().is_empty());
    h.exit_idle();
    assert_eq!(h.connects(), [1]);
}
