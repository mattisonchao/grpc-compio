use super::*;

/// Runs `n` calls through `h`'s picker; calls to `failing` fail.
fn calls(h: &Harness, n: usize, failing: &[EndpointId]) {
    for _ in 0..n {
        let PickResult::Ready(p) = h.pick() else {
            panic!("no pick")
        };
        let ok = !failing.contains(&p.endpoint);
        p.tracker.finish(ok);
    }
}

/// Success-rate ejection skips an interval without enough calls, and
/// ejects nothing at a maximum ejection percentage of 0.
#[test]
fn success_rate_ejection_needs_calls_and_room_to_eject() {
    let mut h = Harness::new(
        r#"[{"outlier_detection_experimental": {
            "interval": "10s", "maxEjectionPercent": 0,
            "successRateEjection": {"requestVolume": 1, "minimumHosts": 1},
            "childPolicy": [{"round_robin": {}}]}}]"#,
    );
    h.update(endpoints([1, 2, 3])).unwrap();
    h.ready([1, 2, 3]);
    h.advance(Duration::from_secs(10));
    assert_eq!(h.spread(30).len(), 3);
    calls(&h, 300, &[1]);
    h.advance(Duration::from_secs(10));
    assert_eq!(h.spread(30).len(), 3, "endpoint 1 stays");
}

/// priority: a child that is not an object and a priority that is not a
/// string are named.
#[test]
fn priority_config_errors_name_bad_children_and_priorities() {
    let errors =
        config_errors(r#"[{"priority_experimental": {"children": {"a": 5}, "priorities": [7]}}]"#);
    let path = "loadBalancingConfig[0].priority_experimental";
    assert!(
        errors.contains(&(format!("{path}.children.a"), "is not an object".to_owned())),
        "{errors:?}"
    );
    assert!(
        errors.contains(&(
            format!("{path}.priorities[0]"),
            "is not a string".to_owned()
        )),
        "{errors:?}"
    );
}

/// priority: a child dropped from the priorities is kept out of use, and
/// one that was in use is no longer.
#[test]
fn priority_drops_children_no_longer_listed() {
    const AB: &str = r#"[{"priority_experimental": {"priorities": ["a", "b"], "children": {
        "a": {"config": [{"round_robin": {}}]},
        "b": {"config": [{"round_robin": {}}]}}}}]"#;
    const A: &str = r#"[{"priority_experimental": {"priorities": ["a"], "children": {
        "a": {"config": [{"round_robin": {}}]},
        "b": {"config": [{"round_robin": {}}]}}}}]"#;
    let mut h = Harness::new(AB);
    // Child a has no endpoints and fails: b is in use.
    h.update(vec![endpoint_at(1, &["b"])]).unwrap();
    assert_eq!(h.connects(), [1]);
    assert_eq!(h.state(), S::Connecting);
    // An endpoint of no child changes nothing.
    h.set(9, SubchannelState::Ready);
    assert_eq!(h.state(), S::Connecting);
    // Exit idle that changes nothing publishes nothing.
    h.exit_idle();
    h.ready([1]);
    assert_eq!(h.picked(), 1);
    h.reconfigure(A, vec![endpoint_at(1, &["b"])]).unwrap();
    assert_eq!(h.state(), failed(NO_ADDRESSES));
}

/// priority passes load reports and its children's timers through, and
/// an update that changes no child's state changes nothing.
#[test]
fn priority_passes_reports_and_child_timers() {
    let mut h = harness(
        r#"[{"priority_experimental": {"priorities": ["p"], "children": {
            "p": {"config": [{"probe": {"quietUpdate": true}}]}}}}]"#,
    );
    h.update(vec![endpoint_at(1, &["p"])]).unwrap();
    assert_eq!(h.state(), S::Connecting);
    h.update(vec![endpoint_at(1, &["p"])]).unwrap();
    assert_eq!(h.state(), S::Connecting);
    h.report(1, report());
    assert_eq!(h.picked(), 1);
    h.advance(TICK);
    assert_eq!(h.picked(), TICKED);
}

/// weighted_target: a target that is not an object is named, and a config
/// with no targets fails.
#[test]
fn weighted_target_needs_target_objects_and_some_targets() {
    let errors = config_errors(r#"[{"weighted_target_experimental": {"targets": {"a": 5}}}]"#);
    assert_eq!(
        errors,
        [(
            "loadBalancingConfig[0].weighted_target_experimental.targets.a".to_owned(),
            "is not an object".to_owned()
        )]
    );
    let mut h = Harness::new(r#"[{"weighted_target_experimental": {"targets": {}}}]"#);
    let err = h.update(endpoints([1])).unwrap_err();
    assert_eq!(err.message(), "weighted_target has no targets");
    assert_eq!(h.state(), failed("weighted_target has no targets"));
}

/// weighted_target passes load reports and timers to its targets, and
/// exit idle only to idle ones.
#[test]
fn weighted_target_passes_reports_and_timers_to_targets() {
    let mut h = harness(
        r#"[{"weighted_target_experimental": {"targets": {
            "a": {"weight": 1, "childPolicy": [{"probe": {}}]}}}}]"#,
    );
    h.update(vec![endpoint_at(1, &["a"])]).unwrap();
    assert_eq!(h.state(), S::Connecting);
    h.exit_idle();
    assert_eq!(h.state(), S::Connecting);
    h.report(1, report());
    assert_eq!(h.picked(), 1);
    h.advance(TICK);
    assert_eq!(h.picked(), TICKED);
    // A report of no target's endpoint changes nothing.
    h.report(9, report());
    assert_eq!(h.picked(), TICKED);
}

/// wrr_locality: a resolver error before any list fails; then load
/// reports, exit idle and timers reach the localities' children.
#[test]
fn wrr_locality_passes_reports_and_timers_through() {
    let mut h = harness(r#"[{"wrr_locality_experimental": {"childPolicy": [{"probe": {}}]}}]"#);
    assert_eq!(
        h.update_with(Err(dns_error())).unwrap_err().message(),
        "dns is down"
    );
    assert_eq!(h.state(), failed("dns is down"));
    h.update(vec![in_locality(1, "a", 1)]).unwrap();
    assert_eq!(h.state(), S::Connecting);
    h.exit_idle();
    assert_eq!(h.state(), S::Connecting);
    h.report(1, report());
    assert_eq!(h.picked(), 1);
    h.advance(TICK);
    assert_eq!(h.picked(), TICKED);
}

/// random_subsetting passes load reports of its subset only, exit idle and
/// timers to its child.
#[test]
fn random_subsetting_passes_reports_of_its_subset_and_timers() {
    let mut h = harness(
        r#"[{"random_subsetting_experimental": {"subsetSize": 1,
            "childPolicy": [{"probe": {}}]}}]"#,
    );
    h.update(endpoints([1, 2, 3])).unwrap();
    assert_eq!(h.state(), S::Connecting);
    let mut reported = BTreeSet::new();
    for id in 1..=3 {
        h.report(id, report());
        if h.state() == S::Ready {
            reported.insert(h.picked());
        }
    }
    assert_eq!(reported.len(), 1, "only the subset's reports: {reported:?}");
    h.exit_idle();
    assert_eq!(h.state(), S::Connecting);
    h.advance(TICK);
    assert_eq!(h.picked(), TICKED);
}

// The channel's policy choice.

/// Policies show which they are; a service config that names none selects
/// pick_first.
#[test]
fn channel_policies_show_which_they_are() {
    use crate::client::lb::{Backend, PickInfo, Picker, Policy};
    use crate::client::service_config::ServiceConfig;

    struct First;
    impl Picker for First {
        fn pick(&self, _call: &PickInfo<'_>, _ready: &[Backend]) -> usize {
            0
        }
    }

    assert_eq!(format!("{:?}", Policy::PickFirst), "PickFirst");
    assert_eq!(format!("{:?}", Policy::RoundRobin), "RoundRobin");
    assert_eq!(format!("{:?}", Policy::custom(First)), "Custom(..)");
    let configured = Policy::from_json(RR).unwrap();
    assert_eq!(format!("{configured:?}"), "Configured(round_robin)");
    let Policy::Configured(inner) = &configured else {
        panic!("{configured:?}")
    };
    assert_eq!(format!("{inner:?}"), format!("{:?}", config(RR)));
    let none: ServiceConfig = "{}".parse().unwrap();
    assert!(matches!(
        Policy::from_service_config(&none).unwrap(),
        Policy::PickFirst
    ));
}
