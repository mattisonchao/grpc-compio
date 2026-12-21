use super::super::testing::{Harness, S, config, config_errors, endpoints};
use super::*;

fn parsed(json: &str) -> Config {
    config(json)
        .as_any()
        .downcast_ref::<Config>()
        .unwrap()
        .clone()
}

#[test]
fn config_defaults_and_errors() {
    let c =
        parsed(r#"[{"outlier_detection_experimental": {"childPolicy": [{"round_robin": {}}]}}]"#);
    assert_eq!(c.interval, Duration::from_secs(10));
    assert_eq!(c.base_ejection_time, Duration::from_secs(30));
    assert_eq!(c.max_ejection_time, Duration::from_secs(300));
    assert_eq!(c.max_ejection_percent, 10);
    assert!(c.success_rate.is_none() && c.failure_percentage.is_none());
    assert_eq!(c.child.name(), "round_robin");
    let c = parsed(
        r#"[{"outlier_detection_experimental": {
            "baseEjectionTime": "400s", "maxEjectionTime": "100s",
            "successRateEjection": {}, "failurePercentageEjection": {},
            "childPolicy": [{"round_robin": {}}]}}]"#,
    );
    assert_eq!(c.max_ejection_time, Duration::from_secs(400));
    let sr = c.success_rate.unwrap();
    assert_eq!(
        (
            sr.stdev_factor,
            sr.enforcement_percentage,
            sr.minimum_hosts,
            sr.request_volume
        ),
        (1900, 100, 5, 100)
    );
    let fp = c.failure_percentage.unwrap();
    assert_eq!(
        (
            fp.threshold,
            fp.enforcement_percentage,
            fp.minimum_hosts,
            fp.request_volume
        ),
        (85, 0, 5, 50)
    );
    let e = config_errors(r#"[{"outlier_detection_experimental": {}}]"#);
    assert_eq!(
        e[0],
        (
            "loadBalancingConfig[0].outlier_detection_experimental.childPolicy".to_owned(),
            "field not present".to_owned()
        )
    );
    let e = config_errors(
        r#"[{"outlier_detection_experimental": {"maxEjectionPercent": 101,
            "failurePercentageEjection": {"threshold": 200},
            "childPolicy": [{"round_robin": {}}]}}]"#,
    );
    assert_eq!(e.len(), 2);
    assert_eq!(e[1].1, "must be at most 100");
    let e =
        config_errors(r#"[{"outlier_detection_experimental": {"childPolicy": [{"nope": {}}]}}]"#);
    assert_eq!(e[0].1, "no supported load balancing policy");
}

const FAILURE_PERCENTAGE: &str = r#"[{"outlier_detection_experimental": {
    "interval": "10s", "baseEjectionTime": "30s", "maxEjectionTime": "300s",
    "maxEjectionPercent": 50,
    "failurePercentageEjection": {"threshold": 50, "enforcementPercentage": 100,
        "minimumHosts": 3, "requestVolume": 10},
    "childPolicy": [{"round_robin": {}}]}}]"#;

/// Runs `n` calls on each endpoint; calls to `failing` fail.
fn calls(h: &Harness, n: usize, failing: &[EndpointId]) {
    for _ in 0..n {
        let PickResult::Ready(p) = h.pick() else {
            panic!("no pick")
        };
        let ok = !failing.contains(&p.endpoint);
        p.tracker.finish(ok);
    }
}

fn ready(json: &str, n: u64) -> Harness {
    let mut h = Harness::new(json);
    h.update(endpoints(1..=n)).unwrap();
    h.ready(1..=n);
    h
}

#[test]
fn failure_percentage_ejects_and_lets_back_with_growing_time() {
    let mut h = ready(FAILURE_PERCENTAGE, 4);
    calls(&h, 400, &[3]);
    h.advance(Duration::from_secs(10));
    // Endpoint 3 is ejected: the child sees it failing, and calls avoid it.
    assert!(!h.spread(30).contains_key(&3));
    // Not let back after 20s more (30s of ejection not over at t=30)...
    calls(&h, 300, &[]);
    h.advance(Duration::from_secs(20));
    assert!(!h.spread(30).contains_key(&3));
    // ...but at the sweep at t=40.
    h.advance(Duration::from_secs(10));
    assert!(h.spread(30).contains_key(&3));
    // Failing again: the multiplier is still 1 (it drops only in
    // intervals the endpoint isn't ejected), so this ejection is twice
    // the base time.
    calls(&h, 400, &[3]);
    h.advance(Duration::from_secs(10));
    assert!(!h.spread(30).contains_key(&3));
    // Ejected at t=50 with multiplier 2: back at the first sweep at or
    // after t=110.
    h.advance(Duration::from_secs(50));
    assert!(!h.spread(30).contains_key(&3));
    h.advance(Duration::from_secs(10));
    assert!(h.spread(30).contains_key(&3));
}

#[test]
fn needs_minimum_hosts_and_volume() {
    let mut h = ready(FAILURE_PERCENTAGE, 2);
    calls(&h, 400, &[2]);
    h.advance(Duration::from_secs(10));
    // Only two hosts: nothing is ejected.
    assert!(h.spread(10).contains_key(&2));
    let mut h = ready(FAILURE_PERCENTAGE, 4);
    // Too few calls each.
    calls(&h, 20, &[2]);
    h.advance(Duration::from_secs(10));
    assert!(h.spread(10).contains_key(&2));
}

#[test]
fn max_ejection_percent_limits_ejections() {
    let mut h = ready(FAILURE_PERCENTAGE, 4);
    calls(&h, 400, &[1, 2, 3]);
    h.advance(Duration::from_secs(10));
    // 50% of 4: two ejected, the third failing one stays.
    let spread = h.spread(40);
    assert_eq!(spread.len(), 2, "{spread:?}");
    assert!(spread.contains_key(&4));
}

#[test]
fn success_rate_ejects_the_outlier() {
    let json = r#"[{"outlier_detection_experimental": {
        "maxEjectionPercent": 100,
        "successRateEjection": {"stdevFactor": 1000, "minimumHosts": 5, "requestVolume": 10},
        "childPolicy": [{"round_robin": {}}]}}]"#;
    let mut h = ready(json, 5);
    // Endpoint 5 fails one call in two; the others never.
    for i in 0..500 {
        let PickResult::Ready(p) = h.pick() else {
            panic!()
        };
        p.tracker.finish(p.endpoint != 5 || i % 2 == 0);
    }
    h.advance(Duration::from_secs(10));
    let spread = h.spread(40);
    assert!(!spread.contains_key(&5), "{spread:?}");
    assert_eq!(spread.len(), 4);
}

#[test]
fn enforcement_percentage_zero_never_ejects() {
    let json = r#"[{"outlier_detection_experimental": {
        "failurePercentageEjection": {"minimumHosts": 1, "requestVolume": 1},
        "childPolicy": [{"round_robin": {}}]}}]"#;
    let mut h = ready(json, 3);
    calls(&h, 300, &[1]);
    h.advance(Duration::from_secs(10));
    assert_eq!(h.spread(30).len(), 3);
}

#[test]
fn ejected_endpoint_hides_its_state_until_let_back() {
    let mut h = ready(FAILURE_PERCENTAGE, 4);
    calls(&h, 400, &[3]);
    h.connects();
    h.advance(Duration::from_secs(10));
    // The endpoint reconnects while ejected: the child doesn't see it.
    h.set(3, SubchannelState::Idle);
    assert!(h.connects().is_empty());
    h.set(3, SubchannelState::Ready);
    assert!(!h.spread(30).contains_key(&3));
    h.advance(Duration::from_secs(30));
    assert!(h.spread(30).contains_key(&3));
}

#[test]
fn without_ejection_it_only_passes_through() {
    let json = r#"[{"outlier_detection_experimental": {"childPolicy": [{"round_robin": {}}]}}]"#;
    let h = ready(json, 2);
    assert_eq!(h.lb.poll_timeout(), None);
    assert_eq!(h.state(), S::Ready);
    let PickResult::Ready(p) = h.pick() else {
        panic!()
    };
    // Not counted.
    assert!(p.tracker.first.is_none());
    // Turning ejection off lets ejected endpoints back at once.
    let mut h = ready(FAILURE_PERCENTAGE, 4);
    calls(&h, 400, &[3]);
    h.advance(Duration::from_secs(10));
    assert!(!h.spread(30).contains_key(&3));
    h.reconfigure(json, endpoints(1..=4)).unwrap();
    assert!(h.spread(40).contains_key(&3));
}

#[test]
fn interval_keeps_its_phase_across_updates() {
    let mut h = ready(FAILURE_PERCENTAGE, 4);
    h.advance(Duration::from_secs(4));
    h.update(endpoints(1..=4)).unwrap();
    assert_eq!(h.lb.poll_timeout(), Some(h.start + Duration::from_secs(10)));
}

#[test]
fn counts_enforced_and_unenforced_ejections() {
    use std::sync::Arc;

    use crate::metrics::{MetricsScope, TestRecorder};

    let [enforced, unenforced] = [
        "grpc.lb.outlier_detection.ejections_enforced",
        "grpc.lb.outlier_detection.ejections_unenforced",
    ];
    let recorder = Arc::new(TestRecorder::default());
    let ctx = BuildContext::detached(42)
        .with_metrics(MetricsScope::new(recorder.clone(), "dns:///svc:443"))
        .with_label(crate::metrics::BACKEND_SERVICE, "cluster-a");
    let start = |json: &str, n: u64| {
        let mut h = Harness::with_context(json, &ctx);
        h.update(endpoints(1..=n)).unwrap();
        h.ready(1..=n);
        h
    };
    // Three outliers, room for two: the third overflows.
    let mut h = start(FAILURE_PERCENTAGE, 4);
    calls(&h, 400, &[1, 2, 3]);
    h.advance(Duration::from_secs(10));
    let records = recorder.take();
    let of = |name: &str| {
        records
            .iter()
            .filter(|r| r.name == name)
            .collect::<Vec<_>>()
    };
    assert_eq!(of(enforced).len(), 2);
    for r in of(enforced) {
        assert_eq!(r.labels, ["dns:///svc:443", "failure_percentage"]);
        assert_eq!(r.optional_labels, ["cluster-a"]);
        assert_eq!(r.value, 1.0);
    }
    let [overflow] = of(unenforced)[..] else {
        panic!("{records:?}")
    };
    assert_eq!(
        overflow.labels,
        [
            "dns:///svc:443",
            "failure_percentage",
            "max_ejection_overflow"
        ]
    );
    // Ejected endpoints get no calls: with two hosts left, under
    // minimumHosts, the next sweep finds no outlier and counts nothing.
    calls(&h, 400, &[1, 2, 3]);
    h.advance(Duration::from_secs(10));
    assert!(recorder.take().is_empty());

    // enforcementPercentage 0: found, never ejected.
    let json = r#"[{"outlier_detection_experimental": {
        "successRateEjection": {"stdevFactor": 1000, "enforcementPercentage": 0,
            "minimumHosts": 5, "requestVolume": 10},
        "childPolicy": [{"round_robin": {}}]}}]"#;
    let mut h = start(json, 5);
    for i in 0..500 {
        let PickResult::Ready(p) = h.pick() else {
            panic!()
        };
        p.tracker.finish(p.endpoint != 5 || i % 2 == 0);
    }
    h.advance(Duration::from_secs(10));
    let records = recorder.take();
    let [r] = &records[..] else {
        panic!("{records:?}")
    };
    assert_eq!(r.name, unenforced);
    assert_eq!(
        r.labels,
        ["dns:///svc:443", "success_rate", "enforcement_percentage"]
    );
}
