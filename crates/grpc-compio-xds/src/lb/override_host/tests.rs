use grpc_compio::client::__internal::{Attributes, EndpointState, OverrideHost};

use super::super::testing::{Harness, S};
use super::*;

fn ep(id: EndpointId, health: HealthStatus) -> EndpointState {
    let mut e = EndpointState::new(id, format!("10.0.0.{id}:1"));
    e.addresses = Rc::from([format!("10.0.0.{id}:1").parse::<SocketAddr>().unwrap()]);
    e.attributes = Attributes::new().with(EndpointHealth(health));
    e
}

fn pick_for_host(h: &Harness, host: Option<&str>) -> Option<EndpointId> {
    let mut ext = http::Extensions::new();
    if let Some(host) = host {
        ext.insert(OverrideHost(host.to_owned()));
    }
    match h.pick_with(&ext) {
        PickResult::Ready(p) => Some(p.endpoint),
        _ => None,
    }
}

const CONFIG: &str = r#"[{"xds_override_host_experimental": {
        "overrideHostStatus": ["HEALTHY", "UNKNOWN", "DRAINING"],
        "childPolicy": [{"round_robin": {}}]}}]"#;

#[test]
fn sessions_stick_to_their_endpoint() {
    let mut h = Harness::new(CONFIG);
    h.update(vec![
        ep(1, HealthStatus::Healthy),
        ep(2, HealthStatus::Healthy),
        ep(3, HealthStatus::Draining),
    ])
    .unwrap();
    h.ready([1, 2, 3]);
    assert!(matches!(h.state(), S::Ready));
    for _ in 0..4 {
        assert_eq!(pick_for_host(&h, Some("10.0.0.2:1")), Some(2));
    }
    // A draining endpoint keeps its sessions, but gets no new calls.
    assert_eq!(pick_for_host(&h, Some("10.0.0.3:1")), Some(3));
    let fresh: Vec<_> = (0..6).map(|_| pick_for_host(&h, None).unwrap()).collect();
    assert!(!fresh.contains(&3), "{fresh:?}");
    // An unknown or failed host falls back to the child.
    assert!(matches!(pick_for_host(&h, Some("10.9.9.9:1")), Some(1 | 2)));
    h.fail([2]);
    assert_eq!(pick_for_host(&h, Some("10.0.0.2:1")), Some(1));
}

#[test]
fn picks_tell_the_session_filter_where_calls_go() {
    let mut h = Harness::new(CONFIG);
    h.update(vec![
        ep(1, HealthStatus::Healthy),
        ep(2, HealthStatus::Healthy),
    ])
    .unwrap();
    h.ready([1, 2]);
    // An overridden pick and a child's pick both fill the slot.
    for host in [Some("10.0.0.2:1"), None] {
        let slot = PickedHost::default();
        let mut ext = http::Extensions::new();
        ext.insert(slot.clone());
        if let Some(host) = host {
            ext.insert(OverrideHost(host.to_owned()));
        }
        let PickResult::Ready(p) = h.pick_with(&ext) else {
            panic!("a ready pick");
        };
        let want: SocketAddr = format!("10.0.0.{}:1", p.endpoint).parse().unwrap();
        assert_eq!(slot.get(), Some(vec![want]));
    }
}

#[test]
fn an_endpoint_with_several_addresses_is_found_at_any_of_them() {
    let mut h = Harness::new(CONFIG);
    let mut dual = ep(1, HealthStatus::Healthy);
    let both: Vec<SocketAddr> = vec![
        "10.0.0.1:1".parse().unwrap(),
        "[fd00::1]:1".parse().unwrap(),
    ];
    dual.addresses = Rc::from(both.clone());
    h.update(vec![dual, ep(2, HealthStatus::Healthy)]).unwrap();
    h.ready([1, 2]);
    // A cookie lists every address; one that left the endpoint (or
    // an unknown one first) still finds it by the others (gRFC A61).
    for host in [
        "10.0.0.1:1,[fd00::1]:1",
        "[fd00::1]:1",
        "10.9.9.9:1,[fd00::1]:1",
    ] {
        for _ in 0..3 {
            assert_eq!(pick_for_host(&h, Some(host)), Some(1), "{host}");
        }
    }
    // The session filter learns every address, in the endpoint's order.
    let slot = PickedHost::default();
    let mut ext = http::Extensions::new();
    ext.insert(slot.clone());
    ext.insert(OverrideHost("[fd00::1]:1".into()));
    assert!(matches!(h.pick_with(&ext), PickResult::Ready(_)));
    assert_eq!(slot.get(), Some(both));
}

#[test]
fn statuses_outside_the_set_are_not_overridden() {
    let mut h = Harness::new(
        r#"[{"xds_override_host_experimental": {"childPolicy": [{"round_robin": {}}]}}]"#,
    );
    h.update(vec![
        ep(1, HealthStatus::Healthy),
        ep(3, HealthStatus::Draining),
    ])
    .unwrap();
    h.ready([1, 3]);
    assert_eq!(pick_for_host(&h, Some("10.0.0.3:1")), Some(1));
}

#[test]
fn config_errors() {
    let e = Harness::config_errors(
        r#"[{"xds_override_host_experimental": {"overrideHostStatus": ["BAD"],
                "childPolicy": [{"round_robin": {}}]}}]"#,
    );
    assert!(e[0].0.ends_with("overrideHostStatus"), "{e:?}");
}

/// An `overrideHostStatus` that is not an array is rejected.
#[test]
fn rejects_statuses_that_are_not_an_array() {
    let e = Harness::config_errors(
        r#"[{"xds_override_host_experimental": {"overrideHostStatus": "HEALTHY",
                "childPolicy": [{"round_robin": {}}]}}]"#,
    );
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].0.ends_with("overrideHostStatus"), "{e:?}");
    assert_eq!(e[0].1, "must be an array");
}

/// An endpoint's health, made with its public constructor, reads back.
#[test]
fn endpoint_health_reads_back() {
    for s in [
        HealthStatus::Unknown,
        HealthStatus::Healthy,
        HealthStatus::Draining,
    ] {
        assert_eq!(EndpointHealth::new(s).status(), s);
    }
}

/// An endpoint state before the first update publishes nothing: there
/// is no child picker to wrap yet.
#[test]
fn nothing_is_published_before_the_child_publishes() {
    let mut h = Harness::new(CONFIG);
    h.ready([1]);
    assert_eq!(h.publishes, 0);
}

/// A resolver error keeps the endpoints and their sessions.
#[test]
fn a_resolver_error_keeps_sessions() {
    let mut h = Harness::new(CONFIG);
    h.update(vec![
        ep(1, HealthStatus::Healthy),
        ep(2, HealthStatus::Healthy),
    ])
    .unwrap();
    h.ready([1, 2]);
    let _ = h.update_error(Status::unavailable("resolver down"));
    assert!(matches!(h.state(), S::Ready));
    assert_eq!(pick_for_host(&h, Some("10.0.0.2:1")), Some(2));
}

/// Load reports, exiting idle and timers republish the wrapped picker,
/// so sessions follow whatever the child did.
#[test]
fn child_events_republish() {
    let mut h = Harness::new(CONFIG);
    h.update(vec![
        ep(1, HealthStatus::Healthy),
        ep(2, HealthStatus::Healthy),
    ])
    .unwrap();
    h.ready([1, 2]);
    let n = h.publishes;
    h.load_report(1, &grpc_compio::client::lb::LoadReport::default());
    assert_eq!(h.publishes, n + 1);
    h.exit_idle();
    assert_eq!(h.publishes, n + 2);
    let now = h.now;
    h.timer_at(now);
    assert_eq!(h.publishes, n + 3);
    assert_eq!(pick_for_host(&h, Some("10.0.0.1:1")), Some(1));
}
