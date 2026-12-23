use grpc_compio::client::__internal::{Attributes, EndpointState, Picked};

use super::super::testing::{Harness, S, endpoint_under};
use super::*;

fn in_locality(id: EndpointId) -> EndpointState {
    let mut e = endpoint_under(id, &[]);
    e.attributes = Attributes::new().with(Locality::new("l", 1));
    e
}

fn config(max: u64) -> String {
    format!(
        r#"[{{"xds_cluster_impl_experimental": {{"cluster": "c", "maxConcurrentRequests": {max},
                "lrsLoadReportingServer": {{}}, "childPolicy": [{{"round_robin": {{}}}}]}}}}]"#
    )
}

fn pick(h: &Harness) -> PickResult {
    h.pick_with(&http::Extensions::new())
}

fn ready(h: &Harness) -> Picked {
    match pick(h) {
        PickResult::Ready(p) => p,
        other => panic!("{other:?}"),
    }
}

#[test]
fn the_limit_is_shared_by_a_clusters_priorities() {
    // Two priorities of one cluster: two policy instances, one count.
    let loads = Rc::new(LoadStore::default());
    let mut p0 = Harness::with_loads(&config(2), loads.clone());
    let mut p1 = Harness::with_loads(&config(2), loads);
    p0.update(vec![in_locality(1)]).unwrap();
    p1.update(vec![in_locality(2)]).unwrap();
    p0.ready([1]);
    p1.ready([2]);
    let a = ready(&p0);
    let b = ready(&p1);
    assert!(matches!(pick(&p0), PickResult::Drop(_)));
    assert!(matches!(pick(&p1), PickResult::Drop(_)));
    drop(a);
    let c = ready(&p1);
    // Two circuit-breaker drops were counted for the cluster.
    assert_eq!(p0.loads.take()[0].uncategorized_drops, 2);
    drop((b, c));
}

#[test]
fn cancelled_calls_free_their_slot() {
    let mut h = Harness::new(&config(1));
    h.update(vec![in_locality(1)]).unwrap();
    h.ready([1]);
    let p = ready(&h);
    assert!(matches!(pick(&h), PickResult::Drop(_)));
    // The call ends without an outcome (cancelled): the slot is free.
    drop(p);
    let p = ready(&h);
    let s = h.loads.take();
    let l = &s[0].localities["l"];
    assert_eq!(
        (l.succeeded, l.errored, l.in_progress, l.issued),
        (0, 0, 1, 2)
    );
    drop(p);
}

#[test]
fn queued_picks_count_nothing() {
    let mut h = Harness::new(&config(1));
    h.update(vec![in_locality(1)]).unwrap();
    assert!(!matches!(h.state(), S::Ready));
    assert!(!matches!(
        pick(&h),
        PickResult::Ready(_) | PickResult::Fail(_) | PickResult::Drop(_)
    ));
    assert!(h.loads.take().is_empty());
}

#[test]
fn a_new_limit_applies_to_calls_in_flight() {
    let mut h = Harness::new(&config(3));
    h.update(vec![in_locality(1)]).unwrap();
    h.ready([1]);
    let calls: Vec<_> = (0..3).map(|_| ready(&h)).collect();
    // Lower the limit: the three calls in flight count against it.
    h.reconfigure(&config(2), vec![in_locality(1)]).unwrap();
    assert!(matches!(pick(&h), PickResult::Drop(_)));
    drop(calls);
    ready(&h).tracker.finish(true);
}

#[test]
fn drops_apply_before_the_child_is_ready() {
    let mut h = Harness::new(
        r#"[{"xds_cluster_impl_experimental": {"cluster": "c",
                "dropCategories": [{"category": "all", "requestsPerMillion": 1000000}],
                "childPolicy": [{"round_robin": {}}]}}]"#,
    );
    h.update(vec![in_locality(1)]).unwrap();
    match pick(&h) {
        PickResult::Drop(s) => {
            assert_eq!(s.code(), grpc_compio::Code::Unavailable);
            assert!(s.message().ends_with(": all"));
        }
        other => panic!("{other:?}"),
    }
}

#[test]
fn picks_name_the_endpoints_locality() {
    let mut h = Harness::new(&config(10));
    let mut zoned = endpoint_under(2, &[]);
    zoned.attributes = Attributes::new().with(Locality::new(
        r#"{"region":"r","zone":"z","subZone":"s"}"#,
        1,
    ));
    h.update(vec![zoned]).unwrap();
    h.ready([2]);
    let p = ready(&h);
    assert_eq!(p.locality(), Some("{region=r, zone=z, sub_zone=s}"));
    // An endpoint without a locality names none.
    let mut h = Harness::new(&config(10));
    h.update(vec![endpoint_under(3, &[])]).unwrap();
    h.ready([3]);
    assert_eq!(ready(&h).locality(), None);
}

/// Config fields of the wrong JSON type are rejected, each by name.
#[test]
fn rejects_fields_of_the_wrong_type() {
    for (extra, field, want) in [
        (
            r#""edsServiceName": 1,"#,
            "edsServiceName",
            "must be a string",
        ),
        (
            r#""dropCategories": {},"#,
            "dropCategories",
            "must be an array",
        ),
    ] {
        let e = Harness::config_errors(&format!(
            r#"[{{"xds_cluster_impl_experimental": {{"cluster": "c", {extra}
                    "childPolicy": [{{"round_robin": {{}}}}]}}}}]"#
        ));
        assert_eq!(e.len(), 1, "{extra}: {e:?}");
        assert!(e[0].0.ends_with(field), "{extra}: {e:?}");
        assert_eq!(e[0].1, want, "{extra}");
    }
}

/// Circuit breaking without load reporting drops the call but counts
/// nothing.
#[test]
fn circuit_breaking_without_load_reporting_counts_nothing() {
    let mut h = Harness::new(
        r#"[{"xds_cluster_impl_experimental": {"cluster": "c", "maxConcurrentRequests": 1,
                "childPolicy": [{"round_robin": {}}]}}]"#,
    );
    h.update(vec![in_locality(1)]).unwrap();
    h.ready([1]);
    let p = ready(&h);
    match pick(&h) {
        PickResult::Drop(s) => assert!(s.message().contains("its limit"), "{s:?}"),
        other => panic!("{other:?}"),
    }
    drop(p);
    assert!(h.loads.take().is_empty());
}

/// A resolver error keeps the endpoints, their localities and the
/// load counted for them.
#[test]
fn a_resolver_error_keeps_the_endpoints() {
    let mut h = Harness::new(&config(10));
    h.update(vec![in_locality(1)]).unwrap();
    h.ready([1]);
    let _ = h.update_error(Status::unavailable("resolver down"));
    let p = ready(&h);
    assert_eq!(p.endpoint, 1);
    p.tracker.finish(true);
    assert_eq!(h.loads.take()[0].localities["l"].succeeded, 1);
}

/// When the child publishes nothing, neither does cluster_impl.
#[test]
fn nothing_is_published_when_the_child_publishes_nothing() {
    let mut h = Harness::new(&config(10));
    h.update(vec![in_locality(1)]).unwrap();
    h.ready([1]);
    let n = h.publishes;
    h.ready([9]);
    assert_eq!(h.publishes, n);
}

/// Exiting idle reaches the child: an idle pick_first connects again,
/// and its picker is wrapped.
#[test]
fn exit_idle_reaches_the_child() {
    let mut h = Harness::new(
        r#"[{"xds_cluster_impl_experimental": {"cluster": "c",
                "childPolicy": [{"pick_first": {}}]}}]"#,
    );
    h.update(vec![in_locality(1)]).unwrap();
    h.ready([1]);
    h.idle([1]);
    assert!(matches!(h.state(), S::Idle), "{:?}", h.state());
    h.take_connects();
    h.exit_idle();
    assert!(matches!(h.state(), S::Connecting), "{:?}", h.state());
    assert_eq!(h.take_connects(), [1]);
}

/// What the child publishes on a load report is wrapped: the
/// cluster's drops still apply.
#[test]
fn load_reports_republish_wrapped() {
    let mut h = Harness::new(
        r#"[{"xds_cluster_impl_experimental": {"cluster": "c",
                "dropCategories": [{"category": "all", "requestsPerMillion": 1000000}],
                "childPolicy": [{"xds_override_host_experimental": {
                    "childPolicy": [{"round_robin": {}}]}}]}}]"#,
    );
    h.update(vec![in_locality(1)]).unwrap();
    h.ready([1]);
    let dropped =
        |h: &Harness| matches!(pick(h), PickResult::Drop(s) if s.message().ends_with(": all"));
    let n = h.publishes;
    h.load_report(1, &LoadReport::default());
    assert_eq!(h.publishes, n + 1);
    assert!(dropped(&h));
}

/// The child's timers run through cluster_impl, and what they publish
/// is wrapped: a priority failing over names the picked locality.
#[test]
fn child_timers_run_and_publish_wrapped() {
    let mut h = Harness::new(
        r#"[{"xds_cluster_impl_experimental": {"cluster": "c",
                "childPolicy": [{"priority_experimental": {
                    "children": {
                        "p0": {"config": [{"round_robin": {}}]},
                        "p1": {"config": [{"round_robin": {}}]}},
                    "priorities": ["p0", "p1"]}}]}}]"#,
    );
    let under = |id, p: &str| {
        let mut e = endpoint_under(id, &[p]);
        e.attributes = Attributes::new().with(Locality::new(
            r#"{"region":"r","zone":"z","subZone":""}"#,
            1,
        ));
        e
    };
    h.update(vec![under(1, "p0"), under(2, "p1")]).unwrap();
    let at = h.poll_timeout().expect("a failover timer");
    h.timer_at(at);
    h.ready([2]);
    let p = ready(&h);
    assert_eq!(p.endpoint, 2);
    assert_eq!(p.locality(), Some("{region=r, zone=z, sub_zone=}"));
}
