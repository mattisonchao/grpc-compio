use super::super::testing::{Harness, S, endpoint_under};
use grpc_compio::client::__internal::PickResult;
use grpc_compio::client::lb::LoadReport;

#[test]
fn delegates_to_its_tree() {
    let mut h = Harness::new(
        r#"[{"cds_experimental": {"cluster": "c", "childPolicy": [{"round_robin": {}}]}}]"#,
    );
    h.update(vec![endpoint_under(1, &[]), endpoint_under(2, &[])])
        .unwrap();
    h.ready([1, 2]);
    assert!(matches!(h.state(), S::Ready));
    assert!(matches!(
        h.pick_with(&http::Extensions::new()),
        PickResult::Ready(_)
    ));
}

#[test]
fn fails_with_the_cluster_error() {
    let mut h =
        Harness::new(r#"[{"cds_experimental": {"cluster": "c", "error": "does not exist"}}]"#);
    h.update(vec![]).unwrap();
    match h.state() {
        S::Failure(s) => assert_eq!(s.message(), "cluster c: does not exist"),
        other => panic!("{other:?}"),
    }
}

#[test]
fn config_errors() {
    let e = Harness::config_errors(r#"[{"cds_experimental": {"childPolicy": []}}]"#);
    assert!(e.iter().any(|(f, _)| f.ends_with("cluster")), "{e:?}");
    let e = Harness::config_errors(r#"[{"cds_experimental": {"cluster": "c"}}]"#);
    assert!(e.iter().any(|(f, _)| f.ends_with("childPolicy")), "{e:?}");
}

/// A cluster name that is not a string is rejected.
#[test]
fn rejects_a_cluster_that_is_not_a_string() {
    let e = Harness::config_errors(
        r#"[{"cds_experimental": {"cluster": 1, "childPolicy": [{"round_robin": {}}]}}]"#,
    );
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].0.ends_with("cluster"), "{e:?}");
    assert_eq!(e[0].1, "must be a string");
}

/// Exiting idle reaches the tree: an idle pick_first connects again.
#[test]
fn exit_idle_reaches_its_tree() {
    let mut h = Harness::new(
        r#"[{"cds_experimental": {"cluster": "c", "childPolicy": [{"pick_first": {}}]}}]"#,
    );
    h.update(vec![endpoint_under(1, &[])]).unwrap();
    h.ready([1]);
    h.idle([1]);
    assert!(matches!(h.state(), S::Idle), "{:?}", h.state());
    h.take_connects();
    h.exit_idle();
    assert!(matches!(h.state(), S::Connecting), "{:?}", h.state());
    assert_eq!(h.take_connects(), [1]);
}

/// Load reports reach the tree: a session-aware tree republishes.
#[test]
fn load_reports_reach_its_tree() {
    let mut h = Harness::new(
        r#"[{"cds_experimental": {"cluster": "c", "childPolicy": [
                {"xds_override_host_experimental": {"childPolicy": [{"round_robin": {}}]}}]}}]"#,
    );
    h.update(vec![endpoint_under(1, &[])]).unwrap();
    h.ready([1]);
    let before = h.publishes;
    h.load_report(1, &LoadReport::default());
    assert_eq!(h.publishes, before + 1);
    assert!(matches!(h.state(), S::Ready));
}

/// The tree's timers run through cds: a priority that does not
/// connect in time fails over to the next one.
#[test]
fn its_trees_timers_run() {
    let mut h = Harness::new(
        r#"[{"cds_experimental": {"cluster": "c", "childPolicy": [{"priority_experimental": {
                "children": {
                    "p0": {"config": [{"round_robin": {}}]},
                    "p1": {"config": [{"round_robin": {}}]}},
                "priorities": ["p0", "p1"]}}]}}]"#,
    );
    h.update(vec![endpoint_under(1, &["p0"]), endpoint_under(2, &["p1"])])
        .unwrap();
    let at = h.poll_timeout().expect("a failover timer");
    h.timer_at(at);
    h.ready([2]);
    assert!(matches!(h.state(), S::Ready), "{:?}", h.state());
    assert!(matches!(
        h.pick_with(&http::Extensions::new()),
        PickResult::Ready(p) if p.endpoint == 2
    ));
}
