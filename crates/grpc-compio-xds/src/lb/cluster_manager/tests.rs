use super::super::ClusterSelection;
use super::super::testing::{Harness, S, endpoint_under};
use grpc_compio::client::__internal::PickResult;
use grpc_compio::client::lb::LoadReport;

const CM: &str = r#"[{"xds_cluster_manager_experimental": {"children": {
        "cluster:a": {"childPolicy": [{"round_robin": {}}]},
        "cluster:b": {"childPolicy": [{"pick_first": {}}]}
    }}}]"#;

#[test]
fn config_errors() {
    let e = Harness::config_errors(r#"[{"xds_cluster_manager_experimental": {}}]"#);
    assert!(e[0].0.ends_with("children"), "{e:?}");
    let e = Harness::config_errors(
        r#"[{"xds_cluster_manager_experimental": {"children": {"x": {}}}}]"#,
    );
    assert!(e[0].0.ends_with("childPolicy"), "{e:?}");
}

#[test]
fn routes_each_call_to_its_cluster() {
    let mut h = Harness::new(CM);
    h.update(vec![
        endpoint_under(1, &["cluster:a"]),
        endpoint_under(2, &["cluster:a"]),
        endpoint_under(3, &["cluster:b"]),
    ])
    .unwrap();
    h.ready([1, 2, 3]);
    assert!(matches!(h.state(), S::Ready));
    let a: Vec<_> = (0..4).map(|_| h.pick_for("cluster:a")).collect();
    assert!(a.iter().all(|p| matches!(p, Some(1) | Some(2))), "{a:?}");
    assert!(a.contains(&Some(1)) && a.contains(&Some(2)));
    assert_eq!(h.pick_for("cluster:b"), Some(3));
    assert!(h.pick_fails_for("cluster:zzz").contains("unknown cluster"));
    assert!(
        h.pick_fails_without_selection()
            .contains("no cluster selection")
    );
}

#[test]
fn state_is_the_best_child_state() {
    let mut h = Harness::new(CM);
    h.update(vec![
        endpoint_under(1, &["cluster:a"]),
        endpoint_under(3, &["cluster:b"]),
    ])
    .unwrap();
    h.fail([1]);
    assert!(!matches!(h.state(), S::Failure(_)));
    h.fail([3]);
    assert!(matches!(h.state(), S::Failure(_)));
    h.ready([3]);
    assert!(matches!(h.state(), S::Ready));
}

#[test]
fn removed_children_go() {
    let mut h = Harness::new(CM);
    h.update(vec![
        endpoint_under(1, &["cluster:a"]),
        endpoint_under(3, &["cluster:b"]),
    ])
    .unwrap();
    h.ready([1, 3]);
    h.reconfigure(
        r#"[{"xds_cluster_manager_experimental": {"children": {
                "cluster:a": {"childPolicy": [{"round_robin": {}}]}}}}]"#,
        vec![endpoint_under(1, &["cluster:a"])],
    )
    .unwrap();
    assert_eq!(h.pick_for("cluster:a"), Some(1));
    assert!(h.pick_fails_for("cluster:b").contains("unknown cluster"));
}

/// A child that is not an object is rejected by name.
#[test]
fn rejects_a_child_that_is_not_an_object() {
    let e = Harness::config_errors(
        r#"[{"xds_cluster_manager_experimental": {"children": {"cluster:x": 1}}}]"#,
    );
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].0.ends_with("cluster:x"), "{e:?}");
    assert_eq!(e[0].1, "must be an object");
}

/// A call carrying a [`ClusterSelection`] made with its public
/// constructor goes to the child it names.
#[test]
fn a_public_selection_routes_the_call() {
    let sel = ClusterSelection::new("cluster:b");
    assert_eq!(sel.child(), "cluster:b");
    let mut h = Harness::new(CM);
    h.update(vec![endpoint_under(3, &["cluster:b"])]).unwrap();
    h.ready([3]);
    let mut ext = http::Extensions::new();
    ext.insert(sel);
    match h.pick_with(&ext) {
        PickResult::Ready(p) => assert_eq!(p.endpoint, 3),
        other => panic!("{other:?}"),
    }
}

/// With every child idle the manager is idle; exiting idle wakes the
/// children, which connect again.
#[test]
fn idle_children_make_it_idle_until_it_exits_idle() {
    let mut h = Harness::new(
        r#"[{"xds_cluster_manager_experimental": {"children": {
                "cluster:b": {"childPolicy": [{"pick_first": {}}]}}}}]"#,
    );
    h.update(vec![endpoint_under(3, &["cluster:b"])]).unwrap();
    h.ready([3]);
    assert!(matches!(h.state(), S::Ready));
    h.idle([3]);
    assert!(matches!(h.state(), S::Idle), "{:?}", h.state());
    h.take_connects();
    h.exit_idle();
    assert!(matches!(h.state(), S::Connecting), "{:?}", h.state());
    assert_eq!(h.take_connects(), [3]);
}

/// Exiting idle when no child changes publishes nothing.
#[test]
fn exit_idle_without_a_change_publishes_nothing() {
    let mut h = Harness::new(
        r#"[{"xds_cluster_manager_experimental": {"children": {
                "cluster:b": {"childPolicy": [{"pick_first": {}}]}}}}]"#,
    );
    // A connected pick_first has nothing to do.
    h.update(vec![endpoint_under(3, &["cluster:b"])]).unwrap();
    h.ready([3]);
    let before = h.publishes;
    h.exit_idle();
    assert_eq!(h.publishes, before);
}

/// The state of an endpoint no child has publishes nothing.
#[test]
fn an_unknown_endpoints_state_publishes_nothing() {
    let mut h = Harness::new(CM);
    h.update(vec![endpoint_under(1, &["cluster:a"])]).unwrap();
    h.ready([1]);
    let before = h.publishes;
    h.ready([9]);
    assert_eq!(h.publishes, before);
    assert!(matches!(h.state(), S::Ready));
}

/// A load report goes to the endpoint's child; when the child
/// republishes (here a session-aware one, which always does), so does
/// the manager. A report for an endpoint no child has publishes
/// nothing.
#[test]
fn load_reports_reach_the_endpoints_child() {
    let mut h = Harness::new(
        r#"[{"xds_cluster_manager_experimental": {"children": {
                "cluster:a": {"childPolicy": [{"xds_override_host_experimental": {
                    "childPolicy": [{"round_robin": {}}]}}]}}}}]"#,
    );
    h.update(vec![endpoint_under(1, &["cluster:a"])]).unwrap();
    h.ready([1]);
    let before = h.publishes;
    h.load_report(1, &LoadReport::default());
    assert_eq!(h.publishes, before + 1);
    assert_eq!(h.pick_for("cluster:a"), Some(1));
    h.load_report(9, &LoadReport::default());
    assert_eq!(h.publishes, before + 1);
}
