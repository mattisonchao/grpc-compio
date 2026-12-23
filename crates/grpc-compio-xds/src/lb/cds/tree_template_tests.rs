use super::super::testing::{Harness, S, endpoint_under};
use grpc_compio::client::__internal::PickResult;

fn template(cluster: &str) -> String {
    format!(
        r#"[{{"cds_experimental": {{"cluster": "{cluster}", "trees": {{
                "ready": {{"childPolicy": [{{"round_robin": {{}}}}]}},
                "broken": {{"error": "does not exist"}}
            }}}}}}]"#
    )
}

#[test]
fn a_target_runs_its_tree() {
    let mut h = Harness::new(&template("ready"));
    h.update(vec![endpoint_under(1, &[])]).unwrap();
    h.ready([1]);
    assert!(matches!(h.state(), S::Ready));
    assert!(matches!(
        h.pick_with(&http::Extensions::new()),
        PickResult::Ready(_)
    ));
}

#[test]
fn a_failed_target_fails_and_an_unknown_one_waits() {
    let mut h = Harness::new(&template("broken"));
    h.update(vec![]).unwrap();
    assert!(matches!(h.state(), S::Failure(s) if s.message() == "cluster broken: does not exist"));
    let mut h = Harness::new(&template("not-yet"));
    h.update(vec![]).unwrap();
    assert!(matches!(h.state(), S::Connecting));
    assert!(matches!(
        h.pick_with(&http::Extensions::new()),
        PickResult::Queue
    ));
}

#[test]
fn bad_trees() {
    let e = Harness::config_errors(r#"[{"cds_experimental": {"cluster": "c", "trees": 1}}]"#);
    assert!(e[0].0.ends_with("trees"), "{e:?}");
}

/// A tree template whose entry for the cluster is not an object is
/// rejected.
#[test]
fn rejects_a_tree_that_is_not_an_object() {
    let e =
        Harness::config_errors(r#"[{"cds_experimental": {"cluster": "c", "trees": {"c": 1}}}]"#);
    assert_eq!(e.len(), 1, "{e:?}");
    assert!(e[0].0.ends_with("trees"), "{e:?}");
    assert_eq!(e[0].1, "must hold objects");
}
