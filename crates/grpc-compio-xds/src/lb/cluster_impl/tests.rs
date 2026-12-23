use grpc_compio::client::__internal::{Attributes, EndpointState, Picked};

use super::super::testing::{Harness, S, endpoint_under};
use super::*;

fn in_locality(id: EndpointId, name: &str) -> EndpointState {
    let mut e = endpoint_under(id, &[]);
    e.attributes = Attributes::new().with(Locality::new(name, 1));
    e
}

fn config(extra: &str) -> String {
    format!(
        r#"[{{"xds_cluster_impl_experimental": {{"cluster": "c", "edsServiceName": "svc",
                {extra} "childPolicy": [{{"round_robin": {{}}}}]}}}}]"#
    )
}

fn pick(h: &Harness) -> Result<Picked, String> {
    match h.pick_with(&http::Extensions::new()) {
        PickResult::Ready(p) => Ok(p),
        PickResult::Fail(s) | PickResult::Drop(s) => Err(s.message().to_owned()),
        other => panic!("{other:?}"),
    }
}

/// ORCA reports count per locality only when load is reported, as the
/// propagation says; the legacy mode keeps every named metric under its
/// own name, and a malformed propagation is a config error.
#[test]
fn orca_reports_count_per_locality() {
    let mut report = LoadReport::default();
    report.cpu_utilization = 0.25;
    report.named_metrics = Rc::from(vec![(Box::from("q"), 1.5)]);
    let legacy = MetricPropagation::legacy().to_json();
    let mut h = Harness::new(&config(&format!(
        r#""lrsLoadReportingServer": {{}}, "lrsBackendMetricPropagation": {legacy},"#
    )));
    h.update(vec![in_locality(1, "l")]).unwrap();
    h.load_report(1, &report);
    // An endpoint without a locality counts nowhere.
    h.load_report(9, &report);
    let s = h.loads.take();
    let l = &s[0].localities["l"];
    assert_eq!(l.named_metrics["q"].requests, 1);
    assert_eq!(l.named_metrics["q"].total, 1.5);
    assert_eq!(l.cpu_utilization, MetricStats::default());

    // Without load reporting, nothing is counted.
    let mut h = Harness::new(&config(&format!(
        r#""lrsBackendMetricPropagation": {legacy},"#
    )));
    h.update(vec![in_locality(1, "l")]).unwrap();
    h.load_report(1, &report);
    assert!(h.loads.take().is_empty());

    let e = Harness::config_errors(&config(r#""lrsBackendMetricPropagation": [],"#));
    assert!(
        e.iter()
            .any(|(f, _)| f.ends_with("lrsBackendMetricPropagation")),
        "{e:?}"
    );
}

/// A85: each utilization the propagation names counts on its own, and
/// named metrics go under `named_metrics.<key>` only when listed.
#[test]
fn orca_utilizations_count_as_propagated() {
    let mut report = LoadReport::default();
    report.cpu_utilization = 0.25;
    report.mem_utilization = 0.5;
    report.application_utilization = 0.75;
    report.named_metrics = Rc::from(vec![(Box::from("q"), 1.5), (Box::from("x"), 2.0)]);
    let names = [
        "cpu_utilization",
        "mem_utilization",
        "application_utilization",
        "named_metrics.q",
    ]
    .map(str::to_owned);
    let propagation = MetricPropagation::parse(&names).to_json();
    let mut h = Harness::new(&config(&format!(
        r#""lrsLoadReportingServer": {{}}, "lrsBackendMetricPropagation": {propagation},"#
    )));
    h.update(vec![in_locality(1, "l")]).unwrap();
    h.load_report(1, &report);
    h.load_report(1, &report);
    let s = h.loads.take();
    let l = &s[0].localities["l"];
    assert_eq!(
        (l.cpu_utilization.requests, l.cpu_utilization.total),
        (2, 0.5)
    );
    assert_eq!(
        (l.mem_utilization.requests, l.mem_utilization.total),
        (2, 1.0)
    );
    assert_eq!(
        (
            l.application_utilization.requests,
            l.application_utilization.total
        ),
        (2, 1.5)
    );
    assert_eq!(
        l.named_metrics.keys().collect::<Vec<_>>(),
        ["named_metrics.q"]
    );
    assert_eq!(l.named_metrics["named_metrics.q"].total, 3.0);
}

#[test]
fn a_rewriting_route_names_the_picked_endpoints_hostname() {
    let named = |id, hostname: &str| {
        let mut e = endpoint_under(id, &[]);
        e.attributes = Attributes::new().with(Hostname(Rc::from(hostname)));
        e
    };
    let mut h = Harness::new(&config(""));
    // 2 has no hostname; 3's is not a valid authority.
    h.update(vec![
        named(1, "one.example:8443"),
        endpoint_under(2, &[]),
        named(3, "not a host"),
    ])
    .unwrap();
    h.ready([1, 2, 3]);
    let authorities = |ext: &http::Extensions| {
        let mut seen = BTreeMap::new();
        for _ in 0..6 {
            let PickResult::Ready(p) = h.pick_with(ext) else {
                panic!("not ready")
            };
            seen.insert(p.endpoint, p.authority().map(|a| a.to_string()));
        }
        seen
    };
    let mut rewrite = http::Extensions::new();
    rewrite.insert(AutoHostRewrite);
    assert_eq!(
        authorities(&rewrite),
        BTreeMap::from([
            (1, Some("one.example:8443".to_owned())),
            (2, None),
            (3, None)
        ])
    );
    // A route that does not ask keeps every call's authority.
    assert_eq!(
        authorities(&http::Extensions::new()),
        BTreeMap::from([(1, None), (2, None), (3, None)])
    );
}

#[test]
fn circuit_breaking() {
    let mut h = Harness::new(&config(
        r#""maxConcurrentRequests": 2, "lrsLoadReportingServer": {},"#,
    ));
    h.update(vec![in_locality(1, "a"), in_locality(2, "b")])
        .unwrap();
    h.ready([1, 2]);
    assert!(matches!(h.state(), S::Ready));
    let p1 = pick(&h).unwrap();
    let p2 = pick(&h).unwrap();
    assert!(pick(&h).unwrap_err().contains("in flight, its limit"));
    p1.tracker.finish(true);
    let p3 = pick(&h).unwrap();
    p2.tracker.finish(false);
    p3.tracker.finish(true);

    let stats = h.loads.take();
    assert_eq!(stats.len(), 1);
    let s = &stats[0];
    assert_eq!(
        (s.cluster.as_str(), s.eds_service_name.as_str()),
        ("c", "svc")
    );
    assert_eq!(s.uncategorized_drops, 1);
    let total: (u64, u64, u64) = s.localities.values().fold((0, 0, 0), |a, l| {
        (a.0 + l.succeeded, a.1 + l.errored, a.2 + l.issued)
    });
    assert_eq!(total, (2, 1, 3));
    assert!(s.localities.values().all(|l| l.in_progress == 0));
    // Taken: the next report starts from zero.
    assert!(h.loads.take().is_empty());
}

#[test]
fn in_progress_calls_stay_reported() {
    let mut h = Harness::new(&config(r#""lrsLoadReportingServer": {},"#));
    h.update(vec![in_locality(1, "a")]).unwrap();
    h.ready([1]);
    let open = pick(&h).unwrap();
    let s = h.loads.take();
    assert_eq!(s[0].localities["a"].in_progress, 1);
    assert_eq!(s[0].localities["a"].issued, 1);
    let s = h.loads.take();
    assert_eq!(s[0].localities["a"].in_progress, 1);
    assert_eq!(s[0].localities["a"].issued, 0);
    open.tracker.finish(true);
    assert_eq!(h.loads.take()[0].localities["a"].succeeded, 1);
}

#[test]
fn drops() {
    let mut h = Harness::new(&config(
        r#""lrsLoadReportingServer": {}, "dropCategories": [
                {"category": "lb", "requestsPerMillion": 300000},
                {"category": "all", "requestsPerMillion": 1000000}],"#,
    ));
    h.update(vec![in_locality(1, "a")]).unwrap();
    h.ready([1]);
    let mut lb = 0;
    for _ in 0..1000 {
        let e = pick(&h).unwrap_err();
        if e.ends_with(": lb") {
            lb += 1;
        } else {
            assert!(e.ends_with(": all"), "{e}");
        }
    }
    assert!((220..380).contains(&lb), "{lb}");
    let s = &h.loads.take()[0];
    assert_eq!(s.drops["lb"], lb);
    assert_eq!(s.drops["all"], 1000 - lb);
}

#[test]
fn no_load_reporting_counts_nothing() {
    let mut h = Harness::new(&config(
        r#""dropCategories": [{"category": "x", "requestsPerMillion": 1000000}],"#,
    ));
    h.update(vec![in_locality(1, "a")]).unwrap();
    h.ready([1]);
    assert!(pick(&h).is_err());
    assert!(h.loads.take().is_empty());
}

#[test]
fn config_errors() {
    let e = Harness::config_errors(
        r#"[{"xds_cluster_impl_experimental": {"cluster": "c",
                "dropCategories": [{"category": "x", "requestsPerMillion": 2000000}],
                "maxConcurrentRequests": -1, "lrsLoadReportingServer": 1,
                "childPolicy": [{"round_robin": {}}]}}]"#,
    );
    let fields: Vec<_> = e.iter().map(|(f, _)| f.as_str()).collect();
    assert!(
        fields.iter().any(|f| f.ends_with("dropCategories[0]")),
        "{e:?}"
    );
    assert!(
        fields.iter().any(|f| f.ends_with("maxConcurrentRequests")),
        "{e:?}"
    );
    assert!(
        fields.iter().any(|f| f.ends_with("lrsLoadReportingServer")),
        "{e:?}"
    );
}
