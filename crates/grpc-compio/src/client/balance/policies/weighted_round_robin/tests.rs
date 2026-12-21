use super::super::testing::{Harness, S, config, config_errors, endpoints, failure};
use super::*;

const WRR: &str = r#"[{"weighted_round_robin": {}}]"#;

fn parsed(json: &str) -> Config {
    config(json)
        .as_any()
        .downcast_ref::<Config>()
        .unwrap()
        .clone()
}

fn report(qps: f64, cpu: f64) -> LoadReport {
    LoadReport {
        qps,
        cpu_utilization: cpu,
        ..LoadReport::default()
    }
}

#[test]
fn config_defaults_and_bounds() {
    let c = parsed(WRR);
    assert_eq!(c.oob_reporting_period, None);
    assert_eq!(c.blackout_period, Duration::from_secs(10));
    assert_eq!(c.weight_expiration_period, Duration::from_secs(180));
    assert_eq!(c.weight_update_period, Duration::from_secs(1));
    assert_eq!(c.error_utilization_penalty, 1.0);
    let c = parsed(
        r#"[{"weighted_round_robin": {"enableOobLoadReport": true, "oobReportingPeriod": "5s",
            "weightUpdatePeriod": "0.01s", "errorUtilizationPenalty": 0.5}}]"#,
    );
    assert_eq!(c.oob_reporting_period, Some(Duration::from_secs(5)));
    assert_eq!(c.weight_update_period, MIN_WEIGHT_UPDATE_PERIOD);
    assert_eq!(c.error_utilization_penalty, 0.5);
    assert_eq!(
        config_errors(r#"[{"weighted_round_robin": {"errorUtilizationPenalty": -1}}]"#)[0].0,
        "loadBalancingConfig[0].weighted_round_robin.errorUtilizationPenalty"
    );
    assert_eq!(
        config_errors(r#"[{"weighted_round_robin": {"blackoutPeriod": "x"}}]"#)[0].0,
        "loadBalancingConfig[0].weighted_round_robin.blackoutPeriod"
    );
}

fn ready_harness(json: &str, n: u64) -> Harness {
    let mut h = Harness::new(json);
    h.update(endpoints(1..=n)).unwrap();
    h.ready(1..=n);
    h
}

#[test]
fn without_weights_it_is_round_robin() {
    let h = ready_harness(WRR, 3);
    let spread = h.spread(300);
    assert_eq!(
        spread.values().copied().collect::<Vec<_>>(),
        [100, 100, 100]
    );
}

#[test]
fn weights_apply_after_blackout_and_update_period() {
    let mut h = ready_harness(WRR, 2);
    // qps / utilization: 100 and 300.
    h.report(1, report(100.0, 1.0));
    h.report(2, report(300.0, 1.0));
    h.advance(Duration::from_secs(5));
    // In blackout: still even.
    let s = h.spread(400);
    assert_eq!(s[&1], 200);
    // Keep reporting; after 10s of reports the weights count.
    h.advance(Duration::from_secs(5));
    h.report(1, report(100.0, 1.0));
    h.report(2, report(300.0, 1.0));
    h.advance(Duration::from_secs(1));
    let s = h.spread(400);
    assert_eq!((s[&1], s[&2]), (100, 300));
}

#[test]
fn weights_expire_without_reports() {
    let config =
        r#"[{"weighted_round_robin": {"blackoutPeriod": "0s", "weightExpirationPeriod": "60s"}}]"#;
    let mut h = ready_harness(config, 2);
    h.report(1, report(100.0, 1.0));
    h.report(2, report(300.0, 1.0));
    h.advance(Duration::from_secs(1));
    assert_eq!(h.spread(400)[&1], 100);
    h.advance(Duration::from_secs(60));
    assert_eq!(h.spread(400)[&1], 200);
}

#[test]
fn unknown_weights_get_the_mean() {
    let config = r#"[{"weighted_round_robin": {"blackoutPeriod": "0s"}}]"#;
    let mut h = ready_harness(config, 3);
    h.report(1, report(100.0, 1.0));
    h.report(2, report(300.0, 1.0));
    h.advance(Duration::from_secs(1));
    // Endpoint 3 weighs the mean, 200.
    let s = h.spread(600);
    assert_eq!((s[&1], s[&2], s[&3]), (100, 300, 200));
}

#[test]
fn error_rate_penalty_and_application_utilization() {
    let config =
        r#"[{"weighted_round_robin": {"blackoutPeriod": "0s", "errorUtilizationPenalty": 2.0}}]"#;
    let mut h = ready_harness(config, 2);
    // 100 / (0.5 + 50/100 * 2) = 100 / 1.5.
    h.report(
        1,
        LoadReport {
            qps: 100.0,
            eps: 50.0,
            cpu_utilization: 0.9,
            application_utilization: 0.5,
            ..LoadReport::default()
        },
    );
    // 200 / 3 = 100 / 1.5: the same weight.
    h.report(2, report(200.0, 3.0));
    h.advance(Duration::from_secs(1));
    let s = h.spread(400);
    assert_eq!((s[&1], s[&2]), (200, 200));
    // Reports without qps or utilization are ignored.
    h.report(2, report(0.0, 1.0));
    h.report(2, report(10.0, 0.0));
    h.advance(Duration::from_secs(1));
    assert_eq!(h.spread(400)[&2], 200);
}

#[test]
fn reconnecting_restarts_the_blackout() {
    let config = r#"[{"weighted_round_robin": {"blackoutPeriod": "10s"}}]"#;
    let mut h = ready_harness(config, 2);
    for _ in 0..11 {
        h.report(1, report(100.0, 1.0));
        h.report(2, report(300.0, 1.0));
        h.advance(Duration::from_secs(1));
    }
    assert_eq!(h.spread(400)[&1], 100);
    h.set(2, failure("lost"));
    h.set(2, SubchannelState::Ready);
    h.report(1, report(100.0, 1.0));
    h.report(2, report(300.0, 1.0));
    h.advance(Duration::from_secs(1));
    // Endpoint 2 is in blackout again: only one usable weight.
    assert_eq!(h.spread(400)[&1], 200);
}

#[test]
fn edf_interleaves_by_weight() {
    let mut rng = Rng::new(1);
    let edf = Edf::new(vec![10, 20], &[1.0, 2.0], &mut rng);
    let md = crate::metadata::MetadataMap::new();
    let extensions = http::Extensions::new();
    let args = PickArgs::new("/a/b", &md, &extensions);
    let picks: Vec<EndpointId> = (0..30)
        .map(|_| match edf.pick(&args) {
            PickResult::Ready(p) => p.endpoint,
            other => panic!("{other:?}"),
        })
        .collect();
    // Every window of three picks has endpoint 20 twice, give or take
    // one at the start.
    for w in picks[3..].chunks(3) {
        let n = w.iter().filter(|&&e| e == 20).count();
        assert!((1..=3).contains(&n), "{picks:?}");
    }
    assert_eq!(picks.iter().filter(|&&e| e == 20).count(), 20);
}

#[test]
fn timer_runs_only_while_ready() {
    let mut h = Harness::new(WRR);
    h.update(endpoints([1])).unwrap();
    assert_eq!(h.lb.poll_timeout(), None);
    h.ready([1]);
    assert_eq!(h.lb.poll_timeout(), Some(h.now + Duration::from_secs(1)));
    h.set(1, failure("x"));
    assert_eq!(h.lb.poll_timeout(), None);
    assert_eq!(h.state(), S::Failure("x".into()));
}

#[test]
fn records_scheduler_updates() {
    use std::sync::Arc;

    use crate::metrics::{MetricsScope, TestRecorder};

    let recorder = Arc::new(TestRecorder::default());
    let ctx = BuildContext::detached(1)
        .with_metrics(MetricsScope::new(recorder.clone(), "dns:///svc:443"))
        .with_locality("{region=r, zone=z, sub_zone=s}")
        .with_label(crate::metrics::BACKEND_SERVICE, "cluster-a");
    let config =
        r#"[{"weighted_round_robin": {"blackoutPeriod": "2s", "weightExpirationPeriod": "5s"}}]"#;
    let mut h = Harness::with_context(config, &ctx);
    h.update(endpoints(1..=2)).unwrap();
    h.ready(1..=2);
    recorder.take();
    let [fallback, not_yet, stale, weights] = [
        "grpc.lb.wrr.rr_fallback",
        "grpc.lb.wrr.endpoint_weight_not_yet_usable",
        "grpc.lb.wrr.endpoint_weight_stale",
        "grpc.lb.wrr.endpoint_weights",
    ];
    let values = |name: &str| -> Vec<f64> { recorder.of(name).iter().map(|r| r.value).collect() };

    // Reports start: in blackout, so not yet usable, and round_robin.
    h.report(1, report(100.0, 1.0));
    h.report(2, report(300.0, 1.0));
    h.advance(Duration::from_secs(1));
    assert_eq!(values(fallback), [1.0]);
    assert_eq!(values(not_yet), [2.0]);
    assert!(values(stale).is_empty());
    assert_eq!(values(weights), [0.0, 0.0]);
    let records = recorder.take();
    assert!(records.iter().all(|r| r.labels == ["dns:///svc:443"]));
    assert!(
        records
            .iter()
            .all(|r| r.optional_labels == ["{region=r, zone=z, sub_zone=s}", "cluster-a"])
    );

    // Past the blackout: both weights are usable.
    h.report(1, report(100.0, 1.0));
    h.report(2, report(300.0, 1.0));
    h.advance(Duration::from_secs(2));
    recorder.take();
    h.advance(Duration::from_secs(1));
    assert!(values(fallback).is_empty());
    assert!(values(not_yet).is_empty());
    assert_eq!(values(weights), [100.0, 300.0]);
    recorder.take();

    // No more reports: past the expiration both are stale, and it falls
    // back to round_robin again.
    h.advance(Duration::from_secs(5));
    recorder.take();
    h.advance(Duration::from_secs(1));
    assert_eq!(values(fallback), [1.0]);
    assert_eq!(values(stale), [2.0]);
    assert_eq!(values(weights), [0.0, 0.0]);
}

#[test]
fn weighted_target_children_record_their_locality() {
    use std::sync::Arc;

    use super::super::testing::endpoint_at;
    use crate::metrics::{MetricsScope, TestRecorder};

    let recorder = Arc::new(TestRecorder::default());
    let ctx =
        BuildContext::detached(1).with_metrics(MetricsScope::new(recorder.clone(), "xds:///svc"));
    let name = r#"{"region":"r","zone":"z","subZone":"s"}"#;
    let config = format!(
        r#"[{{"weighted_target_experimental": {{"targets": {{
            {}: {{"weight": 1, "childPolicy": [{{"weighted_round_robin": {{}}}}]}},
            "plain": {{"weight": 1, "childPolicy": [{{"weighted_round_robin": {{}}}}]}}
        }}}}}}]"#,
        serde_json::to_string(name).unwrap()
    );
    let mut h = Harness::with_context(&config, &ctx);
    h.update(vec![endpoint_at(1, &[name]), endpoint_at(2, &["plain"])])
        .unwrap();
    h.ready([1, 2]);
    let mut localities: Vec<String> = recorder
        .of("grpc.lb.wrr.rr_fallback")
        .into_iter()
        .map(|r| r.optional_labels[0].clone())
        .collect();
    localities.sort();
    localities.dedup();
    assert_eq!(localities, ["plain", "{region=r, zone=z, sub_zone=s}"]);
}

#[test]
fn utilization_from_the_metrics_named() {
    let report = LoadReport {
        cpu_utilization: 0.5,
        mem_utilization: 0.8,
        application_utilization: 0.0,
        utilization: Rc::from([("gpu".into(), 0.9), ("nan".into(), f64::NAN)]),
        named_metrics: Rc::from([("foo.bar".into(), 1.5), ("zero".into(), 0.0)]),
        ..LoadReport::default()
    };
    let names = |list: &[&str]| -> Vec<Box<str>> { list.iter().map(|n| (*n).into()).collect() };
    // The largest of those present, positive and not NaN.
    assert_eq!(
        utilization(&report, &names(&["mem_utilization", "utilization.gpu"])),
        0.9
    );
    // The first dot splits: the key is `foo.bar`.
    assert_eq!(
        utilization(
            &report,
            &names(&["named_metrics.foo.bar", "cpu_utilization"])
        ),
        1.5
    );
    // Nothing usable: gRFC A58's choice (CPU, without an application
    // utilization).
    let none = names(&[
        "utilization.nan",
        "named_metrics.zero",
        "named_metrics.missing",
        "request_cost.x",
        "rps_fractional",
        "application_utilization",
    ]);
    assert_eq!(utilization(&report, &none), 0.5);
    assert_eq!(utilization(&report, &[]), 0.5);
    let app = LoadReport {
        application_utilization: 0.3,
        ..report.clone()
    };
    assert_eq!(utilization(&app, &[]), 0.3);
    assert_eq!(utilization(&app, &names(&["application_utilization"])), 0.3);
}

#[test]
fn metric_names_for_computing_utilization() {
    let parse = |json: &str| {
        let config: Value = serde_json::from_str(json).unwrap();
        let mut errors = Errors::default();
        let names = metric_names(config.as_object().unwrap(), "c", &mut errors);
        (
            names,
            errors
                .iter()
                .map(|(f, e)| format!("{f}: {e}"))
                .collect::<Vec<_>>(),
        )
    };
    let (names, _) = parse(r#"{"metricNamesForComputingUtilization": ["a", "b.c"]}"#);
    assert_eq!(&*names.unwrap(), [Box::from("a"), Box::from("b.c")]);
    assert!(parse("{}").0.unwrap().is_empty());
    let (names, errors) = parse(r#"{"metricNamesForComputingUtilization": [1]}"#);
    assert!(names.is_none());
    assert_eq!(errors.len(), 1, "{errors:?}");
    // Off without GRPC_EXPERIMENTAL_WRR_CUSTOM_METRICS (tests don't set
    // it): the field is ignored.
    assert!(!custom_metrics_enabled());
    let parsed = config(
        r#"[{"weighted_round_robin": {"metricNamesForComputingUtilization": ["mem_utilization"]}}]"#,
    );
    let c = parsed.as_any().downcast_ref::<Config>().unwrap();
    assert!(c.metric_names.is_empty());
}

#[test]
fn experiment_environment_variables_read_as_cpp_does() {
    assert!(!experiment_enabled(None, false));
    assert!(experiment_enabled(None, true));
    for on in ["true", "TRUE", "Yes", "yes", "1"] {
        assert!(experiment_enabled(Some(on), false), "{on}");
    }
    for off in ["false", "No", "0", "", "on", "2", "truthy"] {
        assert!(!experiment_enabled(Some(off), true), "{off}");
    }
}

/// Queue entries are equal when due at the same time for the same
/// endpoint.
#[test]
fn queue_entries_compare_by_deadline_then_index() {
    let due = |deadline, index| Due { deadline, index };
    assert!(due(1.0, 0) == due(1.0, 0));
    assert!(due(1.0, 0) != due(1.0, 1));
    assert!(due(1.0, 0) != due(2.0, 0));
}
