//! Load reporting to a fake LRS server, with load counted by the
//! cluster_impl policy. Runs on compio and on compio-sim.

use std::rc::Rc;
use std::time::Duration;

use grpc_compio::client::__internal::{Attributes, Locality, PickResult};
use grpc_compio::rt;

use super::*;
use crate::lb::testing::{Harness, endpoint_under};
use crate::pb::envoy::service::load_stats::v3::LoadStatsResponse;
use crate::testing::*;

const MS: Duration = Duration::from_millis(1);

#[test]
fn reports_cluster_load() {
    rt::test(|| async {
        let fake = Fake::start().await;
        let client = fake.client();
        let mut h = Harness::new(
            r#"[{"xds_cluster_impl_experimental": {"cluster": "c", "lrsLoadReportingServer": {},
                "dropCategories": [{"category": "never", "requestsPerMillion": 0}],
                "childPolicy": [{"round_robin": {}}]}}]"#,
        );
        let mut e = endpoint_under(1, &[]);
        e.attributes = Attributes::new().with(Locality::new(
            r#"{"region":"r","zone":"z","subZone":""}"#,
            1,
        ));
        h.update(vec![e]).unwrap();
        h.ready([1]);
        let lrs = LrsClient::start_with_backoff(&client, h.loads.clone(), 50 * MS);

        let mut s = fake.next_lrs_stream().await;
        let first = s.request().await;
        assert_eq!(first.node.unwrap().id, "test-node");
        // Load before the server's response is not reported.
        if let PickResult::Ready(p) = h.pick_with(&http::Extensions::new()) {
            p.tracker.finish(true);
        }
        s.respond(LoadStatsResponse {
            clusters: vec!["c".into()],
            load_reporting_interval: Some(prost_types::Duration {
                seconds: 0,
                nanos: 200_000_000,
            }),
            ..Default::default()
        });
        // Reports come only once the response is applied: wait for the
        // first (it may be empty), then make calls.
        s.request().await;
        for ok in [true, true, false] {
            match h.pick_with(&http::Extensions::new()) {
                PickResult::Ready(p) => p.tracker.finish(ok),
                other => panic!("{other:?}"),
            }
        }
        // The calls may span reports; add them up.
        let mut totals = (0, 0, 0);
        for _ in 0..50 {
            if totals.2 >= 3 {
                break;
            }
            for c in s.request().await.cluster_stats {
                assert_eq!(c.cluster_name, "c");
                for l in c.upstream_locality_stats {
                    assert_eq!(l.locality.as_ref().unwrap().zone, "z");
                    totals.0 += l.total_successful_requests;
                    totals.1 += l.total_error_requests;
                    totals.2 += l.total_issued_requests;
                }
            }
        }
        assert_eq!(totals, (2, 1, 3));

        // The server restarts: the client reconnects and asks again.
        s.fail();
        let mut s = fake.next_lrs_stream().await;
        assert!(s.request().await.node.is_some());

        drop((lrs, client));
        fake.shutdown().await;
    });
}

/// A stream that cannot reach the server is retried after the default
/// backoff, until it does.
#[test]
fn an_unreachable_server_is_retried() {
    rt::test(|| async {
        let fake = Fake::start().await;
        let gate = Gate::start(fake.addr(), GateMode::Refuse).await;
        let client = client_builder(gate.addr()).build();
        let lrs = LrsClient::start(&client, Rc::new(crate::lb::LoadStore::default()));
        assert_eq!(format!("{lrs:?}"), "LrsClient { .. }");
        // The first stream fails while the gate refuses.
        rt::sleep(200 * MS).await;
        gate.set(GateMode::Pass);
        let mut s = fake.next_lrs_stream().await;
        assert_eq!(s.request().await.node.unwrap().id, "test-node");
        drop((lrs, client, gate));
        fake.shutdown().await;
    });
}

/// The calls' ORCA metrics a cluster propagates go into its load reports
/// (gRFC A64, A85): the top-level ones it names, and its named metrics as
/// `named_metrics.<key>`; the rest stay out.
#[test]
fn reports_propagated_orca_metrics() {
    use grpc_compio::client::lb::LoadReport;
    rt::test(|| async {
        let fake = Fake::start().await;
        let client = fake.client();
        let mut h = Harness::new(
            r#"[{"xds_cluster_impl_experimental": {"cluster": "c", "lrsLoadReportingServer": {},
                "lrsBackendMetricPropagation": {"cpuUtilization": true, "namedMetrics": ["queue"]},
                "childPolicy": [{"round_robin": {}}]}}]"#,
        );
        let mut e = endpoint_under(1, &[]);
        e.attributes = Attributes::new().with(Locality::new(
            r#"{"region":"r","zone":"z","subZone":""}"#,
            1,
        ));
        h.update(vec![e]).unwrap();
        h.ready([1]);
        let lrs = LrsClient::start_with_backoff(&client, h.loads.clone(), 50 * MS);
        let mut s = fake.next_lrs_stream().await;
        s.request().await;
        s.respond(LoadStatsResponse {
            clusters: vec!["c".into()],
            load_reporting_interval: Some(prost_types::Duration {
                seconds: 0,
                nanos: 200_000_000,
            }),
            ..Default::default()
        });
        s.request().await;
        let mut report = LoadReport::default();
        report.cpu_utilization = 0.5;
        report.mem_utilization = 0.7;
        report.named_metrics = Rc::from(vec![(Box::from("queue"), 2.0), (Box::from("other"), 9.0)]);
        h.load_report(1, &report);
        h.load_report(1, &report);
        let (mut cpu, mut named) = ((0, 0.0), Vec::new());
        for _ in 0..50 {
            if cpu.0 >= 2 {
                break;
            }
            for c in s.request().await.cluster_stats {
                for l in c.upstream_locality_stats {
                    assert!(l.mem_utilization.is_none());
                    assert!(l.application_utilization.is_none());
                    if let Some(u) = l.cpu_utilization {
                        cpu.0 += u.num_requests_finished_with_metric;
                        cpu.1 += u.total_metric_value;
                    }
                    named.extend(l.load_metric_stats);
                }
            }
        }
        assert_eq!(cpu, (2, 1.0));
        assert_eq!(named.len(), 1);
        assert_eq!(named[0].metric_name, "named_metrics.queue");
        assert_eq!(named[0].num_requests_finished_with_metric, 2);
        assert_eq!(named[0].total_metric_value, 4.0);
        drop(lrs);
        fake.shutdown().await;
    });
}
