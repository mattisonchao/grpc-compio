//! Load reporting to a fake LRS server, with load counted by the
//! cluster_impl policy. Runs on compio and under the deterministic runtime.

use std::time::Duration;

use grpc_compio::client::lb::{Attributes, Locality, PickResult};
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
