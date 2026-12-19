//! Load reporting to a fake LRS server, with load counted by the
//! cluster_impl policy. Runs on compio and under the deterministic runtime.

use std::time::Duration;

use grpc_compio::client::lb::{Attributes, Locality, PickResult};
use grpc_compio::rt;

use super::*;
use crate::lb::testing::{Harness, endpoint_under};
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
        // Give the response time to arrive before the next calls.
        rt::sleep(50 * MS).await;
        for ok in [true, true, false] {
            match h.pick_with(&http::Extensions::new()) {
                PickResult::Ready(p) => p.tracker.finish(ok),
                other => panic!("{other:?}"),
            }
        }
        let report = loop {
            let r = s.request().await;
            if !r.cluster_stats.is_empty() {
                break r;
            }
        };
        let c = &report.cluster_stats[0];
        assert_eq!(c.cluster_name, "c");
        let l = &c.upstream_locality_stats[0];
        assert_eq!(l.locality.as_ref().unwrap().zone, "z");
        assert_eq!(
            (
                l.total_successful_requests,
                l.total_error_requests,
                l.total_issued_requests
            ),
            (2, 1, 3)
        );

        // The server restarts: the client reconnects and asks again.
        s.fail();
        let mut s = fake.next_lrs_stream().await;
        assert!(s.request().await.node.is_some());

        drop((lrs, client));
        fake.shutdown().await;
    });
}
