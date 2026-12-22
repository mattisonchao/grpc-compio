use std::cell::RefCell;

use super::*;
use crate::pb::envoy::config::endpoint::v3::{ClusterStats, UpstreamLocalityStats};
use crate::pb::envoy::service::load_stats::v3::load_reporting_service_client::LoadReportingServiceClient;
use grpc_compio::client::Endpoint;
use grpc_compio::server::{Listener, ListenerOptions, Server};

#[test]
fn asks_for_the_clusters_and_sums_each_report() {
    rt::test(|| async {
        let seen = Rc::new(RefCell::new(Vec::new()));
        let lrs = {
            let seen = seen.clone();
            LrsServer::new(["c".to_owned()], Duration::from_secs(1), move |l| {
                seen.borrow_mut().push(l.clone())
            })
        };
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Rc::new(crate::testing::Queue::<()>::default());
        let signal = {
            let stop = stop.clone();
            async move {
                std::future::poll_fn(|cx| stop.poll_pop(cx)).await;
            }
        };
        let serving = rt::spawn(
            Server::builder()
                .listener(listener)
                .add_service(lrs)
                .serve_with_shutdown(signal),
        );
        let client = LoadReportingServiceClient::new(
            Endpoint::from_shared(format!("http://{addr}"))
                .unwrap()
                .connect_lazy(),
        );
        let locality = |ok, err, issued| UpstreamLocalityStats {
            total_successful_requests: ok,
            total_error_requests: err,
            total_issued_requests: issued,
            ..Default::default()
        };
        let reports = pending_after(vec![
            LoadStatsRequest::default(),
            LoadStatsRequest {
                cluster_stats: vec![ClusterStats {
                    cluster_name: "c".into(),
                    total_dropped_requests: 2,
                    upstream_locality_stats: vec![locality(3, 1, 4), locality(5, 0, 5)],
                    ..Default::default()
                }],
                ..Default::default()
            },
        ]);
        let mut responses = client
            .stream_load_stats(Request::new(reports))
            .await
            .unwrap()
            .into_inner();
        let first = responses.message().await.unwrap().unwrap();
        assert_eq!(first.clusters, ["c"]);
        assert_eq!(first.load_reporting_interval.unwrap().seconds, 1);
        for _ in 0..100 {
            if !seen.borrow().is_empty() {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            *seen.borrow(),
            [ClusterLoad {
                cluster: "c".into(),
                service: String::new(),
                succeeded: 8,
                failed: 1,
                issued: 9,
                dropped: 2,
            }]
        );
        drop((responses, client));
        stop.close();
        let _ = rt::timeout(crate::testing::WAIT, serving).await;
    });
}

/// A stream of `items`, then pending (the client keeps the stream open).
fn pending_after(items: Vec<LoadStatsRequest>) -> impl Stream<Item = LoadStatsRequest> {
    struct S(std::collections::VecDeque<LoadStatsRequest>);
    impl Stream for S {
        type Item = LoadStatsRequest;
        fn poll_next(mut self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
            match self.0.pop_front() {
                Some(r) => Poll::Ready(Some(r)),
                None => Poll::Pending,
            }
        }
    }
    S(items.into())
}
