//! A load reporting (LRS) server for the control plane: it asks each client
//! for the load of some clusters every interval and hands each report to a
//! callback, summed over localities.

use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::Duration;

use futures_core::Stream;
use grpc_compio::codec::Streaming;
use grpc_compio::server::{Call, NamedService, Service};
use grpc_compio::service::CallType;
use grpc_compio::{Request, Response, Status, rt};

use crate::pb::envoy::service::load_stats::v3::load_reporting_service_server::{
    LoadReportingService, LoadReportingServiceServer,
};
use crate::pb::envoy::service::load_stats::v3::{LoadStatsRequest, LoadStatsResponse};

/// One cluster's load in one report, summed over its localities.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ClusterLoad {
    /// The cluster.
    pub cluster: String,
    /// Its EDS service name, if it has one.
    pub service: String,
    /// Calls that succeeded in the interval.
    pub succeeded: u64,
    /// Calls that failed in the interval.
    pub failed: u64,
    /// Calls started in the interval.
    pub issued: u64,
    /// Calls dropped in the interval.
    pub dropped: u64,
}

type OnLoad = Rc<dyn Fn(&ClusterLoad)>;

#[derive(Clone)]
struct Lrs {
    clusters: Rc<[String]>,
    interval: Duration,
    on_load: OnLoad,
}

/// The responses of one LRS stream: the one that sets what to report, then
/// nothing until the stream ends. It owns the task reading the reports, so
/// that task ends with the call.
struct Responses {
    first: Option<LoadStatsResponse>,
    _reader: rt::JoinHandle<()>,
}

impl Stream for Responses {
    type Item = Result<LoadStatsResponse, Status>;
    fn poll_next(mut self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        match self.first.take() {
            Some(r) => Poll::Ready(Some(Ok(r))),
            None => Poll::Pending,
        }
    }
}

impl LoadReportingService for Lrs {
    type StreamLoadStatsStream = Responses;

    async fn stream_load_stats(
        &self,
        request: Request<Streaming<LoadStatsRequest>>,
    ) -> Result<Response<Responses>, Status> {
        let mut requests = request.into_inner();
        let on_load = self.on_load.clone();
        let reader = rt::spawn(async move {
            while let Ok(Some(r)) = requests.message().await {
                for c in r.cluster_stats {
                    let mut load = ClusterLoad {
                        cluster: c.cluster_name,
                        service: c.cluster_service_name,
                        dropped: c.total_dropped_requests,
                        ..ClusterLoad::default()
                    };
                    for l in c.upstream_locality_stats {
                        load.succeeded += l.total_successful_requests;
                        load.failed += l.total_error_requests;
                        load.issued += l.total_issued_requests;
                    }
                    on_load(&load);
                }
            }
        });
        let interval = prost_types::Duration {
            seconds: self.interval.as_secs() as i64,
            nanos: self.interval.subsec_nanos() as i32,
        };
        Ok(Response::new(Responses {
            first: Some(LoadStatsResponse {
                clusters: self.clusters.to_vec(),
                load_reporting_interval: Some(interval),
                ..Default::default()
            }),
            _reader: reader,
        }))
    }
}

/// The LRS service of a control plane: it asks every client for the load
/// of `clusters` each `interval`, and calls `on_load` with each cluster's
/// load in each report. Serve it beside the [`AdsServer`](super::AdsServer)
/// for clusters whose `lrs_server` is `self` (a scenario's `"lrs": true`).
pub struct LrsServer {
    inner: LoadReportingServiceServer<Lrs>,
}

impl LrsServer {
    /// Asks for `clusters` every `interval`.
    pub fn new(
        clusters: impl IntoIterator<Item = String>,
        interval: Duration,
        on_load: impl Fn(&ClusterLoad) + 'static,
    ) -> Self {
        LrsServer {
            inner: LoadReportingServiceServer::new(Lrs {
                clusters: clusters.into_iter().collect(),
                interval,
                on_load: Rc::new(on_load),
            }),
        }
    }
}

impl std::fmt::Debug for LrsServer {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LrsServer").finish_non_exhaustive()
    }
}

impl NamedService for LrsServer {
    const NAME: &'static str = "envoy.service.load_stats.v3.LoadReportingService";
}

impl Service for LrsServer {
    fn call<'a>(&'a self, call: Call) -> impl Future<Output = Status> + 'a {
        self.inner.call(call)
    }

    fn call_type(&self, method: &str) -> Option<CallType> {
        self.inner.call_type(method)
    }
}

#[cfg(test)]
mod tests {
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
                    .add_service(lrs)
                    .serve_with_listener(listener, signal),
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
            fn poll_next(
                mut self: Pin<&mut Self>,
                _: &mut Context<'_>,
            ) -> Poll<Option<Self::Item>> {
                match self.0.pop_front() {
                    Some(r) => Poll::Ready(Some(r)),
                    None => Poll::Pending,
                }
            }
        }
        S(items.into())
    }
}
