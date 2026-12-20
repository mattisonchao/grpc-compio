//! A fake management server for tests, running as a grpc-compio server:
//! scripted (the test reads each request and writes each response) or
//! serving a store of resources by itself.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use futures_core::Stream;
use grpc_compio::codec::Streaming;
use grpc_compio::rt;
use grpc_compio::transport::{Listener as TcpListener, ListenerOptions, Server};
use grpc_compio::{Code, Request, Response, Status};

use crate::bootstrap::Bootstrap;
use crate::client::XdsClient;
pub(crate) use crate::control_plane::Store;
use crate::pb::envoy::service::discovery::v3::aggregated_discovery_service_server::{
    AggregatedDiscoveryService, AggregatedDiscoveryServiceServer,
};
use crate::pb::envoy::service::discovery::v3::{
    DeltaDiscoveryRequest, DeltaDiscoveryResponse, DiscoveryRequest, DiscoveryResponse,
};
use crate::resource::ResourceType;
use crate::resource::cluster::tests::eds_cluster;
use crate::resource::listener::tests::{hcm_rds, listener_pb};
use crate::resource::testutil::any;

pub(crate) const WAIT: Duration = Duration::from_secs(10);
pub(crate) const DNE: Duration = Duration::from_millis(300);

/// A queue one side pushes to and the other awaits.
pub(crate) struct Queue<T> {
    items: RefCell<VecDeque<T>>,
    waker: RefCell<Option<Waker>>,
    closed: RefCell<bool>,
}

impl<T> Default for Queue<T> {
    fn default() -> Self {
        Queue {
            items: RefCell::new(VecDeque::new()),
            waker: RefCell::new(None),
            closed: RefCell::new(false),
        }
    }
}

impl<T> Queue<T> {
    pub(crate) fn push(&self, t: T) {
        self.items.borrow_mut().push_back(t);
        self.wake();
    }

    pub(crate) fn close(&self) {
        *self.closed.borrow_mut() = true;
        self.wake();
    }

    fn wake(&self) {
        if let Some(w) = self.waker.borrow_mut().take() {
            w.wake();
        }
    }

    pub(crate) fn poll_pop(&self, cx: &mut Context<'_>) -> Poll<Option<T>> {
        if let Some(t) = self.items.borrow_mut().pop_front() {
            return Poll::Ready(Some(t));
        }
        if *self.closed.borrow() {
            return Poll::Ready(None);
        }
        *self.waker.borrow_mut() = Some(cx.waker().clone());
        Poll::Pending
    }

    pub(crate) async fn pop(&self) -> T {
        rt::timeout(WAIT, poll_fn(|cx| self.poll_pop(cx)))
            .await
            .expect("an item in time")
            .expect("an open queue")
    }
}

/// The response side of one ADS stream on the fake server.
pub(crate) struct ResponseStream(Rc<Queue<Result<DiscoveryResponse, Status>>>);

impl Stream for ResponseStream {
    type Item = Result<DiscoveryResponse, Status>;
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_pop(cx)
    }
}

pub(crate) struct NoDelta;

impl Stream for NoDelta {
    type Item = Result<DeltaDiscoveryResponse, Status>;
    fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(None)
    }
}

/// One ADS stream as the fake server sees it.
pub(crate) struct AdsStream {
    requests: Streaming<DiscoveryRequest>,
    responses: Rc<Queue<Result<DiscoveryResponse, Status>>>,
}

impl AdsStream {
    pub(crate) async fn request(&mut self) -> DiscoveryRequest {
        rt::timeout(WAIT, self.requests.message())
            .await
            .expect("a request in time")
            .expect("an OK stream")
            .expect("a request")
    }

    pub(crate) fn respond(
        &self,
        ty: ResourceType,
        version: &str,
        nonce: &str,
        resources: Vec<prost_types::Any>,
    ) {
        self.responses.push(Ok(DiscoveryResponse {
            version_info: version.into(),
            resources,
            type_url: ty.type_url().into(),
            nonce: nonce.into(),
            ..Default::default()
        }));
    }

    /// Ends the stream with an error, as a restarting server would.
    pub(crate) fn fail(&self) {
        self.responses.push(Err(Status::new(
            Code::Unavailable,
            "management server restarting",
        )));
    }
}

#[derive(Clone, Default)]
pub(crate) struct FakeAds {
    streams: Rc<Queue<AdsStream>>,
    /// When set, every stream is served from this store.
    store: Option<Rc<Store>>,
}

impl AggregatedDiscoveryService for FakeAds {
    type StreamAggregatedResourcesStream = ResponseStream;

    async fn stream_aggregated_resources(
        &self,
        request: Request<Streaming<DiscoveryRequest>>,
    ) -> Result<Response<ResponseStream>, Status> {
        let responses = Rc::new(Queue::default());
        let stream = AdsStream {
            requests: request.into_inner(),
            responses: responses.clone(),
        };
        match &self.store {
            Some(store) => {
                let AdsStream {
                    requests,
                    responses,
                } = stream;
                rt::spawn(crate::control_plane::serve_stream(
                    requests,
                    move |r| responses.push(Ok(r)),
                    store.clone(),
                ))
                .detach()
            }
            None => self.streams.push(stream),
        }
        Ok(Response::new(ResponseStream(responses)))
    }

    type DeltaAggregatedResourcesStream = NoDelta;

    async fn delta_aggregated_resources(
        &self,
        _: Request<Streaming<DeltaDiscoveryRequest>>,
    ) -> Result<Response<NoDelta>, Status> {
        Err(Status::new(Code::Unimplemented, "SotW only"))
    }
}

pub(crate) struct Fake {
    pub(crate) addr: SocketAddr,
    ads: FakeAds,
    lrs: FakeLrs,
    stop: Rc<Queue<()>>,
    serving: rt::JoinHandle<Result<(), grpc_compio::transport::Error>>,
}

impl Fake {
    /// A scripted server: the test reads requests and writes responses.
    pub(crate) async fn start() -> Fake {
        Self::start_with(None).await
    }

    /// A server that serves `store` by itself.
    pub(crate) async fn serving(store: Rc<Store>) -> Fake {
        Self::start_with(Some(store)).await
    }

    async fn start_with(store: Option<Rc<Store>>) -> Fake {
        let listener = TcpListener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let ads = FakeAds {
            store,
            ..FakeAds::default()
        };
        let stop = Rc::new(Queue::<()>::default());
        let signal = {
            let stop = stop.clone();
            async move {
                poll_fn(|cx| stop.poll_pop(cx)).await;
            }
        };
        let lrs = FakeLrs::default();
        let router = Server::builder()
            .add_service(AggregatedDiscoveryServiceServer::new(ads.clone()))
            .add_service(LoadReportingServiceServer::new(lrs.clone()));
        let serving = rt::spawn(router.serve_with_listener(listener, signal));
        Fake {
            addr,
            ads,
            lrs,
            stop,
            serving,
        }
    }

    /// The address it listens on.
    pub(crate) fn addr(&self) -> SocketAddr {
        self.addr
    }

    pub(crate) fn client(&self) -> XdsClient {
        self.client_with_features(&[])
    }

    /// A client whose bootstrap lists `features` for this server.
    pub(crate) fn client_with_features(&self, features: &[&str]) -> XdsClient {
        let features = serde_json::to_string(features).expect("strings");
        let bootstrap = Bootstrap::from_json(&format!(
            r#"{{
                "xds_servers": [{{"server_uri": "{}", "channel_creds": [{{"type": "insecure"}}],
                                  "server_features": {features}}}],
                "node": {{"id": "test-node", "metadata": {{"k": "v"}}}},
                "authorities": {{"known": {{}}}}
            }}"#,
            self.addr
        ))
        .unwrap();
        XdsClient::builder(bootstrap)
            .does_not_exist_timeout(DNE)
            .initial_reconnect_backoff(Duration::from_millis(50))
            .build()
    }

    pub(crate) async fn next_stream(&self) -> AdsStream {
        self.ads.streams.pop().await
    }

    pub(crate) async fn shutdown(self) {
        self.stop.close();
        self.ads.streams.close();
        let _ = rt::timeout(WAIT, self.serving).await;
    }
}

pub(crate) fn listener(name: &str, route: &str) -> prost_types::Any {
    any(
        "envoy.config.listener.v3.Listener",
        &listener_pb(name, &hcm_rds(route)),
    )
}

pub(crate) fn bad_listener(name: &str) -> prost_types::Any {
    any(
        "envoy.config.listener.v3.Listener",
        &crate::pb::envoy::config::listener::v3::Listener {
            name: name.into(),
            ..Default::default()
        },
    )
}

pub(crate) fn cluster(name: &str) -> prost_types::Any {
    any("envoy.config.cluster.v3.Cluster", &eds_cluster(name, ""))
}

/// A route configuration with one virtual host for every domain, sending
/// `prefix` to `cluster` for each `(prefix, cluster)`.
pub(crate) fn route_config(name: &str, routes: &[(&str, &str)]) -> prost_types::Any {
    use crate::pb::envoy::config::route::v3 as r;
    let routes = routes
        .iter()
        .map(|(prefix, cluster)| r::Route {
            r#match: Some(r::RouteMatch {
                path_specifier: Some(r::route_match::PathSpecifier::Prefix((*prefix).into())),
                ..Default::default()
            }),
            action: Some(r::route::Action::Route(r::RouteAction {
                cluster_specifier: Some(r::route_action::ClusterSpecifier::Cluster(
                    (*cluster).into(),
                )),
                ..Default::default()
            })),
            ..Default::default()
        })
        .collect();
    any(
        "envoy.config.route.v3.RouteConfiguration",
        &r::RouteConfiguration {
            name: name.into(),
            virtual_hosts: vec![r::VirtualHost {
                name: "vh".into(),
                domains: vec!["*".into()],
                routes,
                ..Default::default()
            }],
            ..Default::default()
        },
    )
}

/// An aggregate cluster over `children`.
pub(crate) fn aggregate_cluster(name: &str, children: &[&str]) -> prost_types::Any {
    use crate::pb::envoy::config::cluster::v3 as c;
    any(
        "envoy.config.cluster.v3.Cluster",
        &c::Cluster {
            name: name.into(),
            cluster_discovery_type: Some(c::cluster::ClusterDiscoveryType::ClusterType(
                c::cluster::CustomClusterType {
                    name: "envoy.clusters.aggregate".into(),
                    typed_config: Some(any(
                        "envoy.extensions.clusters.aggregate.v3.ClusterConfig",
                        &crate::pb::envoy::extensions::clusters::aggregate::v3::ClusterConfig {
                            clusters: children.iter().map(|s| s.to_string()).collect(),
                        },
                    )),
                },
            )),
            ..Default::default()
        },
    )
}

/// Endpoints of one locality at priority 0.
pub(crate) fn endpoints(name: &str, addrs: &[&str]) -> prost_types::Any {
    use crate::resource::endpoint::tests::{cla, lb_endpoint, locality};
    let eps = addrs
        .iter()
        .map(|a| {
            let sa: SocketAddr = a.parse().unwrap();
            lb_endpoint(&sa.ip().to_string(), u32::from(sa.port()))
        })
        .collect();
    any(
        "envoy.config.endpoint.v3.ClusterLoadAssignment",
        &cla(name, vec![locality("z", 0, 1, eps)]),
    )
}

use crate::pb::envoy::service::load_stats::v3::load_reporting_service_server::{
    LoadReportingService, LoadReportingServiceServer,
};
use crate::pb::envoy::service::load_stats::v3::{LoadStatsRequest, LoadStatsResponse};

/// One LRS stream as the fake server sees it.
pub(crate) struct LrsStream {
    requests: Streaming<LoadStatsRequest>,
    responses: Rc<Queue<Result<LoadStatsResponse, Status>>>,
}

impl LrsStream {
    pub(crate) async fn request(&mut self) -> LoadStatsRequest {
        rt::timeout(WAIT, self.requests.message())
            .await
            .expect("an LRS request in time")
            .expect("an OK stream")
            .expect("a request")
    }

    pub(crate) fn respond(&self, r: LoadStatsResponse) {
        self.responses.push(Ok(r));
    }

    pub(crate) fn fail(&self) {
        self.responses
            .push(Err(Status::new(Code::Unavailable, "LRS server restarting")));
    }
}

pub(crate) struct LrsResponses(Rc<Queue<Result<LoadStatsResponse, Status>>>);

impl Stream for LrsResponses {
    type Item = Result<LoadStatsResponse, Status>;
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_pop(cx)
    }
}

#[derive(Clone, Default)]
pub(crate) struct FakeLrs {
    streams: Rc<Queue<LrsStream>>,
}

impl LoadReportingService for FakeLrs {
    type StreamLoadStatsStream = LrsResponses;

    async fn stream_load_stats(
        &self,
        request: Request<Streaming<LoadStatsRequest>>,
    ) -> Result<Response<LrsResponses>, Status> {
        let responses = Rc::new(Queue::default());
        self.streams.push(LrsStream {
            requests: request.into_inner(),
            responses: responses.clone(),
        });
        Ok(Response::new(LrsResponses(responses)))
    }
}

impl Fake {
    pub(crate) async fn next_lrs_stream(&self) -> LrsStream {
        self.lrs.streams.pop().await
    }
}

/// A LOGICAL_DNS cluster for `host:port`.
pub(crate) fn dns_cluster(name: &str, host: &str, port: u32) -> prost_types::Any {
    use crate::pb::envoy::config::cluster::v3 as c;
    use crate::resource::endpoint::tests::{cla, lb_endpoint, locality};
    let mut cl = eds_cluster(name, "");
    cl.cluster_discovery_type = Some(c::cluster::ClusterDiscoveryType::Type(
        c::cluster::DiscoveryType::LogicalDns as i32,
    ));
    cl.eds_cluster_config = None;
    cl.load_assignment = Some(cla(
        name,
        vec![locality("z", 0, 1, vec![lb_endpoint(host, port)])],
    ));
    any("envoy.config.cluster.v3.Cluster", &cl)
}
