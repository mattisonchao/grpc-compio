//! The client against a fake management server that runs as a grpc-compio
//! server. Runs on compio and under the deterministic runtime.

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

use super::*;
use crate::pb::envoy::service::discovery::v3::aggregated_discovery_service_server::{
    AggregatedDiscoveryService, AggregatedDiscoveryServiceServer,
};
use crate::pb::envoy::service::discovery::v3::{DeltaDiscoveryRequest, DeltaDiscoveryResponse};
use crate::resource::cluster::tests::eds_cluster;
use crate::resource::listener::RouteSource;
use crate::resource::listener::tests::{hcm_rds, listener_pb};
use crate::resource::testutil::any;
use crate::resource::{Cluster, Listener};

const WAIT: Duration = Duration::from_secs(10);
const DNE: Duration = Duration::from_millis(300);

/// A queue one side pushes to and the other awaits.
struct Queue<T> {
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
    fn push(&self, t: T) {
        self.items.borrow_mut().push_back(t);
        self.wake();
    }

    fn close(&self) {
        *self.closed.borrow_mut() = true;
        self.wake();
    }

    fn wake(&self) {
        if let Some(w) = self.waker.borrow_mut().take() {
            w.wake();
        }
    }

    fn poll_pop(&self, cx: &mut Context<'_>) -> Poll<Option<T>> {
        if let Some(t) = self.items.borrow_mut().pop_front() {
            return Poll::Ready(Some(t));
        }
        if *self.closed.borrow() {
            return Poll::Ready(None);
        }
        *self.waker.borrow_mut() = Some(cx.waker().clone());
        Poll::Pending
    }

    async fn pop(&self) -> T {
        rt::timeout(WAIT, poll_fn(|cx| self.poll_pop(cx)))
            .await
            .expect("an item in time")
            .expect("an open queue")
    }
}

/// The response side of one ADS stream on the fake server.
struct ResponseStream(Rc<Queue<Result<DiscoveryResponse, Status>>>);

impl Stream for ResponseStream {
    type Item = Result<DiscoveryResponse, Status>;
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.0.poll_pop(cx)
    }
}

struct NoDelta;

impl Stream for NoDelta {
    type Item = Result<DeltaDiscoveryResponse, Status>;
    fn poll_next(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        Poll::Ready(None)
    }
}

/// One ADS stream as the fake server sees it.
struct AdsStream {
    requests: Streaming<DiscoveryRequest>,
    responses: Rc<Queue<Result<DiscoveryResponse, Status>>>,
}

impl AdsStream {
    async fn request(&mut self) -> DiscoveryRequest {
        rt::timeout(WAIT, self.requests.message())
            .await
            .expect("a request in time")
            .expect("an OK stream")
            .expect("a request")
    }

    fn respond(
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
    fn fail(&self) {
        self.responses.push(Err(Status::new(
            Code::Unavailable,
            "management server restarting",
        )));
    }
}

#[derive(Clone, Default)]
struct FakeAds {
    streams: Rc<Queue<AdsStream>>,
}

impl AggregatedDiscoveryService for FakeAds {
    type StreamAggregatedResourcesStream = ResponseStream;

    async fn stream_aggregated_resources(
        &self,
        request: Request<Streaming<DiscoveryRequest>>,
    ) -> Result<Response<ResponseStream>, Status> {
        let responses = Rc::new(Queue::default());
        self.streams.push(AdsStream {
            requests: request.into_inner(),
            responses: responses.clone(),
        });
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

struct Fake {
    addr: SocketAddr,
    ads: FakeAds,
    stop: Rc<Queue<()>>,
    serving: rt::JoinHandle<Result<(), grpc_compio::transport::Error>>,
}

impl Fake {
    async fn start() -> Fake {
        let listener = TcpListener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let ads = FakeAds::default();
        let stop = Rc::new(Queue::<()>::default());
        let signal = {
            let stop = stop.clone();
            async move {
                poll_fn(|cx| stop.poll_pop(cx)).await;
            }
        };
        let router =
            Server::builder().add_service(AggregatedDiscoveryServiceServer::new(ads.clone()));
        let serving = rt::spawn(router.serve_with_listener(listener, signal));
        Fake {
            addr,
            ads,
            stop,
            serving,
        }
    }

    fn client(&self) -> XdsClient {
        let bootstrap = Bootstrap::from_json(&format!(
            r#"{{
                "xds_servers": [{{"server_uri": "{}", "channel_creds": [{{"type": "insecure"}}]}}],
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

    async fn next_stream(&self) -> AdsStream {
        self.ads.streams.pop().await
    }

    async fn shutdown(self) {
        self.stop.close();
        self.ads.streams.close();
        let _ = rt::timeout(WAIT, self.serving).await;
    }
}

fn listener(name: &str, route: &str) -> prost_types::Any {
    any(
        "envoy.config.listener.v3.Listener",
        &listener_pb(name, &hcm_rds(route)),
    )
}

fn bad_listener(name: &str) -> prost_types::Any {
    any(
        "envoy.config.listener.v3.Listener",
        &crate::pb::envoy::config::listener::v3::Listener {
            name: name.into(),
            ..Default::default()
        },
    )
}

fn cluster(name: &str) -> prost_types::Any {
    any("envoy.config.cluster.v3.Cluster", &eds_cluster(name, ""))
}

async fn update<T: XdsResource>(w: &mut ResourceWatch<T>) -> WatchUpdate<T> {
    rt::timeout(WAIT, w.next())
        .await
        .expect("an update in time")
        .expect("an open watch")
}

async fn resource<T: XdsResource>(w: &mut ResourceWatch<T>) -> Rc<T> {
    match update(w).await {
        WatchUpdate::Resource(r) => r,
        other => panic!("expected a resource, got {other:?}"),
    }
}

fn route_of(l: Rc<Listener>) -> String {
    match &l.http_connection_manager.route_config {
        RouteSource::Rds(r) => r.clone(),
        other => panic!("{other:?}"),
    }
}

const LDS: ResourceType = ResourceType::Listener;
const CDS: ResourceType = ResourceType::Cluster;

#[test]
fn ack_nack_and_versions() {
    rt::test(|| async {
        let fake = Fake::start().await;
        let client = fake.client();
        let mut w = client.watch::<Listener>("l1");
        let mut s = fake.next_stream().await;

        let r = s.request().await;
        assert_eq!(r.type_url, LDS.type_url());
        assert_eq!(r.resource_names, vec!["l1"]);
        assert_eq!(r.version_info, "");
        assert_eq!(r.response_nonce, "");
        let node = r.node.expect("the node in the first request");
        assert_eq!(node.id, "test-node");
        assert_eq!(node.user_agent_name, "grpc-compio");
        assert!(
            node.client_features
                .iter()
                .any(|f| f == "xds.config.resource-in-sotw")
        );
        assert!(node.metadata.unwrap().fields.contains_key("k"));

        s.respond(LDS, "1", "a", vec![listener("l1", "route-1")]);
        assert_eq!(route_of(resource(&mut w).await), "route-1");
        let ack = s.request().await;
        assert_eq!(
            (ack.version_info.as_str(), ack.response_nonce.as_str()),
            ("1", "a")
        );
        assert!(ack.error_detail.is_none());
        assert!(ack.node.is_none());

        // An invalid version is NACKed with the last good version; the
        // watcher hears the error and keeps the old resource.
        s.respond(LDS, "2", "b", vec![bad_listener("l1")]);
        match update(&mut w).await {
            WatchUpdate::Error(e) => assert!(e.message().contains("no api_listener"), "{e}"),
            other => panic!("{other:?}"),
        }
        let nack = s.request().await;
        assert_eq!(
            (nack.version_info.as_str(), nack.response_nonce.as_str()),
            ("1", "b")
        );
        let detail = nack.error_detail.expect("a NACK");
        assert_eq!(detail.code, Code::InvalidArgument as i32);
        assert!(detail.message.contains("l1"), "{}", detail.message);

        s.respond(LDS, "3", "c", vec![listener("l1", "route-3")]);
        assert_eq!(route_of(resource(&mut w).await), "route-3");
        let ack = s.request().await;
        assert_eq!(
            (ack.version_info.as_str(), ack.response_nonce.as_str()),
            ("3", "c")
        );
        assert!(ack.error_detail.is_none());

        drop(w);
        drop(client);
        fake.shutdown().await;
    });
}

#[test]
fn does_not_exist() {
    rt::test(|| async {
        let fake = Fake::start().await;
        let client = fake.client();

        // Never answered: reported after the timeout.
        let mut missing = client.watch::<Listener>("missing");
        let mut s = fake.next_stream().await;
        s.request().await;
        let started = rt::now();
        assert!(matches!(
            update(&mut missing).await,
            WatchUpdate::DoesNotExist
        ));
        assert!(rt::now() - started >= DNE - Duration::from_millis(50));

        // Deleted: an LDS response without it.
        let mut l1 = client.watch::<Listener>("l1");
        assert_eq!(s.request().await.resource_names, vec!["l1", "missing"]);
        s.respond(LDS, "1", "a", vec![listener("l1", "r")]);
        resource(&mut l1).await;
        s.request().await;
        s.respond(LDS, "2", "b", vec![]);
        assert!(matches!(update(&mut l1).await, WatchUpdate::DoesNotExist));
        s.request().await;

        // Back again.
        s.respond(LDS, "3", "c", vec![listener("l1", "r")]);
        resource(&mut l1).await;

        drop((missing, l1, client));
        fake.shutdown().await;
    });
}

#[test]
fn reconnect_and_resubscribe() {
    rt::test(|| async {
        let fake = Fake::start().await;
        let client = fake.client();
        let mut l = client.watch::<Listener>("l1");
        let mut c = client.watch::<Cluster>("c1");
        let mut s = fake.next_stream().await;
        assert_eq!(s.request().await.type_url, LDS.type_url());
        assert_eq!(s.request().await.type_url, CDS.type_url());
        s.respond(LDS, "7", "a", vec![listener("l1", "r")]);
        resource(&mut l).await;
        s.request().await;
        s.respond(CDS, "9", "b", vec![cluster("c1")]);
        assert_eq!(resource(&mut c).await.name, "c1");
        s.request().await;

        // The stream breaks: watchers hear it, and the client reconnects
        // and asks for everything again with the versions it has.
        s.fail();
        assert!(matches!(update(&mut l).await, WatchUpdate::Error(_)));
        assert!(matches!(update(&mut c).await, WatchUpdate::Error(_)));
        let mut s = fake.next_stream().await;
        let lds = s.request().await;
        assert_eq!(lds.type_url, LDS.type_url());
        assert_eq!(lds.resource_names, vec!["l1"]);
        assert_eq!(lds.version_info, "7");
        assert_eq!(lds.response_nonce, "");
        assert!(lds.node.is_some());
        let cds = s.request().await;
        assert_eq!(cds.type_url, CDS.type_url());
        assert_eq!(cds.resource_names, vec!["c1"]);
        assert_eq!(cds.version_info, "9");

        // The new stream delivers updates; an unchanged resource is not
        // delivered again.
        s.respond(LDS, "8", "c", vec![listener("l1", "r")]);
        assert_eq!(s.request().await.version_info, "8");
        s.respond(LDS, "9", "d", vec![listener("l1", "r2")]);
        assert_eq!(route_of(resource(&mut l).await), "r2");

        // Twice in a row works too.
        s.request().await;
        s.fail();
        assert!(matches!(update(&mut l).await, WatchUpdate::Error(_)));
        let mut s = fake.next_stream().await;
        assert_eq!(s.request().await.version_info, "9");

        drop((l, c, client));
        fake.shutdown().await;
    });
}

#[test]
fn multiple_watchers_and_unsubscribe() {
    rt::test(|| async {
        let fake = Fake::start().await;
        let client = fake.client();
        let mut w1 = client.watch::<Listener>("l1");
        let mut w2 = client.watch::<Listener>("l1");
        let mut s = fake.next_stream().await;
        assert_eq!(s.request().await.resource_names, vec!["l1"]);
        s.respond(LDS, "1", "a", vec![listener("l1", "r")]);
        let a = resource(&mut w1).await;
        let b = resource(&mut w2).await;
        assert!(Rc::ptr_eq(&a, &b));
        s.request().await;

        // A late watcher gets the cached resource without a request.
        let mut w3 = client.watch::<Listener>("l1");
        assert!(Rc::ptr_eq(&resource(&mut w3).await, &a));

        // Dropping one of several watchers changes nothing on the wire: the
        // next request is the one for l2.
        drop(w1);
        let w4 = client.watch::<Listener>("l2");
        assert_eq!(s.request().await.resource_names, vec!["l1", "l2"]);

        // Updates still reach the remaining watchers.
        s.respond(LDS, "2", "b", vec![listener("l1", "r2")]);
        assert_eq!(route_of(resource(&mut w2).await), "r2");
        assert_eq!(route_of(resource(&mut w3).await), "r2");
        s.request().await;

        // The last watcher of l1 leaves: l1 is unsubscribed.
        drop(w2);
        drop(w3);
        let r = s.request().await;
        assert_eq!(r.resource_names, vec!["l2"]);
        assert_eq!(
            (r.version_info.as_str(), r.response_nonce.as_str()),
            ("2", "b")
        );
        drop(w4);
        assert!(s.request().await.resource_names.is_empty());

        drop(client);
        fake.shutdown().await;
    });
}

#[test]
fn authorities() {
    rt::test(|| async {
        let fake = Fake::start().await;
        let client = fake.client();

        let mut unknown =
            client.watch::<Listener>("xdstp://unknown/envoy.config.listener.v3.Listener/x");
        match update(&mut unknown).await {
            WatchUpdate::Error(e) => assert!(e.message().contains("not in the bootstrap"), "{e}"),
            other => panic!("{other:?}"),
        }

        // A known authority without servers of its own uses the default
        // server.
        let name = "xdstp://known/envoy.config.listener.v3.Listener/x";
        let mut w = client.watch::<Listener>(name);
        let mut s = fake.next_stream().await;
        assert_eq!(s.request().await.resource_names, vec![name]);
        s.respond(LDS, "1", "a", vec![listener(name, "r")]);
        assert_eq!(resource(&mut w).await.name, name);

        drop((unknown, w, client));
        fake.shutdown().await;
    });
}
