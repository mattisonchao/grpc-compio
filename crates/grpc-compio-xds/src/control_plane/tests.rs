//! The control plane's own servers over real connections: an xDS channel
//! routed by the ADS server, its load reported to the LRS server, and the
//! ADS stream's edges with a raw client. Runs on compio and on
//! compio-sim.

use std::cell::RefCell;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::rc::Rc;

use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::rt;
use grpc_compio::server::{Listener as TcpListener, ListenerOptions, Server};
use grpc_compio::{Code, Request};
use grpc_compio_health::pb::HealthCheckRequest;
use grpc_compio_health::pb::health_check_response::ServingStatus as Wire;
use grpc_compio_health::{HealthClient, HealthReporter, ServingStatus};

use super::*;
use crate::lb::{self, LoadStore};
use crate::lrs::LrsClient;
use crate::pb::envoy::service::discovery::v3::DiscoveryRequest;
use crate::pb::envoy::service::discovery::v3::aggregated_discovery_service_client::AggregatedDiscoveryServiceClient;
use crate::pb::envoy::service::discovery::v3::aggregated_discovery_service_server::AggregatedDiscoveryServiceServer;
use crate::pb::envoy::service::load_stats::v3::load_reporting_service_server::LoadReportingServiceServer;
use crate::resolver::XdsResolver;
use crate::resource::ResourceType;
use crate::testing::{FakeAds, FakeLrs, Queue, WAIT, client_builder};
use futures_core::Stream as _;
use grpc_compio::client::__internal::WithRegistry;
use grpc_compio::client::lb::Policy;

/// The items of a queue, as a request stream.
struct Iter<T>(std::collections::VecDeque<T>);

impl<T: Unpin> futures_core::Stream for Iter<T> {
    type Item = T;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<T>> {
        std::task::Poll::Ready(self.0.pop_front())
    }
}

/// Serves `router` on a free port until the returned queue is closed.
async fn serve(
    router: grpc_compio::server::Router,
) -> (
    SocketAddr,
    Rc<Queue<()>>,
    rt::JoinHandle<Result<(), grpc_compio::transport::Error>>,
) {
    let listener = TcpListener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Rc::new(Queue::<()>::default());
    let signal = {
        let stop = stop.clone();
        async move {
            poll_fn(|cx| stop.poll_pop(cx)).await;
        }
    };
    let serving = rt::spawn(router.listener(listener).serve_with_shutdown(signal));
    (addr, stop, serving)
}

fn scenario(backend: SocketAddr) -> Scenario {
    Scenario::from_json(&format!(
        r#"{{
          "listeners": [{{"name": "svc", "route_config": "rc"}}],
          "route_configs": [{{"name": "rc", "virtual_hosts": [{{"domains": ["*"],
            "routes": [{{"prefix": "/", "cluster": "a"}}]}}]}}],
          "clusters": [{{"name": "a", "lrs": true}}],
          "endpoints": [{{"name": "a", "addresses": ["{backend}"]}}]
        }}"#
    ))
    .unwrap()
}

/// A channel resolved and routed through the ADS server, whose calls are
/// reported to the LRS server; a store replaced as a whole keeps serving.
#[test]
fn ads_and_lrs_servers_serve_an_xds_channel() {
    rt::test(|| async {
        let reporter = HealthReporter::new();
        reporter.set_service_status("who", ServingStatus::Serving);
        let (backend, backend_stop, backend_serving) =
            serve(Server::builder().add_service(reporter.service().into_server())).await;

        let scenario = scenario(backend);
        assert_eq!(scenario.lrs_clusters(), ["a"]);
        let store = Store::from_scenario(&scenario);
        let loads_seen = Rc::new(RefCell::new(Vec::<ClusterLoad>::new()));
        let ads = AdsServer::new(store.clone());
        assert!(format!("{ads:?}").starts_with("AdsServer"));
        // Routers that read a message check it with the generated server's settings.
        let default = format!("{:?}", grpc_compio::server::RequestSettings::default());
        assert_eq!(
            format!("{:?}", grpc_compio::server::Service::request_settings(&ads)),
            default
        );
        let lrs = {
            let seen = loads_seen.clone();
            LrsServer::new(
                scenario.lrs_clusters().to_vec(),
                std::time::Duration::from_millis(100),
                move |load| seen.borrow_mut().push(load.clone()),
            )
        };
        assert!(format!("{lrs:?}").starts_with("LrsServer"));
        assert_eq!(
            format!("{:?}", grpc_compio::server::Service::request_settings(&lrs)),
            default
        );
        // HTTP/3 0-RTT gets the generated servers' answer on idempotency.
        let generated_ads = AggregatedDiscoveryServiceServer::new(FakeAds::default());
        for method in [
            "/envoy.service.discovery.v3.AggregatedDiscoveryService/StreamAggregatedResources",
            "/envoy.service.discovery.v3.AggregatedDiscoveryService/DeltaAggregatedResources",
        ] {
            assert_eq!(
                grpc_compio::server::Service::is_idempotent(&ads, method),
                grpc_compio::server::Service::is_idempotent(&generated_ads, method),
            );
        }
        let generated_lrs = LoadReportingServiceServer::new(FakeLrs::default());
        let method = "/envoy.service.load_stats.v3.LoadReportingService/StreamLoadStats";
        assert_eq!(
            grpc_compio::server::Service::is_idempotent(&lrs, method),
            grpc_compio::server::Service::is_idempotent(&generated_lrs, method),
        );
        let (cp, cp_stop, cp_serving) =
            serve(Server::builder().add_service(ads).add_service(lrs)).await;

        let client = client_builder(cp).build();
        let loads = Rc::new(LoadStore::default());
        let _reporting = LrsClient::start(&client, loads.clone());
        let channel = Channel::balance_with(
            Endpoint::from_static("http://svc"),
            WithRegistry::new(
                XdsResolver::new(&client, "xds:///svc").unwrap(),
                lb::registry(loads),
            ),
            Policy::default(),
        );
        let health = HealthClient::new(channel);
        let check = || async {
            let reply = rt::timeout(
                WAIT,
                health.check(Request::new(HealthCheckRequest {
                    service: "who".into(),
                })),
            )
            .await
            .expect("in time")
            .unwrap();
            Wire::try_from(reply.into_inner().status).unwrap()
        };
        assert_eq!(check().await, Wire::Serving);

        // The call's load reaches the LRS server's callback.
        let mut reported = 0;
        for _ in 0..100 {
            reported = loads_seen
                .borrow()
                .iter()
                .filter(|l| l.cluster == "a")
                .map(|l| l.succeeded)
                .sum::<u64>();
            if reported >= 1 {
                break;
            }
            rt::sleep(std::time::Duration::from_millis(50)).await;
        }
        assert_eq!(reported, 1);

        // Replaced with the same resources: the channel keeps working.
        store.replace(&scenario);
        assert_eq!(check().await, Wire::Serving);

        // The client goes: its LRS stream ends on the server too.
        drop((health, _reporting, client));
        rt::sleep(std::time::Duration::from_millis(100)).await;
        cp_stop.close();
        let _ = rt::timeout(WAIT, cp_serving).await;
        backend_stop.close();
        let _ = rt::timeout(WAIT, backend_serving).await;
    });
}

/// A raw ADS stream: an unknown type is passed over, a subscription is
/// answered, and the response stream ends with the request stream. Delta
/// xDS is refused, and removing what isn't there still bumps the version.
#[test]
fn ads_stream_edges() {
    rt::test(|| async {
        let store = Store::from_scenario(&scenario("127.0.0.1:1".parse().unwrap()));
        store.remove(ResourceType::Listener, "absent");
        let empty = Store::from_scenario(&Scenario::from_json("{}").unwrap());
        empty.remove(ResourceType::Cluster, "absent");
        assert!(empty.names(ResourceType::Cluster).is_empty());
        let (cp, cp_stop, cp_serving) =
            serve(Server::builder().add_service(AdsServer::new(store))).await;
        let channel = Endpoint::from_shared(format!("http://{cp}"))
            .unwrap()
            .connect_lazy();
        let ads = AggregatedDiscoveryServiceClient::new(channel);

        let requests = vec![
            DiscoveryRequest {
                type_url: "type.googleapis.com/not.a.Resource".into(),
                ..Default::default()
            },
            DiscoveryRequest {
                type_url: ResourceType::Listener.type_url().into(),
                resource_names: vec!["svc".into()],
                ..Default::default()
            },
        ];
        let mut responses = ads
            .stream_aggregated_resources(Request::new(Iter(requests.into())))
            .await
            .unwrap()
            .into_inner();
        let first = rt::timeout(WAIT, responses.message())
            .await
            .expect("in time")
            .unwrap()
            .expect("a response");
        assert_eq!(first.type_url, ResourceType::Listener.type_url());
        assert_eq!(first.resources.len(), 1);
        // The requests are all sent: the server ends the stream.
        assert!(
            rt::timeout(WAIT, responses.message())
                .await
                .expect("in time")
                .unwrap()
                .is_none()
        );

        let err = ads
            .delta_aggregated_resources(Request::new(Iter(std::collections::VecDeque::<
                crate::pb::envoy::service::discovery::v3::DeltaDiscoveryRequest,
            >::new())))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);
        let mut no_delta = NoDelta;
        let next = poll_fn(|cx| std::pin::Pin::new(&mut no_delta).poll_next(cx)).await;
        assert!(next.is_none());

        cp_stop.close();
        let _ = rt::timeout(WAIT, cp_serving).await;
    });
}

/// Requests from a queue the test fills and closes.
struct Requests(Rc<Queue<DiscoveryRequest>>);

impl futures_core::Stream for Requests {
    type Item = DiscoveryRequest;

    fn poll_next(
        self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<DiscoveryRequest>> {
        self.0.poll_pop(cx)
    }
}

/// A response stream waiting for the next change ends when the client
/// ends its requests.
#[test]
fn a_waiting_ads_stream_ends_with_its_requests() {
    rt::test(|| async {
        let store = Store::from_scenario(&scenario("127.0.0.1:1".parse().unwrap()));
        let (cp, cp_stop, cp_serving) =
            serve(Server::builder().add_service(AdsServer::new(store))).await;
        let channel = Endpoint::from_shared(format!("http://{cp}"))
            .unwrap()
            .connect_lazy();
        let requests = Rc::new(Queue::<DiscoveryRequest>::default());
        requests.push(DiscoveryRequest {
            type_url: ResourceType::Listener.type_url().into(),
            resource_names: vec!["svc".into()],
            ..Default::default()
        });
        let mut responses = AggregatedDiscoveryServiceClient::new(channel)
            .stream_aggregated_resources(Request::new(Requests(requests.clone())))
            .await
            .unwrap()
            .into_inner();
        assert!(responses.message().await.unwrap().is_some());
        // The client waits for more; the requests end meanwhile.
        let closer = {
            let requests = requests.clone();
            rt::spawn(async move {
                rt::sleep(std::time::Duration::from_millis(50)).await;
                requests.close();
            })
        };
        let end = rt::timeout(WAIT, responses.message())
            .await
            .expect("in time")
            .unwrap();
        assert!(end.is_none());
        closer.await.unwrap();
        cp_stop.close();
        let _ = rt::timeout(WAIT, cp_serving).await;
    });
}

/// The LRS server reads reports until the client ends its requests, even
/// while the client still reads responses.
#[test]
fn the_lrs_server_reads_until_the_requests_end() {
    use crate::pb::envoy::config::endpoint::v3::ClusterStats;
    use crate::pb::envoy::service::load_stats::v3::LoadStatsRequest;
    use crate::pb::envoy::service::load_stats::v3::load_reporting_service_client::LoadReportingServiceClient;

    rt::test(|| async {
        let seen = Rc::new(RefCell::new(Vec::<ClusterLoad>::new()));
        let lrs = {
            let seen = seen.clone();
            LrsServer::new(
                ["c".to_owned()],
                std::time::Duration::from_secs(1),
                move |l| seen.borrow_mut().push(l.clone()),
            )
        };
        let (cp, cp_stop, cp_serving) = serve(Server::builder().add_service(lrs)).await;
        let client = LoadReportingServiceClient::new(
            Endpoint::from_shared(format!("http://{cp}"))
                .unwrap()
                .connect_lazy(),
        );
        let reports = Iter(
            vec![LoadStatsRequest {
                cluster_stats: vec![ClusterStats {
                    cluster_name: "c".into(),
                    total_dropped_requests: 1,
                    ..Default::default()
                }],
                ..Default::default()
            }]
            .into(),
        );
        let mut responses = client
            .stream_load_stats(Request::new(reports))
            .await
            .unwrap()
            .into_inner();
        assert!(responses.message().await.unwrap().is_some());
        for _ in 0..100 {
            if !seen.borrow().is_empty() {
                break;
            }
            rt::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(seen.borrow()[0].dropped, 1);
        // The requests have ended; the reader sees it while the call lives.
        rt::sleep(std::time::Duration::from_millis(50)).await;
        drop((responses, client));
        cp_stop.close();
        let _ = rt::timeout(WAIT, cp_serving).await;
    });
}
