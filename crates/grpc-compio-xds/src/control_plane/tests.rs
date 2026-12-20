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
use crate::resolver::XdsResolver;
use crate::resource::ResourceType;
use crate::testing::{Queue, WAIT, client_builder};
use futures_core::Stream as _;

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
    let serving = rt::spawn(router.serve_with_listener(listener, signal));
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
        let lrs = {
            let seen = loads_seen.clone();
            LrsServer::new(
                scenario.lrs_clusters().to_vec(),
                std::time::Duration::from_millis(100),
                move |load| seen.borrow_mut().push(load.clone()),
            )
        };
        assert!(format!("{lrs:?}").starts_with("LrsServer"));
        let (cp, cp_stop, cp_serving) =
            serve(Server::builder().add_service(ads).add_service(lrs)).await;

        let client = client_builder(cp).build();
        let loads = Rc::new(LoadStore::default());
        let _reporting = LrsClient::start(&client, loads.clone());
        let channel = Channel::balanced(
            Endpoint::from_static("http://svc"),
            XdsResolver::new(&client, "xds:///svc").unwrap(),
        )
        .registry(lb::registry(loads))
        .build();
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

        drop((health, _reporting, client));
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
