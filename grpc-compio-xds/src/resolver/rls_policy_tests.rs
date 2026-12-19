//! RLS through xDS (gRFC A74 with the route lookup cluster specifier
//! plugin), on the client data path without a channel: a route to the
//! plugin reaches `rls_experimental` under the cluster manager, a lookup
//! names a cluster, the policy subscribes it, and the resolver's next
//! update brings its endpoints. Runs on compio and under the deterministic
//! runtime.

use std::rc::Rc;
use std::time::Duration;

use grpc_compio::client::NameResolver;
use grpc_compio::transport::{Listener as TcpListener, ListenerOptions, Server};
use grpc_compio::{Request, Response, Status, rt};
use grpc_compio_rls::pb::route_lookup_service_server::{
    RouteLookupService, RouteLookupServiceServer,
};
use grpc_compio_rls::pb::{RouteLookupRequest, RouteLookupResponse};

use super::XdsResolver;
use super::tests::rls_route_config_for;
use crate::lb::testing::ChannelSim;
use crate::lb::{LoadStore, registry, rls_policy};
use crate::resource::ResourceType;
use crate::testing::*;

/// Names `target-a` for every lookup.
#[derive(Clone)]
struct Lookup;

impl RouteLookupService for Lookup {
    async fn route_lookup(
        &self,
        _request: Request<RouteLookupRequest>,
    ) -> Result<Response<RouteLookupResponse>, Status> {
        Ok(Response::new(RouteLookupResponse {
            targets: vec!["target-a".into()],
            header_data: String::new(),
            extensions: Vec::new(),
        }))
    }
}

#[test]
fn a_lookup_subscribes_its_cluster_and_calls_reach_it() {
    rt::test(|| async {
        let socket = TcpListener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let rls_addr = socket.local_addr().unwrap();
        let rls = rt::spawn(
            Server::builder()
                .add_service(RouteLookupServiceServer::new(Lookup))
                .serve_with_listener(socket, std::future::pending()),
        );

        let store = Rc::new(Store::default());
        store.set(ResourceType::Listener, "svc", listener("svc", "rc"));
        store.set(
            ResourceType::RouteConfiguration,
            "rc",
            rls_route_config_for(&rls_addr.to_string()),
        );
        store.set(ResourceType::Cluster, "c1", cluster("c1"));
        store.set(
            ResourceType::ClusterLoadAssignment,
            "c1",
            endpoints("c1", &["10.0.0.1:80"]),
        );
        store.set(ResourceType::Cluster, "target-a", cluster("target-a"));
        store.set(
            ResourceType::ClusterLoadAssignment,
            "target-a",
            endpoints("target-a", &["10.0.7.1:80"]),
        );
        let fake = Fake::serving(store.clone()).await;
        let client = fake.client();
        let mut resolver = XdsResolver::new(&client, "xds:///svc").unwrap();
        let update = rt::timeout(WAIT, resolver.next()).await.unwrap().unwrap();

        let mut registry = registry(Rc::new(LoadStore::default()));
        registry.register(rls_policy(resolver.dynamic_clusters(), "svc"));
        let mut sim = ChannelSim::with_registry(&update, &registry);
        let routes = resolver.routes.clone().unwrap();
        // Nothing is known yet: the call waits for the lookup.
        assert!(sim.call(&routes, "/rls/M", |_| {}).is_err());
        // A plain cluster route still works meanwhile.
        assert_eq!(
            sim.call(&routes, "/other/M", |_| {}).unwrap().0,
            "10.0.0.1:80"
        );

        let until = rt::now() + WAIT;
        let picked = loop {
            assert!(rt::now() < until, "the target never became reachable");
            sim.tick();
            if let Ok(Ok(update)) = rt::timeout(Duration::from_millis(10), resolver.next()).await {
                sim.apply(&update, &registry);
            }
            let routes = resolver.routes.clone().unwrap();
            if let Ok((addr, _)) = sim.call(&routes, "/rls/M", |_| {}) {
                break addr;
            }
        };
        assert_eq!(picked, "10.0.7.1:80");
        // The client lets go of its ADS stream first.
        drop((sim, registry, resolver, client));
        fake.shutdown().await;
        drop(rls);
    });
}
