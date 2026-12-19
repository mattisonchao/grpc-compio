//! Real channels over the xDS resolver: calls routed by the config
//! selector through every xDS policy to backends, with the routes from a
//! fake management server. Runs on compio and under the deterministic
//! runtime.

use std::collections::BTreeMap;
use std::net::SocketAddr;
use std::rc::Rc;

use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::metadata::MetadataValue;
use grpc_compio::rt;
use grpc_compio::transport::{Listener as TcpListener, ListenerOptions, Server};
use grpc_compio::{Code, Request};
use grpc_compio_health::pb::HealthCheckRequest;
use grpc_compio_health::pb::health_check_response::ServingStatus as Wire;
use grpc_compio_health::{HealthClient, HealthReporter, HealthServer, ServingStatus};

use crate::control_plane::{Scenario, Store};
use crate::lb::{self, LoadStore};
use crate::resolver::XdsResolver;
use crate::testing::*;

/// A backend whose health service says who it is: "who" is SERVING on
/// backend a and NOT_SERVING on backend b.
struct Backend {
    addr: SocketAddr,
    stop: Rc<Queue<()>>,
    serving: rt::JoinHandle<Result<(), grpc_compio::transport::Error>>,
}

impl Backend {
    async fn start(who: ServingStatus) -> Backend {
        let listener = TcpListener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let reporter = HealthReporter::new();
        reporter.set_service_status("who", who);
        let stop = Rc::new(Queue::<()>::default());
        let signal = {
            let stop = stop.clone();
            async move {
                std::future::poll_fn(|cx| stop.poll_pop(cx)).await;
            }
        };
        let serving = rt::spawn(
            Server::builder()
                .add_service(HealthServer::new(reporter.service()))
                .serve_with_listener(listener, signal),
        );
        Backend {
            addr,
            stop,
            serving,
        }
    }

    async fn shutdown(self) {
        self.stop.close();
        let _ = rt::timeout(WAIT, self.serving).await;
    }
}

/// Which backend answered, or the call's status code.
async fn who(
    client: &HealthClient<Channel>,
    headers: &[(&'static str, &str)],
) -> Result<&'static str, Code> {
    let mut req = Request::new(HealthCheckRequest {
        service: "who".into(),
    });
    for (k, v) in headers {
        req.metadata_mut()
            .insert(*k, MetadataValue::try_from(*v).unwrap());
    }
    match rt::timeout(WAIT, client.check(req)).await.expect("in time") {
        Ok(r) => Ok(match Wire::try_from(r.into_inner().status).unwrap() {
            Wire::Serving => "a",
            _ => "b",
        }),
        Err(s) => Err(s.code()),
    }
}

fn scenario(a: SocketAddr, b: SocketAddr) -> Scenario {
    Scenario::from_json(&format!(
        r#"{{
          "listeners": [{{"name": "svc", "route_config": "rc",
                          "fault": {{"abort": {{"grpc_status": 14, "percent": 0}}}}}}],
          "route_configs": [{{"name": "rc", "virtual_hosts": [{{"domains": ["*"], "routes": [
            {{"prefix": "/", "headers": [{{"name": "x-route", "exact": "a"}}], "cluster": "a"}},
            {{"prefix": "/", "headers": [{{"name": "x-route", "exact": "split"}}],
              "weighted_clusters": {{"a": 1, "b": 3}}}},
            {{"prefix": "/", "headers": [{{"name": "x-route", "exact": "fault"}}], "cluster": "a",
              "fault": {{"abort": {{"grpc_status": 14, "percent": 100}}}}}},
            {{"prefix": "/", "cluster": "b"}}
          ]}}]}}],
          "clusters": [{{"name": "a"}}, {{"name": "b"}}],
          "endpoints": [{{"name": "a", "addresses": ["{a}"]}}, {{"name": "b", "addresses": ["{b}"]}}]
        }}"#
    ))
    .unwrap()
}

#[test]
fn calls_follow_the_xds_routes() {
    rt::test(|| async {
        let a = Backend::start(ServingStatus::Serving).await;
        let b = Backend::start(ServingStatus::NotServing).await;
        let store = Store::from_scenario(&scenario(a.addr, b.addr));
        let fake = Fake::serving(store).await;
        let client = fake.client();
        let loads = Rc::new(LoadStore::default());
        let channel = Channel::balanced(
            Endpoint::from_static("http://svc"),
            XdsResolver::new(&client, "xds:///svc").unwrap(),
        )
        .registry(lb::registry(loads))
        .build();
        let health = HealthClient::new(channel);

        // A route by header, and the default route.
        for _ in 0..3 {
            assert_eq!(who(&health, &[("x-route", "a")]).await, Ok("a"));
            assert_eq!(who(&health, &[]).await, Ok("b"));
        }

        // Weighted clusters 1:3.
        let mut seen = BTreeMap::new();
        for _ in 0..200 {
            *seen
                .entry(who(&health, &[("x-route", "split")]).await.unwrap())
                .or_insert(0) += 1;
        }
        let to_b = seen.get("b").copied().unwrap_or(0);
        assert!((120..=180).contains(&to_b), "{seen:?}");

        // Fault injection aborts every call on its route.
        assert_eq!(
            who(&health, &[("x-route", "fault")]).await,
            Err(Code::Unavailable)
        );

        drop((health, client));
        fake.shutdown().await;
        a.shutdown().await;
        b.shutdown().await;
    });
}
