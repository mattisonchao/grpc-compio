//! Services by a name given at runtime (`add_service_named`), a catch-all
//! for every call no service takes (`fallback`), as a proxy needs, and
//! `Routes` built apart and added with `add_routes`. Runs on compio and on
//! compio-sim.

use crate::common;

use std::net::SocketAddr;

use common::*;
use grpc_compio::authz::AuthorizationPolicy;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Routes, Server};
use grpc_compio::{Code, Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Said {
    /// Who answered, and the path it was called with.
    #[prost(string, tag = "1")]
    by: String,
}

/// Answers every method with its own name and the call's path.
struct Says(&'static str);

impl Service for Says {
    async fn call(&self, call: Call) -> Status {
        let by = format!("{} {}", self.0, call.path());
        Grpc::new(ProstCodec::<Said, Said>::default())
            .unary(call, move |_req: Request<Said>| async move {
                Ok(Response::new(Said { by }))
            })
            .await
    }
}

struct Known;

impl NamedService for Known {
    const NAME: &'static str = "pkg.Known";
}

impl Service for Known {
    async fn call(&self, call: Call) -> Status {
        Says("known").call(call).await
    }
}

async fn say(addr: SocketAddr, path: &str) -> Result<String, Code> {
    let channel = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect_lazy();
    Client::new(channel)
        .unary(
            Request::new(Said::default()),
            path,
            ProstCodec::<Said, Said>::default(),
        )
        .await
        .map(|r| r.into_inner().by)
        .map_err(|s| s.code())
}

/// Starts `router`'s services on a free port.
async fn serve(router: grpc_compio::server::Router) -> (SocketAddr, Trigger) {
    let listener = grpc_compio::server::Listener::bind(
        "127.0.0.1:0".parse().unwrap(),
        grpc_compio::server::ListenerOptions::new(),
    )
    .await
    .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    rt::spawn(router.serve_with_listener(listener, stop.clone().wait())).detach();
    (addr, stop)
}

#[test]
fn a_fallback_takes_every_call_no_service_does() {
    rt::test(|| async {
        let (addr, stop) = serve(
            Server::builder()
                .add_service(Known)
                .fallback(Says("fallback")),
        )
        .await;
        // A service still answers its own calls.
        assert_eq!(
            say(addr, "/pkg.Known/Get").await.unwrap(),
            "known /pkg.Known/Get"
        );
        // Any other service, and the fallback sees the whole path.
        assert_eq!(
            say(addr, "/oxia.OxiaClient/Write").await.unwrap(),
            "fallback /oxia.OxiaClient/Write"
        );
        assert_eq!(
            say(addr, "/pkg.Known.Not/Get").await.unwrap(),
            "fallback /pkg.Known.Not/Get"
        );
        stop.fire();
    });
}

#[test]
fn a_fallback_alone_and_services_added_after_it() {
    rt::test(|| async {
        let (addr, stop) = serve(
            Server::builder()
                .fallback(Says("fallback"))
                .add_service(Known),
        )
        .await;
        assert_eq!(
            say(addr, "/pkg.Known/Get").await.unwrap(),
            "known /pkg.Known/Get"
        );
        assert_eq!(say(addr, "/a.B/C").await.unwrap(), "fallback /a.B/C");
        stop.fire();
    });
}

#[test]
fn services_added_by_name() {
    rt::test(|| async {
        let (addr, stop) = serve(
            Server::builder()
                .add_service_named("oxia.OxiaClient", Says("client"))
                .add_service_named("oxia.OxiaCoordination", Says("coordination"))
                // A later service with the same name replaces it.
                .add_service_named("oxia.Old", Says("first"))
                .add_service_named("oxia.Old", Says("second")),
        )
        .await;
        assert_eq!(
            say(addr, "/oxia.OxiaClient/Read").await.unwrap(),
            "client /oxia.OxiaClient/Read"
        );
        assert_eq!(
            say(addr, "/oxia.OxiaCoordination/Watch").await.unwrap(),
            "coordination /oxia.OxiaCoordination/Watch"
        );
        assert_eq!(
            say(addr, "/oxia.Old/X").await.unwrap(),
            "second /oxia.Old/X"
        );
        // No fallback: an unknown service is still UNIMPLEMENTED.
        assert_eq!(
            say(addr, "/oxia.Missing/X").await.unwrap_err(),
            Code::Unimplemented
        );
        stop.fire();
    });
}

#[test]
fn authorization_applies_before_the_fallback() {
    rt::test(|| async {
        let policy = AuthorizationPolicy::from_json(
            r#"{"name": "p",
                "deny_rules": [{"name": "d", "request": {"paths": ["/secret.*"]}}],
                "allow_rules": [{"name": "a", "request": {"paths": ["*"]}}]}"#,
        )
        .unwrap();
        let (addr, stop) = serve(
            Server::builder()
                .authorization_policy(policy)
                .fallback(Says("fallback")),
        )
        .await;
        assert_eq!(
            say(addr, "/open.Svc/M").await.unwrap(),
            "fallback /open.Svc/M"
        );
        assert_eq!(
            say(addr, "/secret.Svc/M").await.unwrap_err(),
            Code::PermissionDenied
        );
        stop.fire();
    });
}

#[test]
fn routes_built_apart_are_served_with_add_routes() {
    rt::test(|| async {
        // `Routes` with a service and a fallback, a builder-made set, and a
        // router that already has a service the routes replace.
        let routes = Routes::new(Known).add_service_named("pkg.Other", Says("other"));
        let mut more = Routes::builder();
        more.add_service_named("pkg.More", Says("more"))
            .fallback(Says("fallback"));
        let (addr, stop) = serve(
            Server::builder()
                .add_service_named("pkg.Other", Says("replaced"))
                .add_routes(routes)
                .add_routes(more.routes())
                // Routes without a fallback keep the router's.
                .add_routes(Routes::default()),
        )
        .await;
        assert_eq!(
            say(addr, "/pkg.Known/Get").await.unwrap(),
            "known /pkg.Known/Get"
        );
        assert_eq!(
            say(addr, "/pkg.Other/Get").await.unwrap(),
            "other /pkg.Other/Get"
        );
        assert_eq!(
            say(addr, "/pkg.More/Get").await.unwrap(),
            "more /pkg.More/Get"
        );
        assert_eq!(say(addr, "/x.Y/Z").await.unwrap(), "fallback /x.Y/Z");
        stop.fire();
    });
}

#[test]
fn a_server_takes_routes_directly() {
    rt::test(|| async {
        let (addr, stop) = serve(Server::builder().add_routes(Routes::new(Known))).await;
        assert_eq!(
            say(addr, "/pkg.Known/Get").await.unwrap(),
            "known /pkg.Known/Get"
        );
        assert_eq!(say(addr, "/x.Y/Z").await, Err(Code::Unimplemented));
        stop.fire();
    });
}
