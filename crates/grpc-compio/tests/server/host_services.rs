//! Services added for one host ([`Router::add_service_for_host`]), as gRPC
//! C++'s `RegisterService(host, service)`: a call goes to its
//! `:authority`'s service, else the host-less one, else the fallback, else
//! fails `Unimplemented`.

use crate::common;

use common::*;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::{
    Call, Grpc, Listener, ListenerOptions, NamedService, Router, Server, Service,
};
use grpc_compio::{Code, Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Text {
    #[prost(string, tag = "1")]
    text: String,
}

type Codec = ProstCodec<Text, Text>;

/// Answers with its own name.
struct Named(&'static str);

impl NamedService for Named {
    const NAME: &'static str = "test.Named";
}

impl Service for Named {
    async fn call(&self, call: Call) -> Status {
        let name = self.0;
        Grpc::new(Codec::default())
            .unary(call, move |_req| async move {
                Ok(Response::new(Text { text: name.into() }))
            })
            .await
    }
}

/// Another service, added only for one host.
struct Other;

impl NamedService for Other {
    const NAME: &'static str = "test.Other";
}

impl Service for Other {
    async fn call(&self, call: Call) -> Status {
        Grpc::new(Codec::default())
            .unary(call, |_req| async {
                Ok(Response::new(Text {
                    text: "other".into(),
                }))
            })
            .await
    }
}

/// Answers every call no service takes.
struct Fallback;

impl Service for Fallback {
    async fn call(&self, call: Call) -> Status {
        Grpc::new(Codec::default())
            .unary(call, |_req| async {
                Ok(Response::new(Text {
                    text: "fallback".into(),
                }))
            })
            .await
    }
}

/// Serves `router` on a free port.
async fn start_router(router: Router) -> Running {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let serving = rt::spawn(
        router
            .listener(listener)
            .serve_with_shutdown(stop.clone().wait()),
    );
    Running {
        addr,
        stop,
        serving,
    }
}

/// What answered a call to `path` that named `authority`.
async fn answer(addr: std::net::SocketAddr, authority: &str, path: &str) -> Result<String, Status> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .origin(format!("http://{authority}").parse().unwrap());
    let client = Client::new(endpoint.connect_lazy());
    let response = client
        .unary(Request::new(Text::default()), path, Codec::default())
        .await?;
    Ok(response.into_inner().text)
}

#[test]
fn a_call_goes_to_its_hosts_service_then_the_host_less_one() {
    rt::test(|| async {
        let mut builder = Server::builder();
        let router = builder
            .add_service_for_host("beta.example", Named("beta"))
            .add_service(Named("any"))
            .add_service_for_host("gamma.example:8443", Named("gamma"))
            .add_service_for_host("beta.example", Other);
        let server = start_router(router).await;
        let at = |authority, path| answer(server.addr, authority, path);
        assert_eq!(at("beta.example", "/test.Named/Get").await.unwrap(), "beta");
        assert_eq!(
            at("gamma.example:8443", "/test.Named/Get").await.unwrap(),
            "gamma"
        );
        // The authority must match exactly, port included.
        assert_eq!(at("gamma.example", "/test.Named/Get").await.unwrap(), "any");
        assert_eq!(at("delta.example", "/test.Named/Get").await.unwrap(), "any");
        // A service added only for a host serves no other.
        assert_eq!(
            at("beta.example", "/test.Other/Get").await.unwrap(),
            "other"
        );
        let err = at("gamma.example:8443", "/test.Other/Get")
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented, "{err:?}");
        server.shutdown().await;
    });
}

#[test]
fn the_fallback_takes_what_no_host_serves() {
    rt::test(|| async {
        let router = Server::builder()
            .add_service_for_host("beta.example", Named("beta"))
            .add_service_for_host("beta.example", Named("beta 2"))
            .fallback(Fallback);
        let server = start_router(router).await;
        let at = |authority, path| answer(server.addr, authority, path);
        // The later of two for one host and name replaces the earlier.
        assert_eq!(
            at("beta.example", "/test.Named/Get").await.unwrap(),
            "beta 2"
        );
        assert_eq!(
            at("other.example", "/test.Named/Get").await.unwrap(),
            "fallback"
        );
        server.shutdown().await;
    });
}
