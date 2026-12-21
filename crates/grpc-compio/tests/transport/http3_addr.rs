//! Serving HTTP/3 (alone, or with h2 on the same port) on an address the
//! server binds itself, rather than on sockets the application made: calls
//! are served, a graceful stop returns, and an address in use is a bind
//! error. On compio.

use crate::certs;
use crate::common;

use std::net::SocketAddr;

use common::Trigger;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::{Call, Grpc, NamedService, Router, Server, Service};
use grpc_compio::transport::Error;
use grpc_compio::{Request, Response, Status, rt};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Num, Num>;

struct Echo;

impl NamedService for Echo {
    const NAME: &'static str = "test.Echo";
}

impl Service for Echo {
    async fn call(&self, call: Call) -> Status {
        Grpc::new(Codec::default())
            .unary(call, |req: Request<Num>| async move {
                Ok(Response::new(req.into_inner()))
            })
            .await
    }
}

fn router(pki: &certs::Pki) -> Router {
    Server::builder()
        .tls_config(pki.server())
        .unwrap()
        .add_service(Echo)
}

/// A port free for both TCP and UDP on loopback, for now.
fn free_port() -> SocketAddr {
    loop {
        let tcp = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = tcp.local_addr().unwrap();
        if std::net::UdpSocket::bind(addr).is_ok() {
            return addr;
        }
    }
}

/// One call to `addr`, over HTTP/3 or h2.
async fn echo(addr: SocketAddr, pki: &certs::Pki, http3: bool) {
    let endpoint = Endpoint::from_shared(format!("https://{addr}"))
        .unwrap()
        .http3(http3)
        .tls_config(pki.client())
        .unwrap();
    let c = Client::new(endpoint.connect_lazy());
    let reply = c
        .unary(
            Request::new(Num { value: 7 }),
            "/test.Echo/Say",
            Codec::default(),
        )
        .await
        .unwrap();
    assert_eq!(reply.into_inner().value, 7);
}

#[test]
fn http3_on_an_address_serves_and_stops() {
    rt::test(|| async {
        let pki = certs::Pki::new();
        let addr = free_port();
        let stop = Trigger::default();
        let serving = rt::spawn(router(&pki).serve_http3_with_shutdown(addr, stop.clone().wait()));
        echo(addr, &pki, true).await;
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

#[test]
fn h2_and_http3_on_an_address_serve_and_stop() {
    rt::test(|| async {
        let pki = certs::Pki::new();
        let addr = free_port();
        let stop = Trigger::default();
        let serving =
            rt::spawn(router(&pki).serve_with_http3_and_shutdown(addr, stop.clone().wait()));
        echo(addr, &pki, false).await;
        echo(addr, &pki, true).await;
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

/// The forms without a signal serve until dropped.
#[test]
fn the_forms_without_a_signal_serve_until_dropped() {
    rt::test(|| async {
        let pki = certs::Pki::new();
        let addr = free_port();
        let serving = rt::spawn(router(&pki).serve_http3(addr));
        echo(addr, &pki, true).await;
        drop(serving);
        let addr = free_port();
        let serving = rt::spawn(router(&pki).serve_with_http3(addr));
        echo(addr, &pki, true).await;
        drop(serving);
    });
}

/// A UDP port in use is a bind error, for HTTP/3 alone and for both.
#[test]
fn an_address_in_use_is_a_bind_error() {
    rt::test(|| async {
        let pki = certs::Pki::new();
        let taken = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = taken.local_addr().unwrap();
        let err = router(&pki)
            .serve_http3_with_shutdown(addr, std::future::ready(()))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Bind { .. }), "{err:?}");
        let tcp = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = tcp.local_addr().unwrap();
        let err = router(&pki)
            .serve_with_http3_and_shutdown(addr, std::future::ready(()))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Bind { .. }), "{err:?}");
    });
}
