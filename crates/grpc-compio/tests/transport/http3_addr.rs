//! Serving HTTP/3 (alone, or with h2 on the same port) on an address the
//! server binds itself, rather than on sockets the application made: calls
//! are served, a graceful stop returns, and an address in use is a bind
//! error. On compio.

use crate::certs;
use crate::common;

use std::future::Future;
use std::net::SocketAddr;
use std::task::Poll;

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

/// The echo server on `addr`: HTTP/3 alone, or next to h2.
fn router(pki: &certs::Pki, addr: SocketAddr, http3_only: bool) -> Router {
    Server::builder()
        .listen(addr)
        .http3(true)
        .http3_only(http3_only)
        .tls_config(pki.server())
        .unwrap()
        .add_service(Echo)
}

/// Starts `serve` on a port no other test gets from the system
/// ([`common::unassigned_addr`]): a port picked free could be another
/// test's again by the time the server binds it (#188), and the server
/// would wait for it to come free. Its binds (TCP, UDP or both) happen on
/// the serve future's first poll, before it waits on anything: still
/// pending after it, it is bound.
async fn serve_on_free_port<F>(
    serve: impl Fn(SocketAddr) -> F,
) -> (SocketAddr, rt::JoinHandle<Result<(), Error>>)
where
    F: Future<Output = Result<(), Error>> + 'static,
{
    let addr = common::unassigned_addr();
    let mut serving = Box::pin(serve(addr));
    let first = std::future::poll_fn(|cx| Poll::Ready(serving.as_mut().poll(cx))).await;
    if let Poll::Ready(ended) = first {
        panic!("serving ended at once: {ended:?}");
    }
    (addr, rt::spawn(serving))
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
        let stop = Trigger::default();
        let (addr, serving) = serve_on_free_port(|addr| {
            router(&pki, addr, true).serve_with_shutdown(stop.clone().wait())
        })
        .await;
        echo(addr, &pki, true).await;
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

#[test]
fn h2_and_http3_on_an_address_serve_and_stop() {
    rt::test(|| async {
        let pki = certs::Pki::new();
        let stop = Trigger::default();
        let (addr, serving) = serve_on_free_port(|addr| {
            router(&pki, addr, false).serve_with_shutdown(stop.clone().wait())
        })
        .await;
        echo(addr, &pki, false).await;
        echo(addr, &pki, true).await;
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

/// `serve` serves until dropped.
#[test]
fn serve_runs_until_dropped() {
    rt::test(|| async {
        let pki = certs::Pki::new();
        let (addr, serving) = serve_on_free_port(|addr| router(&pki, addr, true).serve()).await;
        echo(addr, &pki, true).await;
        drop(serving);
        let (addr, serving) = serve_on_free_port(|addr| router(&pki, addr, false).serve()).await;
        echo(addr, &pki, true).await;
        drop(serving);
    });
}

/// A UDP port in use is a bind error, for HTTP/3 alone and for both, once
/// the server has given it a second to come free.
#[test]
fn an_address_in_use_is_a_bind_error() {
    rt::test(|| async {
        let pki = certs::Pki::new();
        let taken = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = taken.local_addr().unwrap();
        let err = router(&pki, addr, true)
            .serve_with_shutdown(std::future::ready(()))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Bind { .. }), "{err:?}");
        let tcp = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = tcp.local_addr().unwrap();
        let err = router(&pki, addr, false)
            .serve_with_shutdown(std::future::ready(()))
            .await
            .unwrap_err();
        assert!(matches!(err, Error::Bind { .. }), "{err:?}");
    });
}
