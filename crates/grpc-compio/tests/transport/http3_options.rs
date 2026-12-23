//! Server settings as HTTP/3 takes them: stream limits, keep-alive and no
//! connection-ID steering in its QUIC config; an HTTP adapter answering a
//! request itself; the server's call filter refusing a call. On compio.

use crate::certs;
use crate::common;

use std::net::SocketAddr;
use std::time::Duration;

use bytes::{Buf, Bytes};
use common::Trigger;
use compio::quic::h3;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::__internal::CallFilter;
use grpc_compio::server::{
    Adapt, Call, Grpc, HttpAdapter, IncomingCall, NamedService, Server, Service,
};
use grpc_compio::{Code, Request, Response, Status, rt};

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

/// Serves `server` (with `pki`'s TLS) over HTTP/3 on a free port.
fn serve(server: Server, pki: &certs::Pki) -> (SocketAddr, Trigger, rt::JoinHandle<()>) {
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = socket.local_addr().unwrap();
    let stop = Trigger::default();
    let router = server
        .http3_socket(socket)
        .tls_config(pki.server())
        .unwrap()
        .add_service(Echo);
    let wait = stop.clone().wait();
    let serving = rt::spawn(async move {
        router.serve_with_shutdown(wait).await.unwrap();
    });
    (addr, stop, serving)
}

async fn echo(addr: SocketAddr, pki: &certs::Pki) -> Result<i64, Status> {
    let endpoint = Endpoint::from_shared(format!("https://{addr}"))
        .unwrap()
        .http3(true)
        .tls_config(pki.client())
        .unwrap();
    Client::new(endpoint.connect_lazy())
        .unary(
            Request::new(Num { value: 7 }),
            "/test.Echo/Say",
            Codec::default(),
        )
        .await
        .map(|r| r.into_inner().value)
}

/// A stream limit, keep-alive and no CID steering go into the QUIC config,
/// and calls are served with them.
#[test]
fn quic_takes_the_servers_limits() {
    rt::test(|| async {
        let pki = certs::Pki::new();
        let server = Server::builder()
            .max_concurrent_streams(8)
            .http2_keepalive_interval(Duration::from_secs(30))
            .http3_steering(false);
        let (addr, stop, serving) = serve(server, &pki);
        assert_eq!(echo(addr, &pki).await.unwrap(), 7);
        stop.fire();
        serving.await.unwrap();
    });
}

/// Refuses every call to `test.Echo`.
struct NoEcho;

impl CallFilter for NoEcho {
    fn check(&self, call: &IncomingCall<'_>) -> Result<(), Status> {
        if call.path().starts_with("/test.Echo/") {
            return Err(Status::permission_denied("no echo"));
        }
        Ok(())
    }
}

#[test]
fn the_call_filter_refuses_over_http3() {
    rt::test(|| async {
        let pki = certs::Pki::new();
        let (addr, stop, serving) = serve(Server::builder().call_filter(NoEcho), &pki);
        let status = echo(addr, &pki).await.unwrap_err();
        assert_eq!(status.code(), Code::PermissionDenied, "{status:?}");
        assert_eq!(status.message(), "no echo");
        stop.fire();
        serving.await.unwrap();
    });
}

/// Answers `GET /ping` (and so `HEAD /ping`) with `pong`.
struct Ping;

impl HttpAdapter for Ping {
    fn adapt(&self, head: &mut http::request::Parts) -> Adapt {
        let get = head.method == http::Method::GET || head.method == http::Method::HEAD;
        if get && head.uri.path() == "/ping" {
            return Adapt::Respond(http::Response::new(Bytes::from_static(b"pong")));
        }
        Adapt::Pass
    }
}

/// The adapter answers over HTTP/3 too, a `HEAD` with the head alone;
/// gRPC calls still pass.
#[test]
fn an_adapter_answers_over_http3() {
    rt::test(|| async {
        let pki = certs::Pki::new();
        let (addr, stop, serving) = serve(Server::builder().http_adapter(Ping), &pki);
        let endpoint =
            compio::quic::ClientBuilder::new_with_rustls_client_config(pki.rustls_client())
                .with_alpn_protocols(&["h3"])
                .bind("127.0.0.1:0")
                .await
                .unwrap();
        let conn = endpoint
            .connect(addr, "localhost", None)
            .unwrap()
            .await
            .unwrap();
        let (mut driver, mut send) = h3::client::new(conn).await.unwrap();
        rt::spawn(async move {
            let _ = driver.wait_idle().await;
        })
        .detach();
        for (method, expected) in [("GET", &b"pong"[..]), ("HEAD", b"")] {
            let req = http::Request::builder()
                .method(method)
                .uri(format!("https://localhost:{}/ping", addr.port()))
                .body(())
                .unwrap();
            let mut stream = send.send_request(req).await.unwrap();
            stream.finish().await.unwrap();
            let response = stream.recv_response().await.unwrap();
            assert_eq!(response.status(), 200);
            assert_eq!(response.headers()["content-length"], "4");
            let mut body = Vec::new();
            while let Some(mut chunk) = stream.recv_data().await.unwrap() {
                body.extend_from_slice(&chunk.copy_to_bytes(chunk.remaining()));
            }
            assert_eq!(body, expected, "{method}");
        }
        drop(send);
        assert_eq!(echo(addr, &pki).await.unwrap(), 7);
        stop.fire();
        serving.await.unwrap();
    });
}

/// Without keep-alive, QUIC gets no keep-alive interval, and calls are
/// served all the same.
#[test]
fn quic_without_keepalive_serves() {
    rt::test(|| async {
        let pki = certs::Pki::new();
        let server = Server::builder().http2_keepalive_interval(None);
        let (addr, stop, serving) = serve(server, &pki);
        assert_eq!(echo(addr, &pki).await.unwrap(), 7);
        stop.fire();
        serving.await.unwrap();
    });
}
