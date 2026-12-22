//! An HTTP adapter on a running server: it answers some requests itself and
//! passes the rest on as gRPC, set on the server builder or on a router,
//! over HTTP/2 and, with `accept_http1`, over HTTP/1.1. On compio.

use crate::common;

use bytes::Bytes;
use common::script::*;
use common::*;
use grpc_compio::server::{Adapt, HttpAdapter, Server};
use grpc_compio::{Code, Status, rt};

/// Answers `GET /ping` (and so `HEAD /ping`) with `pong`; passes everything
/// else.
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

fn answers() -> Script {
    script(|_call| async { Status::ok("") })
}

/// A `/ping` with `method` over `h2`: the adapter's answer.
async fn ping_with(h2: &h2::client::SendRequest<Bytes>, method: &str) -> Answer {
    let req = http::Request::builder()
        .method(method)
        .uri("http://test/ping")
        .body(())
        .unwrap();
    let mut send = h2.clone().ready().await.unwrap();
    let (response, _) = send.send_request(req, true).unwrap();
    read_answer(response).await
}

/// A `GET /ping` over `h2`: the adapter's answer.
async fn ping(h2: &h2::client::SendRequest<Bytes>) -> (u16, Bytes) {
    let a = ping_with(h2, "GET").await;
    (a.status, a.data)
}

/// The adapter answers its request itself, and a gRPC call passes through.
async fn adapter_answers_and_passes(server: Running) {
    let mut h2 = connect(server.addr).await;
    assert_eq!(ping(&h2).await, (200, Bytes::from_static(b"pong")));
    let a = call(&mut h2, request(&path("x"), &[]), framed(b"")).await;
    assert_eq!(a.code(), Code::Ok);
    drop(h2);
    server.shutdown().await;
}

#[test]
fn an_adapter_on_the_server_builder_answers_and_passes() {
    rt::test(|| async {
        let server = start(answers(), Server::builder().http_adapter(Ping)).await;
        adapter_answers_and_passes(server).await;
    });
}

#[test]
fn an_adapter_on_a_router_answers_and_passes() {
    rt::test(|| async {
        let listener = grpc_compio::server::Listener::bind(
            "127.0.0.1:0".parse().unwrap(),
            grpc_compio::server::ListenerOptions::new(),
        )
        .await
        .unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Trigger::default();
        let mut server = Server::builder();
        let router = server.add_service(answers()).http_adapter(Ping);
        let serving = rt::spawn(
            router
                .listener(listener)
                .serve_with_shutdown(stop.clone().wait()),
        );
        adapter_answers_and_passes(Running {
            addr,
            stop,
            serving,
        })
        .await;
    });
}

/// Over HTTP/1.1 the adapter answers too, and the connection serves the
/// next request.
#[cfg(feature = "http1")]
#[test]
fn an_adapter_answers_over_http1() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    rt::test(|| async {
        let server = start(
            answers(),
            Server::builder().accept_http1(true).http_adapter(Ping),
        )
        .await;
        let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        tcp.write_all(b"GET /ping HTTP/1.1\r\nhost: test\r\n\r\nGET /ping HTTP/1.1\r\nhost: test\r\nconnection: close\r\n\r\n")
            .await
            .unwrap();
        tcp.flush().await.unwrap();
        let mut answer = Vec::new();
        let _ = rt::timeout(
            std::time::Duration::from_secs(10),
            tcp.read_to_end(&mut answer),
        )
        .await;
        let answer = String::from_utf8_lossy(&answer);
        assert_eq!(answer.matches("HTTP/1.1 200").count(), 2, "{answer}");
        assert_eq!(answer.matches("pong").count(), 2, "{answer}");
        server.shutdown().await;
    });
}

/// Over HTTP/2 a `HEAD` gets the head a `GET` gets, its length included,
/// and no body; the connection serves on.
#[test]
fn a_head_request_over_http2_gets_no_body() {
    rt::test(|| async {
        let server = start(answers(), Server::builder().http_adapter(Ping)).await;
        let h2 = connect(server.addr).await;
        let get = ping_with(&h2, "GET").await;
        assert_eq!((get.status, &get.data[..]), (200, &b"pong"[..]));
        let head = ping_with(&h2, "HEAD").await;
        assert_eq!((head.status, &head.data[..]), (200, &b""[..]));
        assert_eq!(get.headers["content-length"], "4");
        assert_eq!(head.headers, get.headers);
        assert_eq!(ping(&h2).await, (200, Bytes::from_static(b"pong")));
        drop(h2);
        server.shutdown().await;
    });
}
