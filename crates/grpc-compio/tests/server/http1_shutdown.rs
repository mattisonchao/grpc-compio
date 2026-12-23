//! A shutdown with a grace ends an HTTP/1.1 connection whose client stops
//! reading its answer: once the grace and the margin after it pass, the
//! connection closes with the answer still unsent. Both servers that serve
//! HTTP/1.1, `HttpServer` and `Server` with `accept_http1`. On compio.

use crate::common;

use std::net::SocketAddr;
use std::time::Duration;

use bytes::Bytes;
use common::script::script;
use common::*;
use grpc_compio::rt;
use grpc_compio::server::{Adapt, HttpAdapter, HttpBody, HttpServer, Server};
use grpc_compio::{Status, transport};
use http::{Request, Response};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// More than the socket buffers of both ends hold.
const ANSWER: usize = 64 << 20;

/// The grace (zero), the margin of 1 s after it, up to 1 s of lingering,
/// and room for a busy machine.
const CLOSED_WITHIN: Duration = Duration::from_secs(5);

/// A request that asks to close the connection after its answer.
const CLOSE: &[u8] = b"GET / HTTP/1.1\r\nhost: test\r\nconnection: close\r\n\r\n";

/// A kept-alive request, and the first byte of the next one.
const MORE: &[u8] = b"GET / HTTP/1.1\r\nhost: test\r\n\r\nG";

/// Answers every request with [`ANSWER`] bytes itself.
struct Large;

impl HttpAdapter for Large {
    fn adapt(&self, _head: &mut http::request::Parts) -> Adapt {
        Adapt::Respond(Response::new(Bytes::from(vec![b'a'; ANSWER])))
    }
}

/// An `HttpServer` answering every request with [`ANSWER`] bytes.
fn large_http_server(grace: Option<Duration>) -> HttpServer {
    let answer = async |_: Request<HttpBody>| Response::new(HttpBody::from(vec![b'a'; ANSWER]));
    HttpServer::builder()
        .shutdown_grace(grace)
        .add_service("/", answer)
}

/// Sends `request` on a new connection and reads only the first bytes of
/// its answer: the rest stays with the server. (After a kept-alive request
/// alone, hyper would see the shutdown end its reads, and give up.)
async fn stop_reading(addr: SocketAddr, request: &[u8]) -> rt::TcpStream {
    let mut tcp = rt::TcpStream::connect(addr).await.unwrap();
    tcp.write_all(request).await.unwrap();
    tcp.flush().await.unwrap();
    let mut first = [0u8; 12];
    tcp.read_exact(&mut first).await.unwrap();
    assert_eq!(&first, b"HTTP/1.1 200");
    tcp
}

/// Fires `stop` and waits for `serving` to end, within [`CLOSED_WITHIN`]
/// but not before the margin after the grace.
async fn shuts_down(stop: Trigger, serving: rt::JoinHandle<Result<(), transport::Error>>) {
    stop.fire();
    let started = rt::now();
    rt::timeout(CLOSED_WITHIN, serving)
        .await
        .expect("the shutdown ends with the client still not reading")
        .unwrap()
        .unwrap();
    assert!(
        started.elapsed() >= Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );
}

#[test]
fn an_http_server_closes_a_closing_connection_that_stops_reading() {
    rt::test(|| async {
        let server = crate::http_server::start(large_http_server(Some(Duration::ZERO))).await;
        let _client = stop_reading(server.addr, CLOSE).await;
        shuts_down(server.stop, server.serving).await;
    });
}

#[test]
fn an_http_server_closes_a_connection_that_sent_more_and_stops_reading() {
    rt::test(|| async {
        let server = crate::http_server::start(large_http_server(Some(Duration::ZERO))).await;
        let _client = stop_reading(server.addr, MORE).await;
        shuts_down(server.stop, server.serving).await;
    });
}

#[test]
fn a_grpc_server_closes_an_http1_connection_that_stops_reading() {
    rt::test(|| async {
        let unused = script(|_| async { Status::ok("") });
        let server = start(
            unused,
            Server::builder()
                .accept_http1(true)
                .http_adapter(Large)
                .shutdown_grace(Duration::ZERO),
        )
        .await;
        let _client = stop_reading(server.addr, CLOSE).await;
        shuts_down(server.stop, server.serving).await;
    });
}
