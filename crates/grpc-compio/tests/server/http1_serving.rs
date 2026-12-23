//! Serving HTTP/1.1 (`accept_http1`) through an adapter that translates:
//! a pass-through translator turns `application/grpc-web+test` requests into
//! plain gRPC calls, with length-framed and chunked bodies; the server's call
//! filter still decides; a malformed request is refused; an idle connection
//! times out, and a shutdown closes one between requests. On compio.

use crate::common;

use std::time::Duration;

use bytes::{BufMut, Bytes, BytesMut};
use common::script::*;
use common::*;
use grpc_compio::server::{Adapt, BodyTranslator, HttpAdapter, Server};
use grpc_compio::{Status, rt};
use http::HeaderMap;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Bodies pass as they are; the trailers become a frame flagged 0x80, as
/// grpc-web's are.
pub(crate) struct PassThrough;

impl BodyTranslator for PassThrough {
    fn request_data(&mut self, data: Bytes) -> Result<Bytes, Status> {
        Ok(data)
    }

    fn response_head(&mut self, _head: &mut http::response::Parts, _end: bool) {}

    fn response_data(&mut self, data: Bytes) -> Bytes {
        data
    }

    fn response_trailers(&mut self, trailers: HeaderMap) -> Bytes {
        let mut text = Vec::new();
        for (name, value) in &trailers {
            text.extend_from_slice(name.as_str().as_bytes());
            text.extend_from_slice(b":");
            text.extend_from_slice(value.as_bytes());
            text.extend_from_slice(b"\r\n");
        }
        let mut out = BytesMut::new();
        out.put_u8(0x80);
        out.put_u32(text.len() as u32);
        out.extend_from_slice(&text);
        out.freeze()
    }
}

/// Translates `application/grpc-web+test` requests; passes the rest.
pub(crate) struct TestWeb;

impl HttpAdapter for TestWeb {
    fn adapt(&self, head: &mut http::request::Parts) -> Adapt {
        let web = head
            .headers
            .get("content-type")
            .is_some_and(|v| v == "application/grpc-web+test");
        if !web {
            return Adapt::Pass;
        }
        head.headers
            .insert("content-type", "application/grpc".parse().unwrap());
        Adapt::Translate(Box::new(PassThrough))
    }
}

/// Echoes the single request message.
fn echo() -> Script {
    script(|mut call| async move {
        match call.requests.single().await {
            Ok(message) => match call.responses.send_message(message).await {
                Ok(()) => Status::ok(""),
                Err(status) => status,
            },
            Err(status) => status,
        }
    })
}

pub(crate) fn server() -> Server {
    Server::builder().accept_http1(true).http_adapter(TestWeb)
}

/// Writes `request` on a new connection and reads until the server closes.
async fn exchange(addr: std::net::SocketAddr, request: &[u8]) -> String {
    let mut tcp = rt::TcpStream::connect(addr).await.unwrap();
    tcp.write_all(request).await.unwrap();
    tcp.flush().await.unwrap();
    let mut answer = Vec::new();
    let _ = rt::timeout(Duration::from_secs(10), tcp.read_to_end(&mut answer)).await;
    String::from_utf8_lossy(&answer).into_owned()
}

/// The answer to a translated call with the header lines `headers`.
pub(crate) async fn ask_with(addr: std::net::SocketAddr, headers: &str) -> String {
    let body = framed(b"x");
    let framing = format!("{headers}content-length: {}\r\n", body.len());
    let mut request = web_request(&framing);
    request.extend_from_slice(&body);
    exchange(addr, &request).await
}

/// A request head for the translated call, with `framing` headers.
fn web_request(framing: &str) -> Vec<u8> {
    format!(
        "POST /e2e.Slot/echo HTTP/1.1\r\nhost: test\r\ncontent-type: application/grpc-web+test\r\nconnection: close\r\n{framing}\r\n"
    )
    .into_bytes()
}

#[test]
fn a_translated_call_with_a_length_framed_body() {
    rt::test(|| async {
        let server = start(echo(), server()).await;
        let body = framed(b"hello");
        let mut request = web_request(&format!("content-length: {}\r\n", body.len()));
        request.extend_from_slice(&body);
        let answer = exchange(server.addr, &request).await;
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        assert!(answer.contains("hello"), "{answer}");
        assert!(answer.contains("grpc-status:0"), "{answer}");
        server.shutdown().await;
    });
}

#[test]
fn a_translated_call_with_a_chunked_body() {
    rt::test(|| async {
        let server = start(echo(), server()).await;
        let body = framed(b"chunks");
        let (a, b) = body.split_at(3);
        let mut request = web_request("transfer-encoding: chunked\r\n");
        for piece in [a, b] {
            request.extend_from_slice(format!("{:x}\r\n", piece.len()).as_bytes());
            request.extend_from_slice(piece);
            request.extend_from_slice(b"\r\n");
        }
        request.extend_from_slice(b"0\r\n\r\n");
        let answer = exchange(server.addr, &request).await;
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        assert!(answer.contains("chunks"), "{answer}");
        server.shutdown().await;
    });
}

/// The server's call filter decides on translated calls too.
#[test]
fn the_call_filter_refuses_a_translated_call() {
    rt::test(|| async {
        let filter = |_: &grpc_compio::server::IncomingCall<'_>| -> Result<(), Status> {
            Err(Status::permission_denied("not over HTTP/1.1"))
        };
        let server = start(echo(), server().call_filter(filter)).await;
        let body = framed(b"x");
        let mut request = web_request(&format!("content-length: {}\r\n", body.len()));
        request.extend_from_slice(&body);
        let answer = exchange(server.addr, &request).await;
        assert!(answer.contains("grpc-status: 7"), "{answer}");
        server.shutdown().await;
    });
}

/// A request line that isn't HTTP is refused, and the connection closed.
#[test]
fn a_malformed_request_is_refused() {
    rt::test(|| async {
        let server = start(echo(), server()).await;
        let answer = exchange(server.addr, b"GARBAGE\r\n\r\n").await;
        assert!(answer.starts_with("HTTP/1.1 4"), "{answer}");
        server.shutdown().await;
    });
}

/// After a request, an idle connection closes after the handshake timeout.
#[test]
fn an_idle_connection_times_out() {
    rt::test(|| async {
        let server = start(
            echo(),
            server().handshake_timeout(Duration::from_millis(200)),
        )
        .await;
        let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        let body = framed(b"once");
        let mut request = format!(
            "POST /e2e.Slot/echo HTTP/1.1\r\nhost: test\r\ncontent-type: application/grpc-web+test\r\ncontent-length: {}\r\n\r\n",
            body.len()
        )
        .into_bytes();
        request.extend_from_slice(&body);
        tcp.write_all(&request).await.unwrap();
        tcp.flush().await.unwrap();
        let mut answer = Vec::new();
        let read = rt::timeout(Duration::from_secs(10), tcp.read_to_end(&mut answer)).await;
        assert!(read.is_ok(), "the idle connection closes");
        assert!(String::from_utf8_lossy(&answer).starts_with("HTTP/1.1 200"));
        server.shutdown().await;
    });
}

/// A shutdown closes a connection idle between requests, and returns.
#[test]
fn a_shutdown_closes_an_idle_connection() {
    rt::test(|| async {
        let server = start(echo(), server()).await;
        let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        let body = framed(b"once");
        let mut request = format!(
            "POST /e2e.Slot/echo HTTP/1.1\r\nhost: test\r\ncontent-type: application/grpc-web+test\r\ncontent-length: {}\r\n\r\n",
            body.len()
        )
        .into_bytes();
        request.extend_from_slice(&body);
        tcp.write_all(&request).await.unwrap();
        tcp.flush().await.unwrap();
        let mut first = [0u8; 12];
        tcp.read_exact(&mut first).await.unwrap();
        assert_eq!(&first, b"HTTP/1.1 200");
        rt::sleep(Duration::from_millis(100)).await;
        // The rest of the answer, then the close, promptly once the
        // shutdown starts.
        server.stop.fire();
        let started = rt::now();
        let mut rest = Vec::new();
        rt::timeout(Duration::from_secs(5), tcp.read_to_end(&mut rest))
            .await
            .expect("the idle connection closes")
            .unwrap();
        assert!(
            started.elapsed() < Duration::from_secs(1),
            "{:?}",
            started.elapsed()
        );
        rt::timeout(Duration::from_secs(5), server.serving)
            .await
            .expect("the shutdown returns")
            .unwrap()
            .unwrap();
    });
}

/// A shutdown that starts while a request head is half sent closes the
/// connection at once: the request isn't served, and a client trickling
/// its head can't hold the shutdown for the handshake timeout.
#[test]
fn a_shutdown_closes_a_connection_with_half_a_head() {
    rt::test(|| async {
        let server = start(echo(), server()).await;
        let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        tcp.write_all(b"POST /e2e.Slot/echo HTTP/1.1\r\nhost:")
            .await
            .unwrap();
        tcp.flush().await.unwrap();
        rt::sleep(Duration::from_millis(50)).await;
        server.stop.fire();
        let started = rt::now();
        rt::sleep(Duration::from_millis(50)).await;
        let rest = b" test\r\ncontent-type: application/grpc-web+test\r\ncontent-length: 0\r\n\r\n";
        let _ = tcp.write_all(rest).await;
        let _ = tcp.flush().await;
        let mut answer = Vec::new();
        let _ = rt::timeout(Duration::from_secs(5), tcp.read_to_end(&mut answer)).await;
        assert!(answer.is_empty(), "{}", String::from_utf8_lossy(&answer));
        // Closed at once; the server then lingers a moment for the client's
        // end, as it does for every connection.
        let took = started.elapsed();
        assert!(took < Duration::from_millis(500), "{took:?}");
        rt::timeout(Duration::from_secs(5), server.serving)
            .await
            .expect("the shutdown returns")
            .unwrap()
            .unwrap();
    });
}

/// A chunked body with trailer fields: the call gets the body, and the
/// trailers are dropped.
#[test]
fn a_chunked_body_with_trailers() {
    rt::test(|| async {
        let server = start(echo(), server()).await;
        let body = framed(b"trailed");
        let mut request = web_request("transfer-encoding: chunked\r\n");
        request.extend_from_slice(format!("{:x}\r\n", body.len()).as_bytes());
        request.extend_from_slice(&body);
        request.extend_from_slice(b"\r\n0\r\nx-note: 1\r\n\r\n");
        let answer = exchange(server.addr, &request).await;
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        assert!(answer.contains("trailed"), "{answer}");
        assert!(answer.contains("grpc-status:0"), "{answer}");
        server.shutdown().await;
    });
}
