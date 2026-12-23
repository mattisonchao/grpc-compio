//! HTTP/1.1's limits on the wire: how many header fields and how many
//! bytes a request head may have, how long a connection may sit on a head
//! it doesn't finish, and what a request with bad framing is answered.
//! Through the answering adapter of `http1_head_length`. On compio.

use crate::common;
use crate::http1_head_length::Pages;

use std::time::Duration;

use common::script::*;
use common::*;
use grpc_compio::server::Server;
use grpc_compio::{Status, rt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

fn pages() -> Server {
    Server::builder().accept_http1(true).http_adapter(Pages)
}

async fn serve(server: Server) -> Running {
    start(script(|_call| async { Status::ok("") }), server).await
}

/// Writes `request` on a new connection and reads until the server closes
/// it, for at most 10 s.
async fn exchange(addr: std::net::SocketAddr, request: &[u8]) -> String {
    let mut tcp = rt::TcpStream::connect(addr).await.unwrap();
    tcp.write_all(request).await.unwrap();
    tcp.flush().await.unwrap();
    let mut answer = Vec::new();
    let _ = rt::timeout(Duration::from_secs(10), tcp.read_to_end(&mut answer)).await;
    String::from_utf8_lossy(&answer).into_owned()
}

/// A `GET /ping` with `fields` extra header fields of `size` bytes each.
fn ping_with(fields: usize, size: usize) -> Vec<u8> {
    let mut request = String::from("GET /ping HTTP/1.1\r\nhost: test\r\nconnection: close\r\n");
    for field in 0..fields {
        let value = "v".repeat(size.saturating_sub(12));
        request.push_str(&format!("x-{field:04}: {value}\r\n"));
    }
    request.push_str("\r\n");
    request.into_bytes()
}

/// 128 header fields are taken (more than hyper's default of 100); more
/// are refused with 431.
#[test]
fn a_head_takes_up_to_128_fields() {
    rt::test(|| async {
        let server = serve(pages()).await;
        // With `host` and `connection`, 128 in all.
        let answer = exchange(server.addr, &ping_with(126, 16)).await;
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        let answer = exchange(server.addr, &ping_with(127, 16)).await;
        assert!(answer.starts_with("HTTP/1.1 431"), "{answer}");
        server.shutdown().await;
    });
}

/// A head up to the hard header limit is taken (16 KiB by default, or
/// what `http2_max_header_list_size` sets, even below hyper's smallest
/// buffer); a bigger one is refused with 431.
#[test]
fn a_head_takes_up_to_the_hard_header_limit() {
    rt::test(|| async {
        let server = serve(pages()).await;
        let answer = exchange(server.addr, &ping_with(15, 1000)).await;
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        let answer = exchange(server.addr, &ping_with(17, 1000)).await;
        assert!(answer.starts_with("HTTP/1.1 431"), "{answer}");
        server.shutdown().await;

        let server = serve(pages().http2_max_header_list_size(4096)).await;
        let answer = exchange(server.addr, &ping_with(3, 1000)).await;
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        let answer = exchange(server.addr, &ping_with(5, 1000)).await;
        assert!(answer.starts_with("HTTP/1.1 431"), "{answer}");
        server.shutdown().await;
    });
}

/// A client that starts a head and doesn't finish it, first or after an
/// answer on a kept-alive connection, is closed after the handshake
/// timeout.
#[test]
fn an_unfinished_head_times_out() {
    rt::test(|| async {
        let timeout = Duration::from_millis(200);
        let server = serve(pages().handshake_timeout(timeout)).await;
        for before in ["", "GET /ping HTTP/1.1\r\nhost: test\r\n\r\n"] {
            let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
            let request = format!("{before}GET /ping HTTP/1.1\r\nhost:");
            tcp.write_all(request.as_bytes()).await.unwrap();
            tcp.flush().await.unwrap();
            let started = rt::now();
            let mut answer = Vec::new();
            let read = rt::timeout(Duration::from_secs(5), tcp.read_to_end(&mut answer)).await;
            assert!(read.is_ok(), "the connection closes");
            assert!(started.elapsed() < Duration::from_secs(2));
            let answer = String::from_utf8_lossy(&answer);
            assert_eq!(
                answer.matches("pong").count(),
                before.matches("GET").count()
            );
        }
        server.shutdown().await;
    });
}

/// What requests with odd or bad framing are answered, one per connection:
/// refused with 400 and closed, or taken. Chunked with a length too is
/// read as chunked and then closes the connection.
#[test]
fn odd_and_bad_framing() {
    rt::test(|| async {
        let server = serve(pages()).await;
        for (request, status) in [
            ("GET /ping HTTP/2.0\r\nhost: test\r\n\r\n", "400"),
            (
                "GET /ping HTTP/1.1\r\nhost: test\r\ntransfer-encoding: gzip\r\n\r\n",
                "400",
            ),
            (
                "GET /ping HTTP/1.1\r\nhost: test\r\ncontent-length: x\r\n\r\n",
                "400",
            ),
            (
                "GET /ping HTTP/1.1\r\nhost: test\r\ncontent-length: 1\r\ncontent-length: 2\r\n\r\n",
                "400",
            ),
            (
                "GET /ping HTTP/1.1\r\nhost: test\r\ntransfer-encoding: chunked\r\ncontent-length: 3\r\n\r\n0\r\n\r\n",
                "200",
            ),
            // Taken, as before hyper: bare-LF line ends, and repeated equal
            // lengths.
            (
                "GET /ping HTTP/1.1\nhost: test\nconnection: close\n\n",
                "200",
            ),
            (
                "POST /ping HTTP/1.1\r\nhost: test\r\ncontent-length: 1\r\ncontent-length: 1\r\nconnection: close\r\n\r\nx",
                "200",
            ),
            // Taken (was refused with 501): `chunked` twice.
            (
                "POST /ping HTTP/1.1\r\nhost: test\r\ntransfer-encoding: chunked\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n0\r\n\r\n",
                "200",
            ),
            // Refused, as before hyper: obs-fold, a space before the colon.
            (
                "GET /ping HTTP/1.1\r\nhost: test\r\nx-a: 1\r\n folded\r\n\r\n",
                "400",
            ),
            ("GET /ping HTTP/1.1\r\nhost : test\r\n\r\n", "400"),
            // Refused with 400 (was 501): `chunked, identity`.
            (
                "POST /ping HTTP/1.1\r\nhost: test\r\ntransfer-encoding: chunked, identity\r\n\r\n0\r\n\r\n",
                "400",
            ),
            // Refused with 400 (was taken): a transfer-encoding on HTTP/1.0.
            (
                "POST /ping HTTP/1.0\r\ntransfer-encoding: chunked\r\n\r\n0\r\n\r\n",
                "400",
            ),
        ] {
            let answer = exchange(server.addr, request.as_bytes()).await;
            assert!(answer.starts_with("HTTP/1."), "{request:?}: {answer}");
            assert_eq!(answer.get(9..12), Some(status), "{request:?}: {answer}");
            assert_eq!(answer.matches("HTTP/1.").count(), 1, "{answer}");
        }
        server.shutdown().await;
    });
}

/// A request with both `transfer-encoding: chunked` and `content-length`
/// is read as chunked, and the connection closes after its answer: a
/// request smuggled behind it, where the length would have it be body, is
/// never served.
#[test]
fn a_request_smuggled_behind_both_framings_is_never_served() {
    rt::test(|| async {
        let server = serve(pages()).await;
        let smuggled = "GET /ping HTTP/1.1\r\nhost: test\r\n\r\n";
        let request = format!(
            "POST /ping HTTP/1.1\r\nhost: test\r\ntransfer-encoding: chunked\r\ncontent-length: {}\r\n\r\n0\r\n\r\n{smuggled}",
            5 + smuggled.len()
        );
        let answer = exchange(server.addr, request.as_bytes()).await;
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        assert!(answer.contains("connection: close"), "{answer}");
        assert_eq!(answer.matches("HTTP/1.1").count(), 1, "{answer}");
        server.shutdown().await;
    });
}
