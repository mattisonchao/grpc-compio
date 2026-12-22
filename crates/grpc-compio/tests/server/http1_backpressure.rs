//! HTTP/1.1 holds a client back as HTTP/2's flow control would: a request
//! body bigger than the stream window waits for the call to read it, and
//! bytes pipelined past the request stop being read once they reach the
//! read-ahead limit, until the call is answered. Through the pass-through
//! translating adapter of `http1_serving`. On compio.

use crate::common;
use crate::http1_serving::server;

use std::time::Duration;

use common::script::*;
use common::*;
use grpc_compio::{Status, rt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// Waits for `go`, then reads the whole request and answers OK.
fn reads_on(go: &Trigger) -> Script {
    let go = go.clone();
    script(move |mut call| {
        let go = go.clone();
        async move {
            go.wait().await;
            match call.requests.single().await {
                Ok(_) => Status::ok(""),
                Err(status) => status,
            }
        }
    })
}

/// A translated request head for a `len`-byte body.
fn head(len: usize, close: bool) -> Vec<u8> {
    let close = if close { "connection: close\r\n" } else { "" };
    format!(
        "POST /e2e.Slot/x HTTP/1.1\r\nhost: test\r\ncontent-type: application/grpc-web+test\r\ncontent-length: {len}\r\n{close}\r\n"
    )
    .into_bytes()
}

async fn read_all(tcp: &mut rt::TcpStream) -> String {
    let mut answer = Vec::new();
    let _ = rt::timeout(Duration::from_secs(10), tcp.read_to_end(&mut answer)).await;
    String::from_utf8_lossy(&answer).into_owned()
}

/// A body of 256 KiB against a 64 KiB stream window: the server reads one
/// window's worth, then waits for the call, which reads it all once it starts.
#[test]
fn a_body_past_the_window_waits_for_the_call() {
    rt::test(|| async {
        let go = Trigger::default();
        let server_ = start(reads_on(&go), server().initial_stream_window_size(65_535)).await;
        let mut tcp = rt::TcpStream::connect(server_.addr).await.unwrap();
        let body = framed(&vec![5u8; 256 * 1024]);
        let writer = {
            let mut request = head(body.len(), true);
            request.extend_from_slice(&body);
            rt::spawn(async move {
                tcp.write_all(&request).await.unwrap();
                tcp.flush().await.unwrap();
                tcp
            })
        };
        rt::sleep(Duration::from_millis(200)).await;
        go.fire();
        let mut tcp = writer.await.unwrap();
        let answer = read_all(&mut tcp).await;
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        // No response message: the status is in the head (Trailers-Only).
        assert!(answer.contains("grpc-status: 0"), "{answer}");
        server_.shutdown().await;
    });
}

/// A second request pipelined behind the first, longer than the read-ahead
/// limit (4 KiB here): the server stops reading at the limit while the
/// first call runs, then serves the second.
#[test]
fn pipelined_bytes_stop_at_the_read_ahead_limit() {
    rt::test(|| async {
        let go = Trigger::default();
        let server_ = start(reads_on(&go), server().http2_max_header_list_size(4096)).await;
        let mut tcp = rt::TcpStream::connect(server_.addr).await.unwrap();
        let first = framed(b"first");
        let second = framed(&vec![6u8; 32 * 1024]);
        let mut bytes = head(first.len(), false);
        bytes.extend_from_slice(&first);
        bytes.extend_from_slice(&head(second.len(), true));
        bytes.extend_from_slice(&second);
        let writer = rt::spawn(async move {
            tcp.write_all(&bytes).await.unwrap();
            tcp.flush().await.unwrap();
            tcp
        });
        rt::sleep(Duration::from_millis(200)).await;
        go.fire();
        let mut tcp = writer.await.unwrap();
        let answer = read_all(&mut tcp).await;
        assert_eq!(answer.matches("HTTP/1.1 200").count(), 2, "{answer}");
        server_.shutdown().await;
    });
}
