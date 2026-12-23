//! One HTTP/1.1 exchange's edges, through the pass-through translating
//! adapter of `http1_serving`: a shutdown while a call runs, an answer that
//! comes before the request body ends, a body that never ends, a client
//! that closes mid-body, a big response to a client slow to read, and a call
//! refused before it starts. On compio.

use crate::common;
use crate::http1_serving::server;

use std::time::Duration;

use bytes::Bytes;
use common::script::*;
use common::*;
use grpc_compio::{Status, rt};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// A translated request head with `extra` headers (each ending in CRLF).
fn head(extra: &str) -> Vec<u8> {
    format!(
        "POST /e2e.Slot/x HTTP/1.1\r\nhost: test\r\ncontent-type: application/grpc-web+test\r\n{extra}\r\n"
    )
    .into_bytes()
}

/// Reads from `tcp` until it closes, for at most 10 s.
async fn read_all(tcp: &mut rt::TcpStream) -> String {
    let mut answer = Vec::new();
    let _ = rt::timeout(Duration::from_secs(10), tcp.read_to_end(&mut answer)).await;
    String::from_utf8_lossy(&answer).into_owned()
}

async fn send(tcp: &mut rt::TcpStream, bytes: &[u8]) {
    tcp.write_all(bytes).await.unwrap();
    tcp.flush().await.unwrap();
}

/// A shutdown while a call runs: the call finishes, its answer goes out,
/// then the connection closes.
#[test]
fn a_shutdown_while_a_call_runs_closes_after_it() {
    rt::test(|| async {
        let go = Trigger::default();
        let handler = {
            let go = go.clone();
            script(move |mut call| {
                let go = go.clone();
                async move {
                    let message = call.requests.single().await.unwrap();
                    go.wait().await;
                    let _ = call.responses.send_message(message).await;
                    Status::ok("")
                }
            })
        };
        let server_ = start(handler, server()).await;
        let mut tcp = rt::TcpStream::connect(server_.addr).await.unwrap();
        let body = framed(b"late");
        let mut request = head(&format!("content-length: {}\r\n", body.len()));
        request.extend_from_slice(&body);
        send(&mut tcp, &request).await;
        rt::sleep(Duration::from_millis(100)).await;
        let stopping = rt::spawn(server_.shutdown());
        rt::sleep(Duration::from_millis(100)).await;
        go.fire();
        let answer = read_all(&mut tcp).await;
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        assert!(answer.contains("late"), "{answer}");
        rt::timeout(Duration::from_secs(10), stopping)
            .await
            .expect("the server returns")
            .unwrap();
    });
}

/// The handler answers at once, before the request body has all come: the
/// rest is read past, and the connection takes the next request.
#[test]
fn an_answer_before_the_body_ends_reads_past_the_rest() {
    rt::test(|| async {
        let handler = script(|_call| async { Status::unimplemented("not here") });
        let server_ = start(handler, server()).await;
        let mut tcp = rt::TcpStream::connect(server_.addr).await.unwrap();
        let body = framed(&[1u8; 64]);
        let mut request = head(&format!("content-length: {}\r\n", body.len()));
        request.extend_from_slice(&body[..10]);
        send(&mut tcp, &request).await;
        rt::sleep(Duration::from_millis(100)).await;
        // The rest of the body, then a second request that closes.
        send(&mut tcp, &body[10..]).await;
        rt::sleep(Duration::from_millis(50)).await;
        let mut second = head("content-length: 0\r\nconnection: close\r\n");
        second.extend_from_slice(b"");
        send(&mut tcp, &second).await;
        let answer = read_all(&mut tcp).await;
        assert_eq!(answer.matches("HTTP/1.1 200").count(), 2, "{answer}");
        server_.shutdown().await;
    });
}

/// A body that never ends, which the handler doesn't read, is read past
/// only up to the window: the connection closes rather than read on.
#[test]
fn an_endless_unread_body_does_not_keep_the_connection() {
    rt::test(|| async {
        let handler = script(|_call| async { Status::unimplemented("not here") });
        let server_ = start(handler, server()).await;
        let mut tcp = rt::TcpStream::connect(server_.addr).await.unwrap();
        send(&mut tcp, &head("transfer-encoding: chunked\r\n")).await;
        let (mut read, mut write) = tokio::io::split(&mut tcp);
        let feeding = async {
            // Chunks until the server closes, for at most 10 s.
            let chunk = vec![0u8; 0x10000];
            while write.write_all(b"10000\r\n").await.is_ok()
                && write.write_all(&chunk).await.is_ok()
                && write.write_all(b"\r\n").await.is_ok()
            {}
        };
        let reading = async {
            let mut answer = Vec::new();
            let _ = rt::timeout(Duration::from_secs(10), read.read_to_end(&mut answer)).await;
            String::from_utf8_lossy(&answer).into_owned()
        };
        let feeding = rt::timeout(Duration::from_secs(10), feeding);
        let (fed, answer) = futures_util::future::join(feeding, reading).await;
        assert!(fed.is_ok(), "the server read on: {answer}");
        assert!(answer.starts_with("HTTP/1.1 200"), "{answer}");
        assert!(answer.contains("grpc-status: 12"), "{answer}");
        server_.shutdown().await;
    });
}

/// The client closes in the middle of the request body: the call ends,
/// and so does the connection.
#[test]
fn a_client_that_closes_mid_body_ends_the_exchange() {
    rt::test(|| async {
        let handler = script(|mut call| async move {
            match call.requests.single().await {
                Ok(_) => Status::ok(""),
                Err(status) => status,
            }
        });
        let server_ = start(handler, server()).await;
        let mut tcp = rt::TcpStream::connect(server_.addr).await.unwrap();
        let mut request = head("content-length: 100\r\n");
        request.extend_from_slice(&[0u8, 0, 0, 0, 95, 1, 2, 3]);
        send(&mut tcp, &request).await;
        rt::sleep(Duration::from_millis(50)).await;
        tcp.shutdown().await.unwrap();
        let _ = read_all(&mut tcp).await;
        rt::timeout(Duration::from_secs(10), server_.shutdown())
            .await
            .expect("the server returns");
    });
}

/// A response bigger than the socket takes at once, to a client that
/// waits before reading: the server writes it as the client reads.
#[test]
fn a_big_response_goes_out_as_the_client_reads() {
    rt::test(|| async {
        const LEN: usize = 2 * 1024 * 1024;
        let handler = script(|mut call| async move {
            let _ = call.requests.single().await;
            match call
                .responses
                .send_message(Bytes::from(vec![9u8; LEN]))
                .await
            {
                Ok(()) => Status::ok(""),
                Err(status) => status,
            }
        });
        let server_ = start(handler, server()).await;
        let mut tcp = rt::TcpStream::connect(server_.addr).await.unwrap();
        let body = framed(b"go");
        let mut request = head(&format!(
            "content-length: {}\r\nconnection: close\r\n",
            body.len()
        ));
        request.extend_from_slice(&body);
        send(&mut tcp, &request).await;
        rt::sleep(Duration::from_millis(200)).await;
        let mut answer = Vec::new();
        let _ = rt::timeout(Duration::from_secs(10), tcp.read_to_end(&mut answer)).await;
        assert!(answer.len() > LEN, "{} bytes", answer.len());
        assert!(answer.starts_with(b"HTTP/1.1 200"));
        server_.shutdown().await;
    });
}

/// A translated call whose head isn't valid gRPC (a malformed timeout) is
/// refused before it starts.
#[test]
fn a_translated_call_with_a_bad_head_is_refused() {
    rt::test(|| async {
        let server_ = start(script(|_call| async { Status::ok("") }), server()).await;
        let mut tcp = rt::TcpStream::connect(server_.addr).await.unwrap();
        let request = head("grpc-timeout: soon\r\ncontent-length: 0\r\nconnection: close\r\n");
        send(&mut tcp, &request).await;
        let answer = read_all(&mut tcp).await;
        assert!(answer.starts_with("HTTP/1.1 "), "{answer}");
        assert!(!answer.contains("grpc-status: 0"), "{answer}");
        server_.shutdown().await;
    });
}

/// Sets its flag when dropped: a handler holding one learns of its end.
struct Ended(std::rc::Rc<std::cell::Cell<bool>>);

impl Drop for Ended {
    fn drop(&mut self) {
        self.0.set(true);
    }
}

/// A handler that holds its call a long time without writing, and the
/// flag its end sets.
fn holding() -> (Script, std::rc::Rc<std::cell::Cell<bool>>) {
    let ended = std::rc::Rc::new(std::cell::Cell::new(false));
    let flag = ended.clone();
    let handler = script(move |_call| {
        let ended = Ended(flag.clone());
        async move {
            let _ended = ended;
            rt::sleep(Duration::from_secs(60)).await;
            Status::ok("")
        }
    });
    (handler, ended)
}

/// Waits up to `within` for `flag`.
async fn soon(flag: &std::cell::Cell<bool>, within: Duration) -> bool {
    let start = rt::now();
    while !flag.get() && start.elapsed() < within {
        rt::sleep(Duration::from_millis(10)).await;
    }
    flag.get()
}

/// A client that sent its whole request, then a few bytes of the next,
/// then closed: hyper isn't reading while the call runs, yet the call is
/// cancelled promptly.
#[test]
fn a_client_gone_after_pipelined_bytes_cancels_the_call() {
    rt::test(|| async {
        let (handler, ended) = holding();
        let server_ = start(handler, server()).await;
        let mut tcp = rt::TcpStream::connect(server_.addr).await.unwrap();
        let body = framed(b"x");
        let mut request = head(&format!("content-length: {}\r\n", body.len()));
        request.extend_from_slice(&body);
        request.extend_from_slice(b"POST /e2e.Slot/x HTTP/1.1\r\nho");
        send(&mut tcp, &request).await;
        rt::sleep(Duration::from_millis(100)).await;
        assert!(!ended.get(), "the call runs");
        drop(tcp);
        assert!(
            soon(&ended, Duration::from_secs(2)).await,
            "the call is cancelled"
        );
        server_.shutdown().await;
    });
}
