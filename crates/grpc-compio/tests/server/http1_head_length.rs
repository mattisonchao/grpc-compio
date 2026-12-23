//! An adapter's answers over HTTP/1.0 and 1.1, on the wire: framed by
//! their length, a `HEAD` answered with the head alone, 204 and 304 with
//! neither length nor body, so the connection serves the next request,
//! pipelined or not. On compio.

use crate::common;

use std::time::Duration;

use bytes::Bytes;
use common::script::*;
use common::*;
use grpc_compio::server::{Adapt, HttpAdapter, Server};

use crate::http1_serving::PassThrough;
use grpc_compio::{Status, rt};
use http::{Method, Response, StatusCode};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

/// More than an HTTP/1.1 exchange queues before a call's sends wait.
const BIG: usize = 100 * 1024;

/// Answers by path, `HEAD` as `GET`: `/ping` with `pong`, `/big` with
/// [`BIG`] bytes, `/sized` with `pong` (to a `HEAD`, only its length),
/// `/nothing` with 204 and `/same` with 304 (each with a body and a length
/// they can't have), `/early` with 103; with `x-web`, a translated call of
/// `e2e.Slot`.
pub(crate) struct Pages;

impl HttpAdapter for Pages {
    fn adapt(&self, head: &mut http::request::Parts) -> Adapt {
        let page = |status: StatusCode, body: Bytes| {
            let mut response = Response::new(body);
            *response.status_mut() = status;
            response
        };
        if head.headers.contains_key("x-web") {
            head.method = Method::POST;
            head.headers
                .insert("content-type", "application/grpc".parse().unwrap());
            return Adapt::Translate(Box::new(PassThrough));
        }
        let response = match head.uri.path() {
            "/ping" => page(StatusCode::OK, Bytes::from_static(b"pong")),
            "/big" => page(StatusCode::OK, Bytes::from(vec![b'x'; BIG])),
            "/sized" if head.method == Method::HEAD => {
                let mut response = page(StatusCode::OK, Bytes::new());
                response
                    .headers_mut()
                    .insert("content-length", "4".parse().unwrap());
                response
            }
            "/sized" => page(StatusCode::OK, Bytes::from_static(b"pong")),
            "/early" => page(StatusCode::EARLY_HINTS, Bytes::new()),
            "/nothing" | "/same" => {
                let status = if head.uri.path() == "/same" {
                    StatusCode::NOT_MODIFIED
                } else {
                    StatusCode::NO_CONTENT
                };
                let mut response = page(status, Bytes::from_static(b"x"));
                response
                    .headers_mut()
                    .insert("content-length", "1".parse().unwrap());
                response
            }
            _ => return Adapt::Pass,
        };
        Adapt::Respond(response)
    }
}

async fn serve() -> Running {
    let answers = script(|mut call| async move {
        match call
            .responses
            .send_message(Bytes::from_static(b"hello"))
            .await
        {
            Ok(()) => Status::ok(""),
            Err(status) => status,
        }
    });
    start(
        answers,
        Server::builder().accept_http1(true).http_adapter(Pages),
    )
    .await
}

/// Writes `requests` on `tcp` in one go.
async fn send(tcp: &mut rt::TcpStream, requests: &str) {
    tcp.write_all(requests.as_bytes()).await.unwrap();
    tcp.flush().await.unwrap();
}

/// Reads exactly `len` bytes.
async fn read(tcp: &mut rt::TcpStream, len: usize) -> String {
    let mut answer = vec![0; len];
    rt::timeout(Duration::from_secs(10), tcp.read_exact(&mut answer))
        .await
        .expect("the answer in time")
        .unwrap();
    String::from_utf8(answer).unwrap()
}

/// Reads until the server closes the connection.
async fn read_to_close(tcp: &mut rt::TcpStream) -> String {
    let mut answer = Vec::new();
    rt::timeout(Duration::from_secs(10), tcp.read_to_end(&mut answer))
        .await
        .expect("the server closes the connection")
        .unwrap();
    String::from_utf8(answer).unwrap()
}

const PONG: &str = "HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\npong";
const HEAD_PONG: &str = "HTTP/1.1 200 OK\r\ncontent-length: 4\r\n\r\n";
const CLOSING_PONG: &str = "HTTP/1.1 200 OK\r\nconnection: close\r\ncontent-length: 4\r\n\r\npong";

/// A `HEAD` gets the head a `GET` gets and no body, so the next request on
/// the kept-alive connection reads its own answer.
#[test]
fn a_head_then_a_get_on_one_connection() {
    rt::test(|| async {
        let server = serve().await;
        let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        send(&mut tcp, "HEAD /ping HTTP/1.1\r\nhost: test\r\n\r\n").await;
        assert_eq!(read(&mut tcp, HEAD_PONG.len()).await, HEAD_PONG);
        // The adapter gave only the length of the body a `GET` gets.
        send(&mut tcp, "HEAD /sized HTTP/1.1\r\nhost: test\r\n\r\n").await;
        assert_eq!(read(&mut tcp, HEAD_PONG.len()).await, HEAD_PONG);
        send(&mut tcp, "GET /ping HTTP/1.1\r\nhost: test\r\n\r\n").await;
        assert_eq!(read(&mut tcp, PONG.len()).await, PONG);
        server.shutdown().await;
    });
}

/// Pipelined requests get their answers in order, each framed by its
/// length.
#[test]
fn pipelined_requests_get_their_answers_in_order() {
    rt::test(|| async {
        let server = serve().await;
        let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        send(
            &mut tcp,
            "GET /ping HTTP/1.1\r\nhost: test\r\n\r\n\
             HEAD /ping HTTP/1.1\r\nhost: test\r\n\r\n\
             GET /sized HTTP/1.1\r\nhost: test\r\n\r\n\
             GET /ping HTTP/1.1\r\nhost: test\r\nconnection: close\r\n\r\n",
        )
        .await;
        let answer = read_to_close(&mut tcp).await;
        assert_eq!(answer, [PONG, HEAD_PONG, PONG, CLOSING_PONG].concat());
        server.shutdown().await;
    });
}

/// A body larger than the exchange's queue goes out whole, framed by its
/// length, and the connection serves on.
#[test]
fn a_big_body_goes_out_whole() {
    rt::test(|| async {
        let server = serve().await;
        let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        send(
            &mut tcp,
            "GET /big HTTP/1.1\r\nhost: test\r\n\r\nHEAD /big HTTP/1.1\r\nhost: test\r\n\r\n",
        )
        .await;
        let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {BIG}\r\n\r\n");
        let answer = read(&mut tcp, 2 * head.len() + BIG).await;
        assert_eq!(&answer[..head.len()], head);
        assert!(
            answer[head.len()..head.len() + BIG]
                .bytes()
                .all(|b| b == b'x')
        );
        assert_eq!(&answer[head.len() + BIG..], head);
        send(&mut tcp, "GET /ping HTTP/1.1\r\nhost: test\r\n\r\n").await;
        assert_eq!(read(&mut tcp, PONG.len()).await, PONG);
        server.shutdown().await;
    });
}

/// An HTTP/1.0 client is answered in HTTP/1.0. One that asks to keep the
/// connection is told it stays open, and it does; one that doesn't sees
/// it close after the answer.
#[test]
fn http10_with_and_without_keep_alive() {
    rt::test(|| async {
        let server = serve().await;
        let closing = "HTTP/1.0 200 OK\r\ncontent-length: 4\r\n\r\npong";
        let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        send(&mut tcp, "GET /ping HTTP/1.0\r\n\r\n").await;
        assert_eq!(read_to_close(&mut tcp).await, closing);

        let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        send(
            &mut tcp,
            "GET /ping HTTP/1.0\r\nconnection: keep-alive\r\n\r\n",
        )
        .await;
        let pong = "HTTP/1.0 200 OK\r\nconnection: keep-alive\r\ncontent-length: 4\r\n\r\npong";
        assert_eq!(read(&mut tcp, pong.len()).await, pong);
        send(
            &mut tcp,
            "HEAD /ping HTTP/1.0\r\nconnection: keep-alive\r\n\r\n",
        )
        .await;
        let head = "HTTP/1.0 200 OK\r\ncontent-length: 4\r\nconnection: keep-alive\r\n\r\n";
        assert_eq!(read(&mut tcp, head.len()).await, head);
        send(&mut tcp, "GET /ping HTTP/1.0\r\n\r\n").await;
        assert_eq!(read_to_close(&mut tcp).await, closing);
        server.shutdown().await;
    });
}

/// 204 and 304 answers have neither a length nor a body, whatever the
/// adapter gave, and the connection serves on.
#[test]
fn no_content_and_not_modified_have_no_length_and_no_body() {
    rt::test(|| async {
        let server = serve().await;
        let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        send(
            &mut tcp,
            "GET /nothing HTTP/1.1\r\nhost: test\r\n\r\n\
             GET /same HTTP/1.1\r\nhost: test\r\n\r\n\
             GET /ping HTTP/1.1\r\nhost: test\r\nconnection: close\r\n\r\n",
        )
        .await;
        let answer = read_to_close(&mut tcp).await;
        assert_eq!(
            answer,
            [
                "HTTP/1.1 204 No Content\r\n\r\n",
                "HTTP/1.1 304 Not Modified\r\n\r\n",
                CLOSING_PONG
            ]
            .concat()
        );
        server.shutdown().await;
    });
}

/// A call answering a `HEAD` sends its head alone, without the framing a
/// `GET` gets (`transfer-encoding: chunked`), and the next request on the
/// connection reads its own answer.
#[test]
fn a_call_answering_head_sends_its_head_alone() {
    rt::test(|| async {
        let server = serve().await;
        let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        let call = format!("{} HTTP/1.1\r\nhost: test\r\nx-web: 1\r\n\r\n", path("x"));
        send(&mut tcp, &format!("GET {call}")).await;
        // The call's answer, as a `GET` gets it, to the empty last chunk.
        let mut get = Vec::new();
        while !get.ends_with(b"\r\n0\r\n\r\n") {
            let mut byte = [0];
            tcp.read_exact(&mut byte).await.unwrap();
            get.push(byte[0]);
        }
        let get = String::from_utf8_lossy(&get).into_owned();
        let (get_head, get_body) = get.split_once("\r\n\r\n").unwrap();
        assert!(get_head.contains("transfer-encoding: chunked"), "{get}");
        assert!(get_body.contains("hello"), "{get}");
        send(
            &mut tcp,
            &format!("HEAD {call}GET /ping HTTP/1.1\r\nhost: test\r\nconnection: close\r\n\r\n"),
        )
        .await;
        let answer = read_to_close(&mut tcp).await;
        let head = get_head.replace("\r\ntransfer-encoding: chunked", "");
        assert_eq!(answer, format!("{head}\r\n\r\n{CLOSING_PONG}"));
        server.shutdown().await;
    });
}

/// hyper sends no 1xx response as an answer: an adapter's 103 goes out as
/// 500, and the connection closes.
#[test]
fn an_informational_answer_goes_out_as_500() {
    rt::test(|| async {
        let server = serve().await;
        let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        send(
            &mut tcp,
            "GET /early HTTP/1.1\r\nhost: test\r\n\r\n\
             GET /ping HTTP/1.1\r\nhost: test\r\nconnection: close\r\n\r\n",
        )
        .await;
        let answer = read_to_close(&mut tcp).await;
        assert!(answer.starts_with("HTTP/1.1 500 "), "{answer}");
        assert!(!answer.contains("pong"), "{answer}");
        server.shutdown().await;
    });
}

/// A request target in absolute form (`http://host/path`) is served by its
/// path, keeping its own authority.
#[test]
fn an_absolute_form_target_is_served() {
    rt::test(|| async {
        let server = serve().await;
        let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        send(
            &mut tcp,
            "GET http://test/ping HTTP/1.1\r\nhost: test\r\nconnection: close\r\n\r\n",
        )
        .await;
        assert_eq!(read_to_close(&mut tcp).await, CLOSING_PONG);
        server.shutdown().await;
    });
}
