//! `HttpServer`: request bodies read piece by piece, streamed back as the
//! response, malformed; and the settings that a request never sees (TCP
//! options, the header limit, a connection gate's filter). On compio.

use std::rc::Rc;
use std::time::Duration;

use grpc_compio::server::__internal::Admission;
use grpc_compio::server::__internal::CallFilter;
use grpc_compio::server::{HttpBody, HttpServer, IncomingCall, IncomingConnection};
use grpc_compio::{Status, rt};
use http::{Request, Response, StatusCode};
use tokio::io::AsyncReadExt;

use super::http_server::{exchange, get, read_answer, send, start};

/// Reads the body piece by piece and says what it saw: the pieces, what
/// was left after them, and what a read past the end gives.
async fn pieces(request: Request<HttpBody>) -> Response<HttpBody> {
    let mut body = request.into_body();
    let mut seen = vec![format!("{body:?}")];
    while let Some(piece) = body.data().await {
        match piece {
            Ok(piece) => seen.push(String::from_utf8(piece.to_vec()).unwrap()),
            Err(error) => {
                let mut failed = Response::new(HttpBody::from(error.to_string()));
                *failed.status_mut() = StatusCode::BAD_REQUEST;
                return failed;
            }
        }
    }
    seen.push(format!("left {:?}", body.size_hint()));
    seen.push(format!("again {}", body.data().await.is_none()));
    Response::new(HttpBody::from(seen.join(",")))
}

/// Collects the body, at most 16 bytes.
async fn whole(request: Request<HttpBody>) -> Response<HttpBody> {
    match request.into_body().collect(16).await {
        Ok(body) => Response::new(HttpBody::from(body)),
        Err(error) => Response::new(HttpBody::from(error.to_string())),
    }
}

/// Answers with the request body itself, as it comes.
async fn stream_back(request: Request<HttpBody>) -> Response<HttpBody> {
    Response::new(request.into_body())
}

fn chunked(path: &str, chunks: &str) -> String {
    format!(
        "POST {path} HTTP/1.1\r\nhost: t\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n{chunks}"
    )
}

/// Two chunks and a trailer, which is skipped.
const TWO: &str = "2\r\nab\r\n2\r\ncd\r\n0\r\nx-trailer: 1\r\n\r\n";

#[test]
fn a_body_reads_piece_by_piece_and_whole() {
    rt::test(|| async {
        let server = start(
            HttpServer::builder()
                .add_service("/pieces", pieces)
                .add_service("/whole", whole)
                .add_service("/back", stream_back),
        )
        .await;
        let answer = exchange(server.addr, &chunked("/pieces", TWO)).await;
        let text = answer.text();
        assert!(text.starts_with("HttpBody(received),"), "{text}");
        assert!(text.ends_with(",left Some(0),again true"), "{text}");
        assert!(text.contains("ab") && text.contains("cd"), "{text}");
        // Collected whole from several pieces.
        let answer = exchange(server.addr, &chunked("/whole", TWO)).await;
        assert_eq!(answer.text(), "abcd");
        // A malformed chunk fails the read.
        let answer = exchange(server.addr, &chunked("/pieces", "zz\r\nab\r\n")).await;
        assert_eq!(answer.status(), 400, "{answer:?}");
        assert!(
            answer.text().starts_with("the body could not be read"),
            "{answer:?}"
        );
        // Streamed back: its length isn't known, so it goes out chunked.
        let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        send(&mut tcp, chunked("/back", TWO).as_bytes()).await;
        let mut raw = Vec::new();
        let _ = rt::timeout(Duration::from_secs(10), tcp.read_to_end(&mut raw)).await;
        let raw = String::from_utf8(raw).unwrap();
        assert!(raw.starts_with("HTTP/1.1 200"), "{raw}");
        assert!(raw.contains("transfer-encoding: chunked"), "{raw}");
        assert!(raw.contains("ab") && raw.contains("cd"), "{raw}");
        server.shutdown().await;
    });
}

/// The TCP options and the header limit take effect; a connection gate's
/// filter refuses a request as `authenticate` would.
#[test]
fn settings_and_a_gates_filter() {
    rt::test(|| async {
        let filter: Rc<dyn CallFilter> =
            Rc::new(
                |call: &IncomingCall<'_>| match call.metadata().get("x-tenant") {
                    Some(_) => Ok(()),
                    None => Err(Status::permission_denied("no tenant")),
                },
            );
        let server = start(
            HttpServer::builder()
                .max_header_size(1024)
                .tcp_nodelay(false)
                .tcp_keepalive(Duration::from_secs(60))
                .tcp_keepalive_interval(Duration::from_secs(10))
                .tcp_keepalive_retries(3)
                .connection_gate(move |_: &IncomingConnection| {
                    Admission::serve().call_filter(filter.clone())
                })
                .add_service("/", whole),
        )
        .await;
        assert_eq!(exchange(server.addr, &get("/")).await.status(), 403);
        let tenant = "GET / HTTP/1.1\r\nhost: t\r\nx-tenant: a\r\nconnection: close\r\n\r\n";
        assert_eq!(exchange(server.addr, tenant).await.status(), 200);
        let big = format!(
            "GET / HTTP/1.1\r\nhost: t\r\nx-tenant: a\r\nx-big: {}\r\nconnection: close\r\n\r\n",
            "v".repeat(2000)
        );
        let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
        send(&mut tcp, big.as_bytes()).await;
        assert_eq!(read_answer(&mut tcp, false).await.unwrap().status(), 431);
        server.shutdown().await;
    });
}

/// A request that doesn't parse is answered 400 and its connection closed,
/// which the server logs as a warning naming the client (#244); a client
/// that goes after its answer leaves none.
#[test]
fn a_request_that_does_not_parse_is_a_warning() {
    let ((), events) = crate::events::capture(|events| {
        let events = events.clone();
        rt::test(move || {
            let events = events.clone();
            async move {
                let server = start(HttpServer::builder().add_service("/whole", whole)).await;
                let answer = exchange(server.addr, &get("/whole")).await;
                assert_eq!(answer.status(), 200, "{answer:?}");
                let answer = exchange(server.addr, "NOT A REQUEST\r\n\r\n").await;
                assert_eq!(answer.status(), 400, "{answer:?}");
                events.until_logged(&["level=WARN"]).await;
                server.shutdown().await;
            }
        })
    });
    let lines = events.lines();
    assert!(
        events.logged(&[
            "level=WARN",
            "peer=127.0.0.1:",
            "HTTP/1.1 connection closed for an error"
        ]),
        "{lines:?}"
    );
    // The well-formed request before it left none.
    let warnings = lines.iter().filter(|l| l.starts_with("level=WARN"));
    assert_eq!(warnings.count(), 1, "{lines:?}");
}
