//! The client's HTTP/2 connection and call streams against a raw h2
//! server over the in-process pipe: the edges gRPC calls don't reach in
//! order (polls out of turn, a closed connection, resets and GOAWAYs the
//! server picks, failed handshakes).

use std::cell::RefCell;
use std::future::{Future, poll_fn};
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use h2::Reason;
use http::{Request, StatusCode};

use super::endpoint::Endpoint;
use super::http2::Http2;
use super::transport::{CallStream, ClientTransport, Peer, Reset};
use crate::codec::Chunk;
use crate::transport::in_process::{DuplexStream, InProcessListener, connect};
use crate::transport::transport_tests::{RUNTIME_EVENTS, capture, logged};
use crate::{Code, rt};

type Accepted = (Request<h2::RecvStream>, h2::server::SendResponse<Bytes>);

/// A raw h2 server's connection, and the requests it accepted.
struct RawServer {
    accepted: Rc<RefCell<Vec<Accepted>>>,
    /// Set once the connection ended.
    done: Rc<RefCell<bool>>,
}

impl RawServer {
    /// The next request, waiting up to 10 s for it.
    async fn next(&self) -> Accepted {
        for _ in 0..10_000 {
            if let Some(request) = self.accepted.borrow_mut().pop() {
                return request;
            }
            rt::sleep(Duration::from_millis(1)).await;
        }
        panic!("no request came");
    }

    /// Waits up to 10 s for the connection to end.
    async fn ended(&self) {
        for _ in 0..10_000 {
            if *self.done.borrow() {
                return;
            }
            rt::sleep(Duration::from_millis(1)).await;
        }
        panic!("the connection didn't end");
    }
}

/// Serves `io` with `builder`, keeping what it accepts; `shutdown`, once
/// set, makes it send GOAWAY with that reason at once.
fn serve(
    io: DuplexStream,
    builder: h2::server::Builder,
    shutdown: Rc<RefCell<Option<Reason>>>,
) -> RawServer {
    let accepted = Rc::new(RefCell::new(Vec::new()));
    let done = Rc::new(RefCell::new(false));
    let (into, ended) = (accepted.clone(), done.clone());
    rt::spawn(async move {
        let mut conn = builder.handshake::<_, Bytes>(io).await.unwrap();
        loop {
            let next = poll_fn(|cx| {
                if let Some(reason) = shutdown.borrow_mut().take() {
                    conn.abrupt_shutdown(reason);
                }
                conn.poll_accept(cx)
            })
            .await;
            match next {
                Some(Ok(request)) => into.borrow_mut().push(request),
                Some(Err(_)) | None => break,
            }
        }
        // Until the client goes: the GOAWAY and resets still go out.
        let _ = poll_fn(|cx| conn.poll_closed(cx)).await;
        *ended.borrow_mut() = true;
    })
    .detach();
    RawServer { accepted, done }
}

/// A connection from `endpoint` to a raw h2 server built with `builder`.
async fn connected(
    endpoint: &Endpoint,
    builder: h2::server::Builder,
) -> (Rc<Http2>, RawServer, Rc<RefCell<Option<Reason>>>) {
    let listener = InProcessListener::new();
    let client = connect(listener.id()).unwrap();
    let shutdown = Rc::new(RefCell::new(None));
    let server = serve(listener.accept().await.unwrap(), builder, shutdown.clone());
    let http2 = Http2::handshake(client, endpoint, Peer::default())
        .await
        .unwrap();
    (http2, server, shutdown)
}

fn endpoint() -> Endpoint {
    Endpoint::from_static("http://localhost")
}

fn request() -> Request<()> {
    Request::builder()
        .method("POST")
        .uri("http://localhost/t.Svc/Echo")
        .header("content-type", "application/grpc")
        .body(())
        .unwrap()
}

async fn open(http2: &Rc<Http2>) -> Box<dyn CallStream> {
    match http2.clone().open(request()).await {
        Ok(call) => call,
        Err(status) => panic!("the call didn't open: {status:?}"),
    }
}

fn response(end: bool) -> http::Response<()> {
    let mut head = http::Response::builder()
        .status(200)
        .header("content-type", "application/grpc");
    if end {
        head = head.header("grpc-status", "0");
    }
    head.body(()).unwrap()
}

/// A closed connection fails its calls' every step with the close's
/// status, opens no more, and stops after its grace when a call that is
/// never polled again holds its stream.
#[test]
fn a_closed_connection_ends_its_calls() {
    let ((), events) = capture(|| {
        rt::test(|| async {
            let (http2, server, _) = connected(&endpoint(), h2::server::Builder::new()).await;
            let mut call = open(&http2).await;
            // Never polled again: it holds its stream past the close.
            let _held = open(&http2).await;
            let _first = server.next().await;
            let _second = server.next().await;
            assert_eq!(http2.goaway_code(), None);
            http2.close();
            let capacity = poll_fn(|cx| call.poll_capacity(cx, 10)).await;
            assert!(capacity.is_err());
            // The stream was let go: what sends is refused or skipped.
            assert!(call.send_data(Chunk::end()).is_err());
            assert!(call.send_last_data(Chunk::end()).is_err());
            call.close_send();
            call.reset(Reset::Cancel);
            let head = poll_fn(|cx| call.poll_head(cx, false)).await;
            assert_eq!(head.err().map(|s| s.code()), Some(Code::Cancelled));
            let data = poll_fn(|cx| call.poll_data(cx, false)).await;
            assert_eq!(
                data.and_then(Result::err).map(|s| s.code()),
                Some(Code::Cancelled)
            );
            assert_eq!(poll_fn(|cx| call.poll_trailers(cx)).await, None);
            assert_eq!(
                call.closed().map(|s| s.message().to_owned()),
                Some("the channel was closed".to_owned())
            );
            let again = http2.clone().open(request()).await;
            assert_eq!(again.err().map(|s| s.code()), Some(Code::Cancelled));
            // The held stream keeps h2 from closing: the grace ends it.
            server.ended().await;
        });
    });
    assert!(
        !RUNTIME_EVENTS || logged(&events, &["closing connection", "the channel was closed"]),
        "{events:?}"
    );
    assert!(
        !RUNTIME_EVENTS || logged(&events, &["let go of, and not closed within the grace"]),
        "{events:?}"
    );
}

/// Polls out of turn: no data or trailers before the head, and the head
/// only once.
#[test]
fn polls_out_of_turn_get_nothing() {
    rt::test(|| async {
        let (http2, server, _) = connected(&endpoint(), h2::server::Builder::new()).await;
        let mut call = open(&http2).await;
        let (_, mut respond) = server.next().await;
        // Before the head: nothing to read, nothing to release.
        assert!(matches!(
            poll_fn(|cx| Poll::Ready(call.poll_data(cx, false))).await,
            Poll::Ready(None)
        ));
        assert!(matches!(
            poll_fn(|cx| Poll::Ready(call.poll_trailers(cx))).await,
            Poll::Ready(None)
        ));
        call.release_capacity(0);
        respond.send_response(response(true), true).unwrap();
        let head = poll_fn(|cx| call.poll_head(cx, false)).await.unwrap();
        assert_eq!(head.status, StatusCode::OK);
        assert!(head.end_stream);
        let again = poll_fn(|cx| call.poll_head(cx, false)).await;
        let status = again.err().unwrap();
        assert_eq!(status.code(), Code::Internal);
        assert_eq!(status.message(), "the response head was taken");
    });
}

/// A reset for a response that broke gRPC's rules goes out as
/// PROTOCOL_ERROR.
#[test]
fn a_protocol_error_reset_reaches_the_server() {
    rt::test(|| async {
        let (http2, server, _) = connected(&endpoint(), h2::server::Builder::new()).await;
        let mut call = open(&http2).await;
        let (request, _respond) = server.next().await;
        call.reset(Reset::ProtocolError);
        let mut body = request.into_body();
        let error = body.data().await.unwrap().unwrap_err();
        assert_eq!(error.reason(), Some(Reason::PROTOCOL_ERROR));
    });
}

/// A call waiting for send window when the server resets its stream
/// can't send.
#[test]
fn a_reset_while_waiting_for_window_closes_the_send_side() {
    rt::test(|| async {
        let mut builder = h2::server::Builder::new();
        builder.initial_window_size(0);
        let (http2, server, _) = connected(&endpoint(), builder).await;
        let mut call = open(&http2).await;
        let (_, mut respond) = server.next().await;
        let mut waiting = std::pin::pin!(poll_fn(|cx| call.poll_capacity(cx, 10)));
        assert!(
            poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx)))
                .await
                .is_pending(),
            "a zero window gives no room"
        );
        respond.send_reset(Reason::CANCEL);
        assert!(waiting.await.is_err());
    });
}

/// One keep-alive PING at a time; its ACK wakes the one waiting for it.
#[test]
fn one_keepalive_ping_at_a_time() {
    rt::test(|| async {
        let (http2, _server, _) = connected(&endpoint(), h2::server::Builder::new()).await;
        assert!(http2.send_ping());
        assert!(!http2.send_ping(), "one is out");
        rt::timeout(Duration::from_secs(10), poll_fn(|cx| http2.poll_pong(cx)))
            .await
            .expect("the PING's ACK");
        assert!(http2.send_ping(), "the last was answered");
    });
}

/// A GOAWAY with an error fails the call waiting for its head as
/// unavailable, and the connection keeps the GOAWAY's code.
#[test]
fn a_goaway_with_an_error_fails_waiting_calls() {
    rt::test(|| async {
        let (http2, server, shutdown) = connected(&endpoint(), h2::server::Builder::new()).await;
        let mut call = open(&http2).await;
        let _request = server.next().await;
        *shutdown.borrow_mut() = Some(Reason::PROTOCOL_ERROR);
        // Another stream nudges the server's task to send it.
        let _nudge = http2.clone().open(request()).await;
        let head = poll_fn(|cx| call.poll_head(cx, false)).await;
        assert_eq!(head.err().map(|s| s.code()), Some(Code::Unavailable));
        assert!(!call.refused());
        assert_eq!(http2.goaway_code(), Some(u32::from(Reason::PROTOCOL_ERROR)));
    });
}

/// A peer that takes the connection and closes it before its preface
/// fails the dial, as does one already gone when the preface goes out.
#[test]
fn a_peer_that_never_speaks_http2_fails_the_handshake() {
    let ((), events) = capture(|| {
        rt::test(|| async {
            let listener = InProcessListener::new();
            let client = connect(listener.id()).unwrap();
            let server = listener.accept().await.unwrap();
            rt::spawn(async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let mut server = server;
                let mut preface = [0; 24];
                let _ = server.read_exact(&mut preface).await;
                let _ = server.shutdown().await;
            })
            .detach();
            let closed = Http2::handshake(client, &endpoint(), Peer::default()).await;
            let status = closed.err().unwrap();
            assert_eq!(status.code(), Code::Unavailable);
            assert!(
                status
                    .message()
                    .contains("before the server's HTTP/2 preface"),
                "{status:?}"
            );

            let client = connect(listener.id()).unwrap();
            drop(listener.accept().await.unwrap());
            let gone = Http2::handshake(client, &endpoint(), Peer::default()).await;
            let status = gone.err().unwrap();
            assert_eq!(status.code(), Code::Unavailable);
            assert!(status.message().contains("http2 handshake"), "{status:?}");
        });
    });
    assert!(
        !RUNTIME_EVENTS
            || logged(
                &events,
                &["HTTP/2 handshake failed", "before the server's preface"]
            ),
        "{events:?}"
    );
}

/// Data that comes after the connection was closed starts no BDP ping:
/// there is no PING handle left to send one with.
#[test]
fn no_bdp_ping_after_the_close() {
    rt::test(|| async {
        let endpoint = endpoint().http2_adaptive_window(true);
        let (http2, server, _) = connected(&endpoint, h2::server::Builder::new()).await;
        // Never polled: it keeps its stream open past the close.
        let _held = open(&http2).await;
        let (_, mut respond) = server.next().await;
        http2.close();
        let mut send = respond.send_response(response(false), false).unwrap();
        send.reserve_capacity(4096);
        let capacity = poll_fn(|cx| send.poll_capacity(cx)).await;
        assert!(matches!(capacity, Some(Ok(n)) if n > 0), "{capacity:?}");
        send.send_data(Bytes::from(vec![0; 4096]), false).unwrap();
        // The client reads it, then lets go after the grace.
        server.ended().await;
    });
}

/// A response advertising HTTP/3 makes way for it: the connection takes
/// no new calls, and says why.
#[cfg(all(feature = "http3", feature = "tls-webpki-roots"))]
#[test]
fn an_http3_advertisement_moves_new_calls() {
    let ((), events) = capture(|| {
        rt::test(|| async {
            let endpoint = Endpoint::from_static("https://h3-advertiser.test:443")
                .tls_config(crate::transport::ClientTlsConfig::new().with_webpki_roots())
                .unwrap();
            let (http2, server, _) = connected(&endpoint, h2::server::Builder::new()).await;
            let mut call = open(&http2).await;
            let (_, mut respond) = server.next().await;
            let mut head = response(true);
            head.headers_mut()
                .insert("alt-svc", "h3=\":443\"; ma=60".parse().unwrap());
            respond.send_response(head, true).unwrap();
            poll_fn(|cx| call.poll_head(cx, false)).await.unwrap();
            assert!(http2.is_ended(), "it takes no new calls");
        });
    });
    assert!(
        !RUNTIME_EVENTS || logged(&events, &["moving new calls", "h3=\\\":443\\\""]),
        "{events:?}"
    );
}
