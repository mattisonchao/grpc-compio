//! A client `CallObserver` (`Channel::observer`) sees each message's
//! size on the wire and the end of each attempt but the last, as gRFC A66's
//! per-attempt metrics need, then what the call's attempts came to, as
//! gRFC A45's retry stats need. Runs on compio and on compio-sim.

use crate::common;

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use common::*;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client, RetryStats};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::{Code, Request, Response, Status, rt};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Num, Num>;

/// What the hooks saw, in order.
#[derive(Debug, Clone, PartialEq)]
enum Seen {
    Sent(usize),
    Received(usize),
    Attempt(Code, bool),
    /// `CallSpan::on_retry_stats`.
    Ended(RetryStats),
    End(Code),
}

/// Records what a call observer sees.
#[derive(Clone)]
struct Recording(Rc<RefCell<Vec<Seen>>>);

impl Recording {
    fn push(&self, seen: Seen) {
        self.0.borrow_mut().push(seen);
    }
}

impl CallObserver for Recording {
    type Span = Recording;

    fn on_start(&self, _call: &CallInfo<'_>) -> Recording {
        self.clone()
    }
}

impl CallSpan for Recording {
    fn on_message_sent_bytes(&self, size: usize) {
        self.push(Seen::Sent(size));
    }

    fn on_message_received_bytes(&self, size: usize) {
        self.push(Seen::Received(size));
    }

    fn on_attempt_end(&self, status: &Status) {
        self.push(Seen::Attempt(status.code(), false));
    }

    fn on_transparent_retry(&self) {
        let mut seen = self.0.borrow_mut();
        match seen.last_mut() {
            Some(Seen::Attempt(_, transparent)) => *transparent = true,
            other => panic!("a transparent retry after {other:?}"),
        }
    }

    fn on_retry_stats(&self, stats: RetryStats) {
        self.push(Seen::Ended(stats));
    }

    fn on_end(self, status: &Status, _elapsed: Duration) {
        self.push(Seen::End(status.code()));
    }
}

fn client(addr: std::net::SocketAddr) -> (Client<Channel>, Rc<RefCell<Vec<Seen>>>) {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    let seen = Rc::default();
    let channel = endpoint
        .connect_lazy()
        .observer(Recording(Rc::clone(&seen)));
    (Client::new(channel), seen)
}

struct Echo;

impl NamedService for Echo {
    const NAME: &'static str = "test.Echo";
}

impl Service for Echo {
    async fn call(&self, call: Call) -> Status {
        Grpc::new(Codec::default())
            .unary(
                call,
                |req| async move { Ok(Response::new(req.into_inner())) },
            )
            .await
    }
}

#[test]
fn sizes_on_the_wire_then_the_end() {
    rt::test(|| async {
        let server = start(Echo, Server::builder()).await;
        let (c, seen) = client(server.addr);
        // `value: 300` encodes as a tag byte and a two-byte varint.
        c.unary(
            Request::new(Num { value: 300 }),
            "/test.Echo/Echo",
            Codec::default(),
        )
        .await
        .unwrap();
        assert_eq!(
            *seen.borrow(),
            [
                Seen::Sent(3),
                Seen::Received(3),
                Seen::Ended(RetryStats::default()),
                Seen::End(Code::Ok),
            ]
        );
        c.inner().close();
        server.shutdown().await;
    });
}

/// A server that refuses each connection's first stream (REFUSED_STREAM)
/// and answers the others with their request message.
async fn refuse_first() -> std::net::SocketAddr {
    let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    rt::spawn(async move {
        while let Ok((io, _)) = listener.accept().await {
            rt::spawn(async move {
                let Ok(mut conn) = h2::server::handshake(io).await else {
                    return;
                };
                let first = Cell::new(true);
                while let Some(Ok((request, mut respond))) = conn.accept().await {
                    if first.replace(false) {
                        respond.send_reset(h2::Reason::REFUSED_STREAM);
                        continue;
                    }
                    rt::spawn(async move {
                        let mut body = request.into_body();
                        let mut data = Vec::new();
                        while let Some(Ok(chunk)) = body.data().await {
                            let _ = body.flow_control().release_capacity(chunk.len());
                            data.extend_from_slice(&chunk);
                        }
                        let response = http::Response::builder()
                            .status(200)
                            .header("content-type", "application/grpc")
                            .body(())
                            .unwrap();
                        let mut send = respond.send_response(response, false).unwrap();
                        let _ = send.send_data(Bytes::from(data), false);
                        let mut trailers = http::HeaderMap::new();
                        trailers.insert("grpc-status", "0".parse().unwrap());
                        let _ = send.send_trailers(trailers);
                    })
                    .detach();
                }
            })
            .detach();
        }
    })
    .detach();
    addr
}

#[test]
fn a_transparent_retry_ends_the_first_attempt_and_resends() {
    rt::test(|| async {
        let addr = refuse_first().await;
        let (c, seen) = client(addr);
        let reply = c
            .unary(
                Request::new(Num { value: 300 }),
                "/test.Echo/Echo",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(reply.into_inner().value, 300);
        assert_eq!(
            *seen.borrow(),
            [
                Seen::Sent(3),
                Seen::Attempt(Code::Unavailable, true),
                Seen::Sent(3),
                Seen::Received(3),
                Seen::Ended(one_transparent_retry()),
                Seen::End(Code::Ok),
            ]
        );
        c.inner().close();
    });
}

/// What a call with one transparent retry, made at once, comes to.
fn one_transparent_retry() -> RetryStats {
    let mut stats = RetryStats::default();
    stats.transparent_retries = 1;
    stats
}
