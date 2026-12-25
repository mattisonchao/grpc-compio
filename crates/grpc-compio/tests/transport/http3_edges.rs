//! The HTTP/3 server at its edges, with a raw h3 client: serving on its own
//! sockets, QUIC settings, call filters and routing, and request streams the
//! client resets, stops, closes or leaves open. On compio and on compio-sim.

use crate::certs;
use crate::common;

use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use common::{Trigger, framed};
use compio::quic::h3;
use compio::quic::h3::error::Code as H3Code;
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::routing::{Lookup, Placement, Route, RouteKey, RouteRequest};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, IncomingCall, NamedService, Server, Service, Slot};
use grpc_compio::transport::{Error, ServerTlsConfig};
use grpc_compio::{Code, Request, Response, Status};
use http::HeaderMap;

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    text: String,
}

type Codec = ProstCodec<Msg, Msg>;

/// Counts the handlers that started, and those that ended without
/// finishing: dropped mid-call.
#[derive(Clone, Default)]
struct Gone {
    started: Arc<AtomicUsize>,
    gone: Arc<AtomicUsize>,
}

impl Gone {
    fn count(&self) -> usize {
        self.gone.load(Ordering::SeqCst)
    }

    /// Waits up to 10 s for `n` handlers to have started.
    async fn started(&self, n: usize) {
        for _ in 0..1000 {
            if self.started.load(Ordering::SeqCst) >= n {
                return;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        panic!("fewer than {n} handlers started");
    }

    /// Waits up to 10 s for `n` handlers to have gone.
    async fn reach(&self, n: usize) {
        for _ in 0..1000 {
            if self.count() >= n {
                return;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        panic!("{} handlers gone, not {n}", self.count());
    }
}

/// Counts its handler as started, and as gone when dropped.
struct Guard(Gone);

impl Guard {
    fn new(gone: Gone) -> Self {
        gone.started.fetch_add(1, Ordering::SeqCst);
        Guard(gone)
    }
}

impl Drop for Guard {
    fn drop(&mut self) {
        self.0.gone.fetch_add(1, Ordering::SeqCst);
    }
}

/// - `Say`: echoes;
/// - `Fail`: fails with the request's text as the message;
/// - `Hold`: never answers;
/// - `First`: answers the first message of a client stream;
/// - `Collect`: answers the count of a client stream's messages;
/// - `Stall`: takes the first message of a client stream, then nothing;
/// - `Flood`: streams 32 KiB messages without end.
#[derive(Clone, Default)]
struct Svc {
    gone: Gone,
}

impl NamedService for Svc {
    const NAME: &'static str = "e.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        let gone = self.gone.clone();
        match call.path() {
            "/e.Svc/Say" => {
                grpc.unary(
                    call,
                    |req| async move { Ok(Response::new(req.into_inner())) },
                )
                .await
            }
            "/e.Svc/Fail" => {
                grpc.unary(call, |req: Request<Msg>| async move {
                    Err::<Response<Msg>, _>(Status::not_found(req.into_inner().text))
                })
                .await
            }
            "/e.Svc/Hold" => {
                grpc.unary(call, |_req| async move {
                    let _guard = Guard::new(gone);
                    std::future::pending::<Result<Response<Msg>, Status>>().await
                })
                .await
            }
            "/e.Svc/First" => {
                grpc.client_streaming(call, |req: Request<Streaming<Msg>>| async move {
                    let mut stream = req.into_inner();
                    let first = stream.message().await?.unwrap_or_default();
                    Ok(Response::new(first))
                })
                .await
            }
            "/e.Svc/Collect" => {
                grpc.client_streaming(call, |req: Request<Streaming<Msg>>| async move {
                    let _guard = Guard::new(gone);
                    let mut stream = req.into_inner();
                    let mut n = 0;
                    while stream.message().await?.is_some() {
                        n += 1;
                    }
                    Ok(Response::new(Msg {
                        text: n.to_string(),
                    }))
                })
                .await
            }
            "/e.Svc/Stall" => {
                grpc.client_streaming(call, |req: Request<Streaming<Msg>>| async move {
                    let _guard = Guard::new(gone);
                    let mut stream = req.into_inner();
                    let _ = stream.message().await;
                    std::future::pending::<Result<Response<Msg>, Status>>().await
                })
                .await
            }
            "/e.Svc/Flood" => {
                grpc.server_streaming(call, |_req| async move {
                    let guard = Guard::new(gone);
                    let big = Msg {
                        text: "x".repeat(32 * 1024),
                    };
                    let stream = futures_util::stream::unfold(guard, move |g| {
                        let big = big.clone();
                        async move { Some((Ok::<_, Status>(big), g)) }
                    });
                    Ok(Response::new(Box::pin(stream)))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

struct Running {
    addr: SocketAddr,
    stop: Trigger,
    serving: rt::JoinHandle<Result<(), Error>>,
}

impl Running {
    async fn shutdown(self) {
        self.stop.fire();
        self.serving.await.unwrap().unwrap();
    }
}

/// Serves `svc` over HTTP/3 with `server`, which has the TLS config.
async fn start(svc: Svc, server: Server) -> Running {
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = socket.local_addr().unwrap();
    let stop = Trigger::default();
    let router = server.http3_socket(socket).add_service(svc);
    let serving = rt::spawn(router.serve_with_shutdown(stop.clone().wait()));
    Running {
        addr,
        stop,
        serving,
    }
}

type SendRequest = h3::client::SendRequest<h3::OpenStreams, Bytes>;
type ClientStream = h3::client::RequestStream<h3::BidiStream<Bytes>, Bytes>;

/// An h3 connection to `addr`, taking header blocks up to `limit`.
async fn connect(
    addr: SocketAddr,
    pki: &certs::Pki,
    limit: Option<u64>,
) -> (compio::quic::Connection, SendRequest) {
    let endpoint = compio::quic::ClientBuilder::new_with_rustls_client_config(pki.rustls_client())
        .with_alpn_protocols(&["h3"])
        .bind("127.0.0.1:0")
        .await
        .unwrap();
    let conn = endpoint
        .connect(addr, "localhost", None)
        .unwrap()
        .await
        .unwrap();
    let mut builder = h3::client::builder();
    if let Some(limit) = limit {
        builder.max_field_section_size(limit);
    }
    let (mut driver, send) = builder.build::<_, _, Bytes>(conn.clone()).await.unwrap();
    rt::spawn(async move {
        let _endpoint = endpoint;
        let _ = std::future::poll_fn(|cx| driver.poll_close(cx)).await;
    })
    .detach();
    (conn, send)
}

fn request(addr: SocketAddr, method: &str, extra: &[(&str, &str)]) -> http::Request<()> {
    let mut req = http::Request::builder()
        .method("POST")
        .uri(format!("https://localhost:{}/e.Svc/{method}", addr.port()))
        .header("content-type", "application/grpc")
        .header("te", "trailers");
    for (k, v) in extra {
        req = req.header(*k, *v);
    }
    req.body(()).unwrap()
}

fn say(text: &str) -> Bytes {
    framed(&prost::Message::encode_to_vec(&Msg { text: text.into() }))
}

/// The status a whole response ends with, and its messages' bytes.
async fn finish(stream: &mut ClientStream) -> (Status, Bytes) {
    let response = stream.recv_response().await.unwrap();
    let mut data = BytesMut::new();
    while let Some(mut chunk) = stream.recv_data().await.unwrap() {
        data.put(chunk.copy_to_bytes(chunk.remaining()));
    }
    let trailers = stream.recv_trailers().await.unwrap();
    let grpc: HeaderMap = trailers.unwrap_or_else(|| response.headers().clone());
    (Status::from_header_map(&grpc).unwrap(), data.freeze())
}

/// One unary call: its status.
async fn unary(send: &mut SendRequest, req: http::Request<()>, body: Bytes) -> Status {
    let mut stream = send.send_request(req).await.unwrap();
    stream.send_data(body).await.unwrap();
    stream.finish().await.unwrap();
    finish(&mut stream).await.0
}

// --- Serving ------------------------------------------------------------------

/// A server binds its own UDP socket, or a TCP listener and a UDP socket on
/// one port, and stops on its signal.
#[test]
fn a_server_binds_its_own_sockets() {
    let pki = Arc::new(certs::Pki::new());
    rt::test(|| {
        let tls = pki.server();
        async move {
            for http3_only in [true, false] {
                Server::builder()
                    .listen("127.0.0.1:0".parse().unwrap())
                    .http3(true)
                    .http3_only(http3_only)
                    .tls_config(tls.clone())
                    .unwrap()
                    .add_service(Svc::default())
                    .serve_with_shutdown(async {})
                    .await
                    .unwrap();
            }
        }
    });
}

/// QUIC protects its first packets with TLS_AES_128_GCM_SHA256: a TLS
/// config without it can't serve HTTP/3.
#[test]
fn a_tls_config_without_quics_initial_suite_cannot_serve() {
    let pki = Arc::new(certs::Pki::new());
    rt::test(|| {
        let mut config = pki.rustls_server();
        #[allow(deprecated)]
        let provider = Arc::new(rustls::crypto::CryptoProvider {
            cipher_suites: vec![rustls::crypto::ring::cipher_suite::TLS13_AES_256_GCM_SHA384],
            ..rustls::crypto::ring::default_provider()
        });
        let rebuilt = rustls::ServerConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .unwrap()
            .with_no_client_auth()
            .with_cert_resolver(config.cert_resolver.clone());
        config = rebuilt;
        let tls = ServerTlsConfig::from_rustls(Arc::new(config));
        async move {
            let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
            let err = Server::builder()
                .http3_socket(socket)
                .tls_config(tls)
                .unwrap()
                .add_service(Svc::default())
                .serve_with_shutdown(async {})
                .await
                .unwrap_err();
            assert!(err.to_string().contains("HTTP/3 needs TLS 1.3"), "{err}");
        }
    });
}

/// A stream limit, keep-alive pings and no connection-ID steering: calls
/// are served as ever.
#[test]
fn a_stream_limit_and_keepalive_without_steering_serve_calls() {
    let pki = Arc::new(certs::Pki::new());
    rt::test(|| {
        let tls = pki.server();
        let pki = pki.clone();
        async move {
            let server = Server::builder()
                .tls_config(tls)
                .unwrap()
                .max_concurrent_streams(4)
                .http2_keepalive_interval(Duration::from_secs(1))
                .http3_steering(false);
            let server = start(Svc::default(), server).await;
            let (_conn, mut send) = connect(server.addr, &pki, None).await;
            let status = unary(&mut send, request(server.addr, "Say", &[]), say("hi")).await;
            assert_eq!(status.code(), Code::Ok, "{status:?}");
            drop(send);
            server.shutdown().await;
        }
    });
}

/// The server's call filter refuses HTTP/3 calls too, before routing.
#[test]
fn the_call_filter_refuses_http3_calls() {
    let pki = Arc::new(certs::Pki::new());
    rt::test(|| {
        let tls = pki.server();
        let pki = pki.clone();
        async move {
            let server = Server::builder().tls_config(tls).unwrap().call_filter(
                |call: &IncomingCall<'_>| {
                    if call.path().ends_with("/Fail") {
                        return Err(Status::permission_denied("filtered"));
                    }
                    Ok(())
                },
            );
            let server = start(Svc::default(), server).await;
            let (_conn, mut send) = connect(server.addr, &pki, None).await;
            let status = unary(&mut send, request(server.addr, "Fail", &[]), say("x")).await;
            assert_eq!(status.code(), Code::PermissionDenied, "{status:?}");
            assert_eq!(status.message(), "filtered");
            drop(send);
            server.shutdown().await;
        }
    });
}

/// Knows no key: every lookup misses, and resolving finds no owner.
#[derive(Clone)]
struct Unknown;

impl Placement for Unknown {
    fn lookup(&self, _key: RouteKey) -> Lookup {
        Lookup::Miss
    }
}

/// Slot routing over HTTP/3: a call the router rejects is answered with
/// its status; one whose key the placement must resolve runs once it has;
/// one it sends to `Route::Bridge` fails `Unavailable`, since the server
/// has no bridge.
#[test]
fn routing_rejects_and_resolves_http3_calls() {
    let pki = Arc::new(certs::Pki::new());
    rt::test(|| {
        let tls = pki.server();
        let pki = pki.clone();
        async move {
            let handle = Slot::new("h3")
                .add_server(move |_slot| {
                    Server::builder()
                        .listen("127.0.0.1:0".parse().unwrap())
                        .http3_only(true)
                        .tls_config(tls)
                        .unwrap()
                        .route_by(Unknown, |req: &RouteRequest| {
                            if req.metadata().contains_key("x-bridge") {
                                Route::Bridge
                            } else if req.metadata().contains_key("x-reject") {
                                Route::Reject(Status::invalid_argument("rejected"))
                            } else {
                                Route::Key(RouteKey::from(7u64))
                            }
                        })
                        .add_service(Svc::default())
                })
                .serve();
            handle.ready().await.unwrap();
            let addr = handle.local_addrs()[0];
            let (_conn, mut send) = connect(addr, &pki, None).await;
            let rejected = unary(
                &mut send,
                request(addr, "Say", &[("x-reject", "1")]),
                say("x"),
            )
            .await;
            assert_eq!(rejected.code(), Code::InvalidArgument, "{rejected:?}");
            let bridged = unary(
                &mut send,
                request(addr, "Say", &[("x-bridge", "1")]),
                say("x"),
            )
            .await;
            assert_eq!(bridged.code(), Code::Unavailable, "{bridged:?}");
            let resolved = unary(&mut send, request(addr, "Say", &[]), say("x")).await;
            assert_eq!(resolved.code(), Code::Ok, "{resolved:?}");
            drop(send);
            handle.shutdown();
            handle.await.unwrap();
        }
    });
}

// --- Request streams ------------------------------------------------------------

/// Runs `body` against a fresh server with `server`'s settings and TLS, and
/// a connection to it taking header blocks up to `limit`.
async fn with_server<F, Fut>(pki: Arc<certs::Pki>, server: Server, limit: Option<u64>, body: F)
where
    F: FnOnce(SocketAddr, compio::quic::Connection, SendRequest, Gone) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let svc = Svc::default();
    let gone = svc.gone.clone();
    let server = start(svc, server.tls_config(pki.server()).unwrap()).await;
    let (conn, send) = connect(server.addr, &pki, limit).await;
    body(server.addr, conn.clone(), send, gone).await;
    conn.close(compio::quic::VarInt::from_u32(0x100), b"");
    server.shutdown().await;
}

/// A client that resets its request mid-stream ends the call reading it.
#[test]
fn a_request_reset_mid_stream_ends_the_call() {
    let pki = Arc::new(certs::Pki::new());
    rt::test(|| {
        with_server(
            pki.clone(),
            Server::builder(),
            None,
            |addr, _, mut send, gone| async move {
                let mut stream = send
                    .send_request(request(addr, "Collect", &[]))
                    .await
                    .unwrap();
                stream.send_data(say("one")).await.unwrap();
                gone.started(1).await;
                stream.stop_stream(H3Code::H3_REQUEST_CANCELLED);
                gone.reach(1).await;
            },
        )
    });
}

/// A client that stops the response before its request has ended ends the
/// call; the server stops the request and resets the response.
#[test]
fn a_response_stopped_mid_request_ends_the_call() {
    let pki = Arc::new(certs::Pki::new());
    rt::test(|| {
        with_server(
            pki.clone(),
            Server::builder(),
            None,
            |addr, _, mut send, gone| async move {
                let mut stream = send
                    .send_request(request(addr, "Stall", &[]))
                    .await
                    .unwrap();
                stream.send_data(say("one")).await.unwrap();
                gone.started(1).await;
                stream.stop_sending(H3Code::H3_REQUEST_CANCELLED);
                gone.reach(1).await;
            },
        )
    });
}

/// A client that stops reading a response the server is still sending
/// ends the call, its send in flight reset.
#[test]
fn a_response_stopped_while_sending_ends_the_call() {
    let pki = Arc::new(certs::Pki::new());
    rt::test(|| {
        with_server(
            pki.clone(),
            Server::builder(),
            None,
            |addr, _, mut send, gone| async move {
                let mut stream = send
                    .send_request(request(addr, "Flood", &[]))
                    .await
                    .unwrap();
                stream.send_data(say("go")).await.unwrap();
                stream.finish().await.unwrap();
                stream.recv_response().await.unwrap();
                // Some of the flood, then no more reads: the server's sends
                // wait for window.
                let _ = stream.recv_data().await.unwrap();
                stream.stop_sending(H3Code::H3_REQUEST_CANCELLED);
                gone.reach(1).await;
            },
        )
    });
}

/// A connection the client closes ends the calls on it.
#[test]
fn a_closed_connection_ends_its_calls() {
    let pki = Arc::new(certs::Pki::new());
    rt::test(|| {
        with_server(
            pki.clone(),
            Server::builder(),
            None,
            |addr, conn, mut send, gone| async move {
                let mut stream = send.send_request(request(addr, "Hold", &[])).await.unwrap();
                stream.send_data(say("one")).await.unwrap();
                stream.finish().await.unwrap();
                gone.started(1).await;
                conn.close(compio::quic::VarInt::from_u32(0x100), b"");
                gone.reach(1).await;
            },
        )
    });
}

/// After a whole response, the rest of the request is read for a moment:
/// past 64 KiB, the server stops it.
#[test]
fn a_long_request_tail_after_the_response_is_stopped() {
    let pki = Arc::new(certs::Pki::new());
    rt::test(|| {
        with_server(
            pki.clone(),
            Server::builder(),
            None,
            |addr, _, mut send, _| async move {
                let mut stream = send
                    .send_request(request(addr, "First", &[]))
                    .await
                    .unwrap();
                stream.send_data(say("one")).await.unwrap();
                let (status, _) = finish(&mut stream).await;
                assert_eq!(status.code(), Code::Ok, "{status:?}");
                let piece = say(&"z".repeat(16 * 1024));
                let mut stopped = false;
                for _ in 0..200 {
                    match rt::timeout(Duration::from_secs(2), stream.send_data(piece.clone())).await
                    {
                        Ok(Ok(())) => {}
                        Ok(Err(_)) => {
                            stopped = true;
                            break;
                        }
                        Err(_) => panic!("a send waited 2 s"),
                    }
                }
                assert!(stopped, "the server kept reading");
            },
        )
    });
}

/// After a whole response, a request left open is stopped after a moment.
#[test]
fn a_request_left_open_after_the_response_is_stopped() {
    let pki = Arc::new(certs::Pki::new());
    rt::test(|| {
        with_server(
            pki.clone(),
            Server::builder(),
            None,
            |addr, _, mut send, _| async move {
                let mut stream = send
                    .send_request(request(addr, "First", &[]))
                    .await
                    .unwrap();
                stream.send_data(say("one")).await.unwrap();
                let (status, _) = finish(&mut stream).await;
                assert_eq!(status.code(), Code::Ok, "{status:?}");
                let mut stopped = false;
                for _ in 0..100 {
                    rt::sleep(Duration::from_millis(100)).await;
                    if stream.send_data(say("more")).await.is_err() {
                        stopped = true;
                        break;
                    }
                }
                assert!(stopped, "the request was never stopped");
            },
        )
    });
}

/// A Trailers-Only answer bigger than the client takes is replaced by one
/// that says so.
#[test]
fn a_trailers_only_answer_too_big_for_the_client_says_so() {
    let pki = Arc::new(certs::Pki::new());
    rt::test(|| {
        with_server(
            pki.clone(),
            Server::builder(),
            Some(512),
            |addr, _, mut send, _| async move {
                let status = unary(
                    &mut send,
                    request(addr, "Fail", &[]),
                    say(&"m".repeat(2000)),
                )
                .await;
                assert_eq!(status.code(), Code::ResourceExhausted, "{status:?}");
            },
        )
    });
}

/// A client whose QUIC handshake starts and never finishes is let go at
/// the server's handshake timeout.
#[test]
fn a_handshake_that_never_finishes_times_out() {
    let pki = Arc::new(certs::Pki::new());
    let ((), events) = crate::events::capture(|events| {
        let events = events.clone();
        rt::test(move || {
            let tls = pki.server();
            let pki = pki.clone();
            let events = events.clone();
            async move {
                let server = Server::builder()
                    .tls_config(tls)
                    .unwrap()
                    .handshake_timeout(Duration::from_millis(200));
                let server = start(Svc::default(), server).await;
                // A client's first Initial, caught on its way to a socket
                // that never answers, then replayed to the server from a
                // socket that never answers either.
                let catcher = compio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
                let to = catcher.local_addr().unwrap();
                let client =
                    compio::quic::ClientBuilder::new_with_rustls_client_config(pki.rustls_client())
                        .with_alpn_protocols(&["h3"])
                        .bind("127.0.0.1:0")
                        .await
                        .unwrap();
                let connecting = client.connect(to, "localhost", None).unwrap();
                let dialing = rt::spawn(async move {
                    let _ = connecting.await;
                });
                let compio::BufResult(caught, initial) =
                    catcher.recv_from(Vec::with_capacity(2048)).await;
                caught.unwrap();
                drop(dialing);
                drop(client);
                let replay = compio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
                let compio::BufResult(sent, _) = replay.send_to(initial, server.addr).await;
                sent.unwrap();
                for _ in 0..500 {
                    if events.logged(&["no HTTP/3 handshake in time"]) {
                        break;
                    }
                    rt::sleep(Duration::from_millis(10)).await;
                }
                server.shutdown().await;
            }
        });
    });
    assert!(
        !crate::events::RUNTIME_EVENTS || events.logged(&["no HTTP/3 handshake in time"]),
        "{:?}",
        events.lines()
    );
}

/// RFC 9114 §6.2.1: a control stream must start with SETTINGS. A client
/// whose control stream starts with DATA breaks the protocol, and the
/// server closes the connection with an error code, which it logs as a
/// warning naming the client (#244).
#[test]
fn a_protocol_error_that_ends_a_connection_is_a_warning() {
    let pki = Arc::new(certs::Pki::new());
    let ((), events) = crate::events::capture(|events| {
        let events = events.clone();
        rt::test(move || {
            let pki = pki.clone();
            let events = events.clone();
            async move {
                let server = Server::builder().tls_config(pki.server()).unwrap();
                let server = start(Svc::default(), server).await;
                let client =
                    compio::quic::ClientBuilder::new_with_rustls_client_config(pki.rustls_client())
                        .with_alpn_protocols(&["h3"])
                        .bind("127.0.0.1:0")
                        .await
                        .unwrap();
                let conn = client
                    .connect(server.addr, "localhost", None)
                    .unwrap()
                    .await
                    .unwrap();
                // Stream type 0 (control), then an empty DATA frame.
                let mut control = conn.open_uni().unwrap();
                let frame = Bytes::from_static(&[0x00, 0x00, 0x00]);
                control.write_all_chunks(&mut [frame]).await.unwrap();
                let closed = conn.closed().await;
                assert!(
                    matches!(closed, compio::quic::ConnectionError::ApplicationClosed(_)),
                    "{closed:?}"
                );
                drop(control);
                drop(client);
                if crate::events::RUNTIME_EVENTS {
                    events.until_logged(&["level=WARN"]).await;
                }
                server.shutdown().await;
            }
        });
    });
    if !crate::events::RUNTIME_EVENTS {
        return;
    }
    let lines = events.lines();
    let warnings: Vec<_> = lines
        .iter()
        .filter(|l| l.starts_with("level=WARN"))
        .collect();
    assert_eq!(warnings.len(), 1, "{lines:?}");
    for part in [
        "peer=127.0.0.1:",
        "HTTP/3 connection closed for an error",
        "code=H3_",
    ] {
        assert!(warnings[0].contains(part), "{part} in {warnings:?}");
    }
}
