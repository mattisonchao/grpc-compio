//! The server's plumbing seen from a client: what a handler can read about
//! its call, how `Grpc` refuses what a method can't take, serving on an
//! address or listener of one's own, and how the slot and its connections
//! handle accept failures, handshakes that never finish, and queued calls
//! for no service.

use crate::common;

use std::cell::Cell;
use std::io;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use common::script::{open, path, script};
use common::{Trigger, call, connect, framed, framed_msg, read_answer, request};
use futures_util::StreamExt;
#[cfg(feature = "gzip")]
use grpc_compio::codec::EnabledCompressionEncodings;
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::rt;
use grpc_compio::server::{Accepted, Admission, Drain, IncomingConnection};
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::transport::Error;
use grpc_compio::{Code, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    text: String,
}

type Codec = ProstCodec<Msg, Msg>;

fn msg(text: &str) -> Msg {
    Msg {
        text: text.to_owned(),
    }
}

/// A marker a handler puts in its call's extensions.
#[derive(Clone)]
struct Marked;

/// Each method runs one kind of `Grpc` call; `Look` answers with what the
/// handler sees of its call.
struct Kinds;

impl NamedService for Kinds {
    const NAME: &'static str = "test.Kinds";
}

impl Service for Kinds {
    async fn call(&self, mut call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            "/test.Kinds/Look" => {
                let seen = format!("{call:?} {:?} {:?}", call.requests, call.responses);
                call.extensions_mut().insert(Marked);
                grpc.client_streaming(call, move |req| async move {
                    let marked = req.extensions().get::<Marked>().is_some();
                    let mut stream: Streaming<Msg> = req.into_inner();
                    let ended_at_first = stream.is_end_stream();
                    let mut count = 0;
                    while let Some(m) = stream.next().await {
                        m?;
                        count += 1;
                    }
                    let text = format!("{seen} marked={marked} ended={ended_at_first} n={count}");
                    Ok(Response::new(msg(&text)))
                })
                .await
            }
            "/test.Kinds/Unary" => {
                grpc.unary(
                    call,
                    |req| async move { Ok(Response::new(req.into_inner())) },
                )
                .await
            }
            "/test.Kinds/Stream" => {
                grpc.server_streaming(call, |req| async move {
                    let one = req.into_inner();
                    if one.text == "fail" {
                        return Err(Status::failed_precondition("no stream for you"));
                    }
                    Ok(Response::new(futures_util::stream::iter([Ok(one)])))
                })
                .await
            }
            "/test.Kinds/Bidi" => {
                grpc.streaming(
                    call,
                    |req| async move { Ok(Response::new(req.into_inner())) },
                )
                .await
            }
            _ => Status::unimplemented(""),
        }
    }
}

/// A call to `test.Kinds/method` with `body` and the extra headers.
async fn kinds(method: &str, extra: &[(&str, &str)], body: Bytes) -> common::Answer {
    let running = common::start(Kinds, Server::builder()).await;
    let mut h2 = connect(running.addr).await;
    let path = format!("/test.Kinds/{method}");
    let answer = call(&mut h2, request(&path, extra), body).await;
    running.shutdown().await;
    answer
}

/// A handler sees its call, its request and response handles printed, its
/// own extensions in the request, and whether the request has ended.
#[test]
fn a_handler_reads_its_call() {
    rt::test(|| async {
        let mut body = framed_msg(&msg("a")).to_vec();
        body.extend_from_slice(&framed_msg(&msg("b")));
        let answer = kinds("Look", &[], Bytes::from(body)).await;
        assert_eq!(answer.code(), Code::Ok, "{:?}", answer.status());
        let text = answer.decoded::<Msg>().remove(0).text;
        assert!(
            text.starts_with(
                r#"Call { path: "/test.Kinds/Look", deadline: None } Requests Responses"#
            ),
            "{text}"
        );
        assert!(text.ends_with("marked=true ended=false n=2"), "{text}");
    });
}

/// A method refuses requests in an encoding it doesn't accept, whatever its
/// kind.
#[test]
fn every_kind_of_call_refuses_an_encoding_it_does_not_accept() {
    rt::test(|| async {
        for method in ["Unary", "Look", "Stream", "Bidi"] {
            let extra = [("grpc-encoding", "gzip")];
            let answer = kinds(method, &extra, framed_msg(&msg("x"))).await;
            assert_eq!(answer.code(), Code::Unimplemented, "{method}");
        }
    });
}

/// A method that takes one request message fails INTERNAL without one.
#[test]
fn a_single_request_method_needs_its_message() {
    rt::test(|| async {
        for method in ["Unary", "Stream"] {
            let answer = kinds(method, &[], Bytes::new()).await;
            let status = answer.status();
            assert_eq!(status.code(), Code::Internal, "{method}");
            assert_eq!(
                status.message(),
                "no request message, where the method takes one"
            );
        }
    });
}

/// A client-streaming handler that fails on a message it can't decode
/// ends the call with that status.
#[test]
fn a_client_streaming_handler_error_ends_the_call() {
    rt::test(|| async {
        // Field 1, length-delimited, longer than what follows.
        let answer = kinds("Look", &[], framed(&[0x0a, 0x09, b'x'])).await;
        assert_eq!(answer.code(), Code::Internal, "{:?}", answer.status());
    });
}

/// A server-streaming handler's error is the call's status.
#[test]
fn a_server_streaming_handler_error_ends_the_call() {
    rt::test(|| async {
        let answer = kinds("Stream", &[], framed_msg(&msg("fail"))).await;
        let status = answer.status();
        assert_eq!(status.code(), Code::FailedPrecondition);
        assert_eq!(status.message(), "no stream for you");
    });
}

/// A service built with a set of encodings accepts and sends them.
#[cfg(feature = "gzip")]
#[test]
fn a_set_of_encodings_is_accepted_and_sent() {
    use grpc_compio::codec::CompressionEncoding;
    use std::io::Write;

    struct Gzip;
    impl NamedService for Gzip {
        const NAME: &'static str = "test.Gzip";
    }
    impl Service for Gzip {
        async fn call(&self, call: Call) -> Status {
            let mut encodings = EnabledCompressionEncodings::default();
            encodings.enable(CompressionEncoding::Gzip);
            Grpc::new(Codec::default())
                .accept_compressed_encodings(encodings)
                .send_compressed_encodings(encodings)
                .unary(
                    call,
                    |req| async move { Ok(Response::new(req.into_inner())) },
                )
                .await
        }
    }

    rt::test(|| async {
        let plain = prost::Message::encode_to_vec(&msg("squeezed"));
        let mut gz = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::fast());
        gz.write_all(&plain).unwrap();
        let packed = gz.finish().unwrap();
        let mut body = framed(&packed).to_vec();
        body[0] = 1;
        let running = common::start(Gzip, Server::builder()).await;
        let mut h2 = connect(running.addr).await;
        let extra = [("grpc-encoding", "gzip"), ("grpc-accept-encoding", "gzip")];
        let answer = call(
            &mut h2,
            request("/test.Gzip/Echo", &extra),
            Bytes::from(body),
        )
        .await;
        running.shutdown().await;
        assert_eq!(answer.code(), Code::Ok, "{:?}", answer.status());
        assert_eq!(answer.headers.get("grpc-encoding").unwrap(), "gzip");
        assert_eq!(answer.data[0], 1, "the answer is compressed");
    });
}

/// Echoes the request message.
fn echo() -> common::script::Script {
    script(|mut call: Call| async move {
        match call.requests.message().await {
            Ok(Some(message)) => {
                let _ = call.responses.send_message(message).await;
                Status::ok("")
            }
            Ok(None) => Status::ok(""),
            Err(status) => status,
        }
    })
}

/// Serving on an address binds it, and ends with the signal.
#[test]
fn serving_on_an_address_ends_with_its_signal() {
    rt::test(|| async {
        let stop = Trigger::default();
        stop.fire();
        let any = "127.0.0.1:0".parse().unwrap();
        Server::builder()
            .listen(any)
            .add_service(echo())
            .serve_with_shutdown(stop.wait())
            .await
            .expect("served until the signal");
    });
}

/// Serving on an address another listener holds fails to bind it.
#[test]
fn serving_on_an_address_in_use_fails_to_bind() {
    rt::test(|| async {
        let any = "127.0.0.1:0".parse().unwrap();
        let holder = Listener::bind(any, ListenerOptions::new()).await.unwrap();
        let held = holder.local_addr().unwrap();
        let served = Server::builder()
            .listen(held)
            .add_service(echo())
            .serve()
            .await;
        match served {
            Err(Error::Bind { addr, .. }) => assert_eq!(addr, held),
            other => panic!("a bind error, not {other:?}"),
        }
    });
}

/// Listener options run the configure hook on the socket before it binds,
/// and an error from it fails the bind.
#[test]
fn listener_options_configure_the_socket() {
    rt::test(|| async {
        let any = "127.0.0.1:0".parse().unwrap();
        let ran = Rc::new(Cell::new(false));
        let options = ListenerOptions::new().configure({
            let ran = ran.clone();
            move |socket| {
                ran.set(true);
                socket.set_recv_buffer_size(64 * 1024)
            }
        });
        let printed = format!("{options:?}");
        assert!(printed.contains("configure: true"), "{printed}");
        let listener = Listener::bind(any, options).await.unwrap();
        assert_eq!(listener.local_path(), None, "a TCP listener has no path");
        // compio-sim simulates sockets only: the hook isn't called there.
        assert_eq!(ran.get(), cfg!(not(compio_sim)));

        let failing = ListenerOptions::new().configure(|_| Err(io::Error::other("refused")));
        let bound = Listener::bind(any, failing).await;
        if cfg!(not(compio_sim)) {
            assert_eq!(bound.unwrap_err().to_string(), "refused");
        }
    });
}

/// An accept that fails for a reason that clears up by itself pauses
/// accepting for a moment; the connection after it is served.
#[test]
fn a_temporary_accept_failure_is_retried() {
    rt::test(|| async {
        let any = "127.0.0.1:0".parse().unwrap();
        let tcp = rt::TcpListener::bind(any).await.unwrap();
        let addr = tcp.local_addr().unwrap();
        let tcp = Rc::new(tcp);
        let incoming = futures_util::stream::unfold(0, move |n| {
            let tcp = tcp.clone();
            async move {
                let next = if n == 0 {
                    Err(io::Error::from(io::ErrorKind::ConnectionAborted))
                } else {
                    tcp.accept().await.map(|(stream, _)| Accepted::from(stream))
                };
                Some((next, n + 1))
            }
        });
        let stop = Trigger::default();
        let serving = rt::spawn(
            Server::builder()
                .listener(Listener::from_incoming(incoming))
                .add_service(echo())
                .serve_with_shutdown(stop.clone().wait()),
        );
        let mut h2 = connect(addr).await;
        let answer = call(&mut h2, request(&path("Echo"), &[]), framed(b"hi")).await;
        assert_eq!(answer.code(), Code::Ok);
        assert_eq!(answer.messages(), [Bytes::from_static(b"hi")]);
        drop(h2);
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

/// With keep-alive off, calls are served as ever.
#[test]
fn calls_are_served_without_keepalive() {
    rt::test(|| async {
        let server = Server::builder().http2_keepalive_interval(None);
        let running = common::start(echo(), server).await;
        let mut h2 = connect(running.addr).await;
        let answer = call(&mut h2, request(&path("Echo"), &[]), framed(b"hi")).await;
        assert_eq!(answer.code(), Code::Ok);
        drop(h2);
        running.shutdown().await;
    });
}

/// Waits until the server closes `stream`: a read returns nothing.
async fn closed_by_server(mut stream: rt::TcpStream) {
    use tokio::io::AsyncReadExt;
    let mut buf = [0; 64];
    // The server may have sent its HTTP/2 settings first.
    rt::timeout(Duration::from_secs(10), async {
        while let Ok(n) = stream.read(&mut buf).await {
            if n == 0 {
                break;
            }
        }
    })
    .await
    .expect("the server closes the connection");
}

/// A client that never starts HTTP/2 is closed at the handshake timeout.
#[test]
fn a_handshake_that_never_finishes_is_closed() {
    rt::test(|| async {
        let server = Server::builder().handshake_timeout(Duration::from_millis(50));
        let running = common::start(echo(), server).await;
        let silent = rt::TcpStream::connect(running.addr).await.unwrap();
        closed_by_server(silent).await;
        running.shutdown().await;
    });
}

/// A connection drained before its handshake finished is closed.
#[test]
fn a_connection_drained_before_its_handshake_is_closed() {
    rt::test(|| async {
        let drain = Drain::new();
        let admitted = Rc::new(Cell::new(0));
        let server = Server::builder().connection_gate({
            let (drain, admitted) = (drain.clone(), admitted.clone());
            move |_: &IncomingConnection| {
                admitted.set(admitted.get() + 1);
                Admission::serve().drain_on(&drain)
            }
        });
        let running = common::start(echo(), server).await;
        let silent = rt::TcpStream::connect(running.addr).await.unwrap();
        rt::timeout(Duration::from_secs(10), async {
            while admitted.get() == 0 {
                rt::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the connection is admitted");
        drain.fire(None);
        closed_by_server(silent).await;
        running.shutdown().await;
    });
}

/// With a per-connection limit, a call for no service is answered
/// UNIMPLEMENTED at once, and so is one that waited its turn.
#[test]
fn calls_for_no_service_on_a_limited_connection_are_unimplemented() {
    rt::test(|| async {
        let server = Server::builder().concurrency_limit_per_connection(1);
        let running = common::start(echo(), server).await;
        let mut h2 = connect(running.addr).await;
        let nowhere = "/test.Nowhere/Call";
        let answer = call(&mut h2, request(nowhere, &[]), framed(b"x")).await;
        assert_eq!(answer.code(), Code::Unimplemented);

        // The echo takes the connection's one place until it gets its
        // request; the call behind it waits.
        let (held, mut tx) = open(&h2, request(&path("Echo"), &[])).await;
        let (waiting, mut waiting_tx) = open(&h2, request(nowhere, &[])).await;
        waiting_tx.send_data(framed(b"x"), true).unwrap();
        tx.send_data(framed(b"go"), true).unwrap();
        assert_eq!(read_answer(held).await.code(), Code::Ok);
        assert_eq!(read_answer(waiting).await.code(), Code::Unimplemented);
        drop(h2);
        running.shutdown().await;
    });
}

/// Channelz shows a TLS connection's security, and counts the keep-alive
/// pings the server sends on it.
#[cfg(feature = "tls")]
#[test]
fn channelz_shows_a_tls_socket_and_its_keepalives() {
    use crate::certs::Pki;
    use grpc_compio::channelz::Channelz;
    use grpc_compio::client::{Endpoint, Grpc as Client};
    rt::test(|| async {
        let pki = Pki::new();
        let channelz = Channelz::new();
        let server = Server::builder()
            .channelz(&channelz)
            .http2_keepalive_interval(Duration::from_millis(20))
            .tls_config(pki.server())
            .unwrap();
        let running = common::start(echo(), server).await;
        let target = format!("https://127.0.0.1:{}", running.addr.port());
        let channel = Endpoint::from_shared(target)
            .unwrap()
            .tls_config(pki.client())
            .unwrap()
            .connect_lazy();
        let client = Client::new(channel);
        let reply = client
            .unary(
                grpc_compio::Request::new(msg("hi")),
                &path("Echo"),
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(reply.into_inner().text, "hi");
        let servers = channelz.servers(0, 10).await;
        let server_id = servers.items[0].id.id;
        let sockets = channelz.server_sockets(server_id, 0, 10).unwrap();
        let socket = sockets.items[0].id;
        let info = channelz.socket_info(socket).await.unwrap();
        assert!(info.security.is_some(), "a TLS socket");
        let pinged = rt::timeout(Duration::from_secs(10), async {
            loop {
                let info = channelz.socket_info(socket).await.unwrap();
                if info.stats.keepalives_sent > 0 {
                    return;
                }
                rt::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        assert!(pinged.is_ok(), "the server pings the idle connection");
        client.inner().close();
        running.shutdown().await;
    });
}

/// Per-slot HTTP/3 serves with steering turned off on its routers.
#[cfg(all(feature = "http3", not(compio_sim)))]
#[test]
fn per_slot_http3_serves_without_steering() {
    use crate::certs::Pki;
    use grpc_compio::client::{Endpoint, Grpc as Client};
    let pki = Pki::new();
    let tls = pki.server();
    let any = "127.0.0.1:0".parse().unwrap();
    let server = grpc_compio::server::PerSlot::new(2)
        .serve(move |_slot| {
            [Server::builder()
                .listen(any)
                .http3(true)
                .tls_config(tls.clone())
                .unwrap()
                .http3_steering(false)
                .add_service(echo())]
        })
        .unwrap();
    let addr = server.local_addr().unwrap();
    rt::block_on(async {
        let endpoint = Endpoint::from_shared(format!("https://{addr}"))
            .unwrap()
            .http3(true)
            .tls_config(pki.client())
            .unwrap();
        let client = Client::new(endpoint.connect_lazy());
        let reply = client
            .unary(
                grpc_compio::Request::new(msg("h3")),
                &path("Echo"),
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(reply.into_inner().text, "h3");
        client.inner().close();
    });
    server.shutdown();
    server.join().unwrap();
}
