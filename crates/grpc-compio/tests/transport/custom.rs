//! Custom transports: client connectors, servers fed by a stream of connections
//! or by an external acceptor, TLS over them, and their shutdown.

use crate::common;

use std::cell::{Cell, RefCell};
use std::io;
use std::net::SocketAddr;
use std::rc::Rc;

use common::Trigger;
use futures_util::StreamExt;
use grpc_compio::client::{Channel, DialTarget, Endpoint, Grpc as Client, TcpConnector};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::{Accepted, ExternalAcceptor, Listener, Server};
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::Error;
use grpc_compio::{Code, Request, Response, Status};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, DuplexStream};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

fn num(value: i64) -> Num {
    Num { value }
}

type Codec = ProstCodec<Num, Num>;

/// Echo, the peer's port (0 without one), and a stream that waits for
/// `release` halfway.
#[derive(Clone, Default)]
struct Svc {
    release: Trigger,
}

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            "/test.Svc/Echo" => {
                grpc.unary(
                    call,
                    |req| async move { Ok(Response::new(req.into_inner())) },
                )
                .await
            }
            "/test.Svc/PeerPort" => {
                grpc.unary(call, |req| async move {
                    let port = req.remote_addr().map_or(0, |addr| addr.port());
                    Ok(Response::new(num(i64::from(port))))
                })
                .await
            }
            "/test.Svc/Held" => {
                let release = self.release.clone();
                grpc.server_streaming(call, move |_req| async move {
                    let first = futures_util::stream::iter([Ok(num(1))]);
                    let rest = futures_util::stream::once(async move {
                        release.wait().await;
                        Ok(num(2))
                    });
                    Ok(Response::new(first.chain(rest)))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

/// A refused hand-over as an I/O error: the connection it holds is not
/// `Send`, so only the message goes along.
fn gone(error: grpc_compio::server::HandOverError) -> io::Error {
    io::Error::other(error.to_string())
}

async fn echo(channel: &Channel, value: i64) -> Result<i64, Status> {
    Client::new(channel.clone())
        .unary(Request::new(num(value)), "/test.Svc/Echo", Codec::default())
        .await
        .map(|r| r.into_inner().value)
}

async fn peer_port(channel: &Channel) -> i64 {
    Client::new(channel.clone())
        .unary(Request::new(num(0)), "/test.Svc/PeerPort", Codec::default())
        .await
        .unwrap()
        .into_inner()
        .value
}

/// A running server, and what shuts it down.
struct Running {
    stop: Trigger,
    serving: rt::JoinHandle<Result<(), Error>>,
}

fn serve(listener: Listener, server: Server, svc: Svc) -> Running {
    let stop = Trigger::default();
    let mut server = server;
    let router = server.add_service(svc);
    let serving = rt::spawn(
        router
            .listener(listener)
            .serve_with_shutdown(stop.clone().wait()),
    );
    Running { stop, serving }
}

/// A connector that opens an in-memory pipe and hands the other end to
/// `acceptor`, counting its dials.
fn pipe_connector(
    acceptor: ExternalAcceptor,
    dials: Rc<Cell<u32>>,
) -> impl grpc_compio::client::Connector<Io = DuplexStream> {
    move |_target: DialTarget| {
        let acceptor = acceptor.clone();
        let dials = dials.clone();
        async move {
            dials.set(dials.get() + 1);
            let (client, server) = tokio::io::duplex(64 * 1024);
            acceptor.hand_over(Accepted::new(server)).map_err(gone)?;
            Ok(client)
        }
    }
}

#[test]
fn a_connector_dials_pipes_an_external_acceptor_serves() {
    rt::test(|| async {
        let (listener, acceptor) = Listener::external();
        let server = serve(listener, Server::builder(), Svc::default());
        let dials = Rc::new(Cell::new(0));
        let channel = Endpoint::from_static("http://pipe.test")
            .connect_with_connector_lazy(pipe_connector(acceptor.clone(), dials.clone()));
        assert_eq!(echo(&channel, 7).await.unwrap(), 7);
        assert_eq!(echo(&channel, 8).await.unwrap(), 8);
        assert_eq!(dials.get(), 1, "one connection carries both calls");
        assert_eq!(peer_port(&channel).await, 0, "a pipe has no address");
        server.stop.fire();
        server.serving.await.unwrap().unwrap();
        assert!(acceptor.is_closed());
        let refused = acceptor.hand_over(Accepted::new(tokio::io::duplex(16).0));
        assert!(refused.is_err(), "the server is gone");
    });
}

#[test]
fn accepted_connections_keep_the_addresses_given() {
    rt::test(|| async {
        let (listener, acceptor) = Listener::external();
        let server = serve(listener, Server::builder(), Svc::default());
        let peer: SocketAddr = "192.0.2.7:4242".parse().unwrap();
        let channel = Endpoint::from_static("http://pipe.test").connect_with_connector_lazy(
            move |_: DialTarget| {
                let acceptor = acceptor.clone();
                async move {
                    let (client, server) = tokio::io::duplex(64 * 1024);
                    let accepted = Accepted::new(server).with_remote_addr(peer);
                    assert_eq!(accepted.remote_addr(), Some(peer));
                    acceptor.hand_over(accepted).map_err(gone)?;
                    Ok(client)
                }
            },
        );
        assert_eq!(peer_port(&channel).await, 4242);
        server.stop.fire();
        server.serving.await.unwrap().unwrap();
    });
}

/// A stream of incoming connections that ends: the server serves what it
/// has until it closes, then returns by itself.
#[test]
fn a_server_on_an_ended_incoming_returns_once_its_connections_close() {
    rt::test(|| async {
        let (client, server_end) = tokio::io::duplex(64 * 1024);
        let incoming = futures_util::stream::iter([Ok::<_, io::Error>(Accepted::new(server_end))]);
        let router = Server::builder().add_service(Svc::default());
        let serving = rt::spawn(router.listener(Listener::from_incoming(incoming)).serve());
        let taken = RefCell::new(Some(client));
        let channel = Endpoint::from_static("http://pipe.test").connect_with_connector_lazy(
            move |_: DialTarget| {
                let stream = taken.borrow_mut().take();
                async move { stream.ok_or_else(|| io::Error::other("the pipe was used")) }
            },
        );
        assert_eq!(echo(&channel, 3).await.unwrap(), 3);
        drop(channel);
        serving.await.unwrap().unwrap();
    });
}

/// A shutdown drains connections from a stream of incoming ones: calls in
/// flight finish, the server returns, and new dials are refused.
#[test]
fn a_shutdown_drains_custom_connections() {
    rt::test(|| async {
        let (listener, acceptor) = Listener::external();
        let svc = Svc::default();
        let release = svc.release.clone();
        let server = serve(listener, Server::builder(), svc);
        let dials = Rc::new(Cell::new(0));
        let channel = Endpoint::from_static("http://pipe.test")
            .connect_with_connector_lazy(pipe_connector(acceptor, dials.clone()));
        let resp = Client::new(channel.clone())
            .server_streaming(Request::new(num(0)), "/test.Svc/Held", Codec::default())
            .await
            .unwrap();
        let mut stream = resp.into_inner();
        assert_eq!(stream.message().await.unwrap().unwrap().value, 1);
        server.stop.fire();
        // The call in flight keeps the server up until it ends.
        rt::sleep(std::time::Duration::from_millis(50)).await;
        release.fire();
        assert_eq!(stream.message().await.unwrap().unwrap().value, 2);
        assert!(stream.message().await.unwrap().is_none());
        server.serving.await.unwrap().unwrap();
        // The acceptor is closed: the next dial fails, and calls with it.
        let err = echo(&channel, 1).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        assert!(
            err.message().contains("listener is gone"),
            "{}",
            err.message()
        );
    });
}

#[test]
fn connector_errors_are_unavailable_with_their_message() {
    rt::test(|| async {
        let attempts = Rc::new(Cell::new(0));
        let seen = attempts.clone();
        let channel = Endpoint::from_static("http://198.51.100.1:50051")
            .connect_with_connector_lazy(move |target: DialTarget| {
                seen.set(seen.get() + 1);
                assert_eq!((target.host(), target.port()), ("198.51.100.1", 50051));
                async move {
                    Err::<DuplexStream, _>(io::Error::new(
                        io::ErrorKind::ConnectionRefused,
                        "socks proxy: host unreachable",
                    ))
                }
            });
        let err = echo(&channel, 1).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert!(
            err.message().contains("socks proxy: host unreachable"),
            "{}",
            err.message()
        );
        assert!(attempts.get() >= 1);
    });
}

/// A SOCKS-like tunnel: the connector dials a relay over TCP, names the
/// target in a line, waits for `OK`, and hands the stream to the channel.
#[test]
fn a_connector_tunnels_through_a_relay() {
    rt::test(|| async {
        let (listener, target) = bind().await;
        let server = serve(listener, Server::builder(), Svc::default());
        let relay = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let relay_addr = relay.local_addr().unwrap();
        let tunnels = Rc::new(Cell::new(0));
        let relaying = rt::spawn(run_relay(relay, tunnels.clone()));
        let channel = Endpoint::from_shared(format!("http://{target}"))
            .unwrap()
            .connect_with_connector_lazy(move |target: DialTarget| async move {
                let mut stream = TcpConnector::new().dial_any(&[relay_addr]).await?;
                let line = format!("CONNECT {}:{}\n", target.host(), target.port());
                stream.write_all(line.as_bytes()).await?;
                // Writes are buffered until flushed.
                stream.flush().await?;
                // Exactly the reply: what follows is the server's.
                let mut reply = [0; 3];
                stream.read_exact(&mut reply).await?;
                if &reply != b"OK\n" {
                    return Err(io::Error::other(format!("relay said {reply:?}")));
                }
                Ok(stream)
            });
        assert_eq!(echo(&channel, 11).await.unwrap(), 11);
        assert_eq!(tunnels.get(), 1);
        drop(channel);
        relaying.detach();
        server.stop.fire();
        server.serving.await.unwrap().unwrap();
    });
}

/// A relay that opens one tunnel per connection.
async fn run_relay(relay: rt::TcpListener, tunnels: Rc<Cell<u32>>) {
    loop {
        let (client, _) = relay.accept().await.unwrap();
        tunnels.set(tunnels.get() + 1);
        rt::spawn(async move {
            let mut client = tokio::io::BufReader::new(client);
            let mut line = String::new();
            client.read_line(&mut line).await.unwrap();
            let to = line.trim().strip_prefix("CONNECT ").unwrap();
            let mut upstream = rt::TcpStream::connect(to.parse().unwrap()).await.unwrap();
            let mut client = client.into_inner();
            client.write_all(b"OK\n").await.unwrap();
            client.flush().await.unwrap();
            let _ = tokio::io::copy_bidirectional(&mut client, &mut upstream).await;
        })
        .detach();
    }
}

async fn bind() -> (Listener, SocketAddr) {
    let listener = Listener::bind(
        "127.0.0.1:0".parse().unwrap(),
        grpc_compio::server::ListenerOptions::new(),
    )
    .await
    .unwrap();
    let addr = listener.local_addr().unwrap();
    (listener, addr)
}

/// A stream dialed before the channel existed, given to it once.
#[test]
fn a_pre_dialed_stream_carries_the_channel() {
    rt::test(|| async {
        let (listener, addr) = bind().await;
        let server = serve(listener, Server::builder(), Svc::default());
        let stream = rt::TcpStream::connect(addr).await.unwrap();
        let local_port = i64::from(stream.local_addr().port());
        let held = RefCell::new(Some(stream));
        let channel = Endpoint::from_static("http://pre-dialed")
            .connect_with_connector(move |_: DialTarget| {
                let stream = held.borrow_mut().take();
                async move { stream.ok_or_else(|| io::Error::other("used already")) }
            })
            .await
            .unwrap();
        assert_eq!(echo(&channel, 5).await.unwrap(), 5);
        assert_eq!(peer_port(&channel).await, local_port, "the server sees it");
        server.stop.fire();
        server.serving.await.unwrap().unwrap();
        // Its one stream is gone; the next dial fails with the message.
        let err = echo(&channel, 1).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert!(err.message().contains("used already"), "{}", err.message());
    });
}

/// Streams of grpc-compio TCP connections convert into accepted ones that
/// keep their addresses.
#[test]
fn an_incoming_of_tcp_streams_keeps_their_addresses() {
    rt::test(|| async {
        let accepting = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let addr = accepting.local_addr().unwrap();
        let incoming = futures_util::stream::unfold(accepting, |listener| async move {
            let accepted = listener.accept().await.map(|(stream, _)| stream);
            Some((accepted, listener))
        });
        let stop = Trigger::default();
        let router = Server::builder().add_service(Svc::default());
        let serving = rt::spawn(
            router
                .listener(Listener::from_incoming(incoming))
                .serve_with_shutdown(stop.clone().wait()),
        );
        let stream = rt::TcpStream::connect(addr).await.unwrap();
        let local_port = i64::from(stream.local_addr().port());
        let held = RefCell::new(Some(stream));
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_with_connector_lazy(move |_: DialTarget| {
                let stream = held.borrow_mut().take();
                async move { stream.ok_or_else(|| io::Error::other("used already")) }
            });
        assert_eq!(peer_port(&channel).await, local_port);
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

/// An error from the incoming stream that doesn't clear up ends serving.
#[test]
fn a_lasting_incoming_error_fails_the_server() {
    rt::test(|| async {
        let incoming = futures_util::stream::iter([Err::<Accepted, _>(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "no more sockets for you",
        ))])
        .chain(futures_util::stream::pending());
        let result = Server::builder()
            .add_service(Svc::default())
            .listener(Listener::from_incoming(incoming))
            .serve()
            .await;
        match result {
            Err(Error::Accept(error)) => assert_eq!(error.kind(), io::ErrorKind::PermissionDenied),
            other => panic!("expected an accept error, got {other:?}"),
        }
    });
}

/// Local credentials serve a custom stream only when it says its peer is
/// on loopback.
#[test]
fn local_credentials_need_a_loopback_peer_on_custom_streams() {
    rt::test(|| async {
        let (listener, acceptor) = Listener::external();
        let server = serve(
            listener,
            Server::builder().local_credentials(true),
            Svc::default(),
        );
        let dial_as = |peer: Option<SocketAddr>| {
            let acceptor = acceptor.clone();
            Endpoint::from_static("http://pipe.test").connect_with_connector_lazy(
                move |_: DialTarget| {
                    let acceptor = acceptor.clone();
                    async move {
                        let (client, server) = tokio::io::duplex(64 * 1024);
                        let mut accepted = Accepted::new(server);
                        if let Some(peer) = peer {
                            accepted = accepted.with_remote_addr(peer);
                        }
                        acceptor.hand_over(accepted).map_err(gone)?;
                        Ok(client)
                    }
                },
            )
        };
        let err = echo(&dial_as(None), 1).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "refused: {err:?}");
        let loopback = dial_as(Some("127.0.0.1:9".parse().unwrap()));
        assert_eq!(echo(&loopback, 2).await.unwrap(), 2);
        server.stop.fire();
        server.serving.await.unwrap().unwrap();
    });
}

#[cfg(feature = "tls")]
#[test]
fn tls_runs_over_custom_streams_on_both_sides() {
    use crate::certs::Pki;
    rt::test(|| async {
        let pki = Pki::new();
        let (listener, acceptor) = Listener::external();
        let server = serve(
            listener,
            Server::builder().tls_config(pki.server()).unwrap(),
            Svc::default(),
        );
        let dials = Rc::new(Cell::new(0));
        let channel = Endpoint::from_static("https://localhost:443")
            .tls_config(pki.client())
            .unwrap()
            .connect_with_connector_lazy(pipe_connector(acceptor.clone(), dials));
        assert_eq!(echo(&channel, 9).await.unwrap(), 9);

        // A client that trusts another certificate is refused.
        let other = Pki::new();
        let refused = Endpoint::from_static("https://localhost:443")
            .tls_config(other.client())
            .unwrap()
            .connect_with_connector_lazy(pipe_connector(acceptor, Rc::default()));
        let err = echo(&refused, 1).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert!(err.message().contains("handshake"), "{}", err.message());
        server.stop.fire();
        server.serving.await.unwrap().unwrap();
    });
}

#[cfg(feature = "http3")]
#[test]
fn http3_does_not_run_over_a_connector() {
    rt::test(|| async {
        let channel = Endpoint::from_static("https://localhost:443")
            .http3(true)
            .connect_with_connector_lazy(|_: DialTarget| async {
                Err::<DuplexStream, _>(io::Error::other("never asked"))
            });
        let err = echo(&channel, 1).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert!(err.message().contains("HTTP/3"), "{}", err.message());
    });
}

/// A connector made per slot by `connector_with` serves channels on any
/// thread; one given to `connector` stays on its own.
#[test]
fn connectors_made_per_slot_work_on_any_thread() {
    rt::test(|| {
        common::with_another_slot(async {
            let (listener, addr) = bind().await;
            let server = serve(listener, Server::builder(), Svc::default());
            let shared = Endpoint::from_shared(format!("http://{addr}"))
                .unwrap()
                .connector_with(TcpConnector::new);
            let local = Endpoint::from_shared(format!("http://{addr}"))
                .unwrap()
                .connector(TcpConnector::new());
            let elsewhere = local.clone();
            // This slot serves meanwhile.
            let (on_thread, off_thread) = common::on_another_slot(move || async move {
                let ok = echo(&shared.connect_lazy(), 4).await;
                let err = echo(&elsewhere.connect_lazy(), 4).await;
                (ok, err)
            })
            .await;
            assert_eq!(on_thread.unwrap(), 4);
            let err = off_thread.unwrap_err();
            assert_eq!(err.code(), Code::Unavailable);
            assert!(
                err.message().contains("another thread"),
                "{}",
                err.message()
            );
            // On its own slot, the local connector dials.
            assert_eq!(echo(&local.connect_lazy(), 4).await.unwrap(), 4);
            server.stop.fire();
            server.serving.await.unwrap().unwrap();
        })
    });
}

/// A socket accepted outside grpc-compio is handed over with
/// `Accepted::from_std`; the client dials with compio's own TCP stream
/// through `CompioIo`.
#[test]
fn std_sockets_and_compio_streams_carry_calls() {
    use grpc_compio::transport::CompioIo;
    rt::test(|| async {
        let (listener, acceptor) = Listener::external();
        let server = serve(listener, Server::builder(), Svc::default());
        let outside = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = outside.local_addr().unwrap();
        // The kernel completes the connection before it is accepted.
        let client = std::net::TcpStream::connect(addr).unwrap();
        let client_port = i64::from(client.local_addr().unwrap().port());
        let (accepted, _) = outside.accept().unwrap();
        acceptor
            .hand_over(Accepted::from_std(accepted).unwrap())
            .unwrap();
        let held = RefCell::new(Some(client));
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_with_connector_lazy(move |_: DialTarget| {
                let client = held.borrow_mut().take();
                async move {
                    let client = client.ok_or_else(|| io::Error::other("used already"))?;
                    client.set_nonblocking(true)?;
                    Ok(CompioIo::new(compio::net::TcpStream::from_std(client)?))
                }
            });
        assert_eq!(echo(&channel, 6).await.unwrap(), 6);
        assert_eq!(peer_port(&channel).await, client_port);
        server.stop.fire();
        server.serving.await.unwrap().unwrap();
    });
}

/// Per-slot serving on listeners the application makes: a Unix socket per
/// slot, each serving its own connections.
#[cfg(unix)]
#[test]
fn serve_per_slot_with_serves_each_slots_listener() {
    use grpc_compio::server::PerSlot;
    rt::test(|| {
        common::with_slots(2, async {
            let dir =
                std::env::temp_dir().join(format!("grpc-compio-per-slot-{}", std::process::id()));
            std::fs::create_dir_all(&dir).unwrap();
            let base = dir.clone();
            let server = PerSlot::new(2)
                .serve_with(move |slot| {
                    let router = Server::builder().add_service(Svc::default());
                    let path = base.join(format!("slot-{}.sock", slot.id()));
                    async move { Ok((router, Listener::bind_unix(path).await?)) }
                })
                .unwrap();
            for slot in 0..2 {
                let path = dir.join(format!("slot-{slot}.sock"));
                let endpoint = Endpoint::from_shared(format!("unix:{}", path.display())).unwrap();
                // The socket file appears at bind(), before the slot listens,
                // so the first dials may fail: retry on a fresh channel (no
                // reconnect backoff) until the slot serves, for up to about
                // 10 s.
                let mut tries = 0;
                let value = loop {
                    match echo(&endpoint.connect_lazy(), slot).await {
                        Ok(value) => break value,
                        Err(status) if status.code() == Code::Unavailable && tries < 1000 => {
                            tries += 1;
                            rt::sleep(std::time::Duration::from_millis(10)).await;
                        }
                        Err(status) => panic!("slot {slot} never served: {status:?}"),
                    }
                };
                assert_eq!(value, slot);
            }
            server.shutdown();
            server.wait().await.unwrap();
            let _ = std::fs::remove_dir_all(&dir);
        })
    });
}

/// A slot's wake of `PerSlotServer::wait` ends before the waiting runtime is
/// dropped. The wake here has a 50 ms tail after it schedules the task, as
/// compio's remote wake has a short one (its notify): without the runtime's
/// wake gate, the runtime ended within that tail, while the slot still read
/// state the runtime's drop frees (compio's half: #211).
#[cfg(not(compio_sim))]
#[test]
fn per_slot_runtime_outlives_the_slots_wake() {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::task::{Context, Wake, Waker};

    use grpc_compio::server::PerSlot;

    /// Wakes `inner`, then takes 50 ms more before it returns.
    struct SlowTail {
        inner: Waker,
        returned: Arc<AtomicBool>,
    }

    impl Wake for SlowTail {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.inner.wake_by_ref();
            std::thread::sleep(std::time::Duration::from_millis(50));
            self.returned.store(true, Ordering::SeqCst);
        }
    }

    // The wake to wait out is the slot's "stopped" wake, which comes only
    // when `wait` was polled while the slot still ran. A slot can stop
    // between `shutdown` and that first poll (often, on a loaded machine):
    // `wait` is then ready at once, no wake comes, and the run shows
    // nothing. Such a run is made again, with a new server.
    for _ in 0..20 {
        let returned = Arc::new(AtomicBool::new(false));
        let waited = Arc::new(AtomicBool::new(false));
        let (flag, pending) = (returned.clone(), waited.clone());
        rt::block_on(async move {
            // A task, as under `rt::test`: its wakes from the slot go
            // through the executor's queue of remote wakes.
            rt::spawn(async move {
                let server = PerSlot::new(1)
                    .serve(|_| {
                        [Server::builder()
                            .listen("127.0.0.1:0".parse().unwrap())
                            .add_service(Svc::default())]
                    })
                    .unwrap();
                server.shutdown();
                let mut wait = std::pin::pin!(server.wait());
                let mut first = true;
                std::future::poll_fn(|cx| {
                    let waker = Waker::from(Arc::new(SlowTail {
                        inner: cx.waker().clone(),
                        returned: flag.clone(),
                    }));
                    let polled = wait.as_mut().poll(&mut Context::from_waker(&waker));
                    if std::mem::take(&mut first) && polled.is_pending() {
                        pending.store(true, Ordering::SeqCst);
                    }
                    polled
                })
                .await
                .unwrap();
            })
            .await
            .unwrap();
        });
        if !waited.load(Ordering::SeqCst) {
            continue;
        }
        assert!(
            returned.load(Ordering::SeqCst),
            "the runtime was dropped while a slot was still waking it"
        );
        return;
    }
    panic!("the slot stopped before `wait` was polled in every run");
}
