//! TCP options on the connections a server accepts and a client dials:
//! `TCP_NODELAY` (on by default) and keep-alive (off by default, with the idle
//! time, interval and probe count set when on). The test reads them back from
//! the live sockets.
// Reading the options means borrowing the process's own socket descriptors.
#![allow(unsafe_code)]

use std::net::SocketAddr;
use std::os::fd::BorrowedFd;
use std::time::Duration;

use grpc_compio::client::{Endpoint, TcpConnector};
use grpc_compio::server::{Call, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::{Status, rt};

use tokio::io::{AsyncReadExt, AsyncWriteExt};

use crate::common::Trigger;

/// The client connection preface and an empty SETTINGS frame.
const PREFACE_AND_SETTINGS: &[u8] =
    b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n\x00\x00\x00\x04\x00\x00\x00\x00\x00";

/// Answers every call with OK.
struct Okay;

impl NamedService for Okay {
    const NAME: &'static str = "test.Okay";
}

impl Service for Okay {
    async fn call(&self, _call: Call) -> Status {
        Status::ok("")
    }
}

/// The options read from one socket.
#[derive(Debug, PartialEq)]
struct Options {
    nodelay: bool,
    /// Idle time, interval and probe count, when keep-alive is on.
    keepalive: Option<(Duration, Duration, u32)>,
    /// `TCP_USER_TIMEOUT`, when set (Linux).
    user_timeout: Option<Duration>,
}

/// The options of this process's TCP socket from `local` to `peer`.
fn options_of(local: SocketAddr, peer: SocketAddr) -> Option<Options> {
    for raw in 0..4096 {
        // SAFETY: the descriptor is only borrowed for the calls below, and
        // fcntl first checks that it is open.
        if unsafe { libc::fcntl(raw, libc::F_GETFD) } == -1 {
            continue;
        }
        let fd = unsafe { BorrowedFd::borrow_raw(raw) };
        let socket = socket2::SockRef::from(&fd);
        let (Ok(l), Ok(p)) = (socket.local_addr(), socket.peer_addr()) else {
            continue;
        };
        if l.as_socket() != Some(local) || p.as_socket() != Some(peer) {
            continue;
        }
        let keepalive = socket.keepalive().unwrap().then(|| {
            (
                socket.tcp_keepalive_time().unwrap(),
                socket.tcp_keepalive_interval().unwrap(),
                socket.tcp_keepalive_retries().unwrap(),
            )
        });
        return Some(Options {
            nodelay: socket.tcp_nodelay().unwrap(),
            keepalive,
            user_timeout: user_timeout(&socket),
        });
    }
    None
}

/// `TCP_USER_TIMEOUT` of `socket`; `None` when unset (0), and off Linux.
fn user_timeout(socket: &socket2::SockRef<'_>) -> Option<Duration> {
    #[cfg(target_os = "linux")]
    match socket.tcp_user_timeout() {
        Ok(timeout) => timeout,
        // compio-sim 0.2 keeps the option once set, but has no default for
        // it: unset, it answers ENOPROTOOPT where Linux answers 0.
        Err(e) if cfg!(compio_sim) && e.raw_os_error() == Some(libc::ENOPROTOOPT) => None,
        Err(e) => panic!("TCP_USER_TIMEOUT: {e}"),
    }
    #[cfg(not(target_os = "linux"))]
    {
        let _ = socket;
        None
    }
}

/// `secs` seconds where `TCP_USER_TIMEOUT` exists (Linux), else unset.
fn linux(secs: u64) -> Option<Duration> {
    cfg!(target_os = "linux").then(|| Duration::from_secs(secs))
}

/// Polls until the socket from `local` to `peer` exists.
async fn wait_options(local: SocketAddr, peer: SocketAddr) -> Options {
    for _ in 0..500 {
        if let Some(options) = options_of(local, peer) {
            return options;
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
    panic!("no socket from {local} to {peer}");
}

/// Serves on a listener bound with `options`, opens one connection to it,
/// and reads the options of the socket the server accepted.
async fn accepted_with(options: ListenerOptions) -> Options {
    served_with(options, Server::builder()).await
}

/// The same, with the server `server`.
async fn served_with(options: ListenerOptions, mut server: Server) -> Options {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), options)
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let router = server.add_service(Okay);
    let serving = rt::spawn(
        router
            .listener(listener)
            .serve_with_shutdown(stop.clone().wait()),
    );
    let mut client = rt::TcpStream::connect(addr).await.unwrap();
    // The server sets the options when it takes the connection, which may
    // be after the kernel has handed over the socket: wait until it has
    // answered the HTTP/2 preface (with its SETTINGS).
    client.write_all(PREFACE_AND_SETTINGS).await.unwrap();
    let mut settings = [0; 9];
    client.read_exact(&mut settings).await.unwrap();
    let options = wait_options(addr, client.local_addr()).await;
    drop(client);
    stop.fire();
    serving.await.unwrap().unwrap();
    options
}

/// Dials a server with `endpoint`'s options and reads the options of the
/// client's socket.
async fn dialed_with(configure: impl FnOnce(Endpoint) -> Endpoint) -> Options {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let mut builder = Server::builder();
    let router = builder.add_service(Okay);
    let serving = rt::spawn(
        router
            .listener(listener)
            .serve_with_shutdown(stop.clone().wait()),
    );
    let endpoint = configure(Endpoint::from_shared(format!("http://{addr}")).unwrap());
    let channel = endpoint.connect().await.unwrap();
    // The client's socket is the one to the server's address that doesn't
    // start there.
    let mut found = None;
    for _ in 0..500 {
        if let Some(local) = client_local_addr(addr) {
            found = options_of(local, addr);
            break;
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
    channel.close();
    stop.fire();
    serving.await.unwrap().unwrap();
    found.expect("the client's socket")
}

/// The local address of this process's socket connected to `server` from
/// another address (the client's end).
fn client_local_addr(server: SocketAddr) -> Option<SocketAddr> {
    for raw in 0..4096 {
        // SAFETY: as in options_of.
        if unsafe { libc::fcntl(raw, libc::F_GETFD) } == -1 {
            continue;
        }
        let fd = unsafe { BorrowedFd::borrow_raw(raw) };
        let socket = socket2::SockRef::from(&fd);
        let (Ok(l), Ok(p)) = (socket.local_addr(), socket.peer_addr()) else {
            continue;
        };
        if p.as_socket() == Some(server) && l.as_socket() != Some(server) {
            return l.as_socket();
        }
    }
    None
}

#[test]
fn accepted_connections_have_nodelay_and_no_keepalive_by_default() {
    rt::test(|| async {
        let options = accepted_with(ListenerOptions::new()).await;
        assert_eq!(
            options,
            Options {
                nodelay: true,
                keepalive: None,
                user_timeout: linux(20),
            }
        );
    });
}

#[test]
fn accepted_connections_take_the_listener_options() {
    rt::test(|| async {
        // tonic's three setters, in any order.
        let options = accepted_with(
            ListenerOptions::new()
                .tcp_keepalive_interval(Duration::from_secs(7))
                .tcp_keepalive_retries(5)
                .tcp_keepalive(Duration::from_secs(21)),
        )
        .await;
        assert_eq!(
            options,
            Options {
                nodelay: true,
                keepalive: Some((Duration::from_secs(21), Duration::from_secs(7), 5)),
                user_timeout: linux(20),
            }
        );
        let options = accepted_with(ListenerOptions::new().tcp_nodelay(false)).await;
        assert!(!options.nodelay, "{options:?}");
    });
}

/// Keep-alive with only its idle time set leaves the interval and the probe
/// count as the system has them.
#[test]
fn keepalive_with_only_an_idle_time_keeps_the_system_interval_and_count() {
    rt::test(|| async {
        let options = dialed_with(|endpoint| endpoint.tcp_keepalive(Duration::from_secs(21))).await;
        let (idle, interval, retries) = options.keepalive.expect("keep-alive is on");
        assert_eq!(idle, Duration::from_secs(21));
        assert!(interval > Duration::ZERO && retries > 0, "{options:?}");
    });
}

#[test]
fn dialed_connections_have_nodelay_and_no_keepalive_by_default() {
    rt::test(|| async {
        let options = dialed_with(|endpoint| endpoint).await;
        assert_eq!(
            options,
            Options {
                nodelay: true,
                keepalive: None,
                user_timeout: None,
            }
        );
    });
}

#[test]
fn dialed_connections_take_the_endpoint_options() {
    rt::test(|| async {
        let options = dialed_with(|endpoint| {
            // tonic's three setters, in any order.
            endpoint
                .tcp_keepalive_interval(Duration::from_secs(7))
                .tcp_keepalive_retries(5)
                .tcp_keepalive(Duration::from_secs(21))
        })
        .await;
        assert_eq!(
            options,
            Options {
                nodelay: true,
                keepalive: Some((Duration::from_secs(21), Duration::from_secs(7), 5)),
                user_timeout: None,
            }
        );
        let options = dialed_with(|endpoint| endpoint.tcp_nodelay(false)).await;
        assert!(!options.nodelay, "{options:?}");
    });
}

/// gRFC A18: `TCP_USER_TIMEOUT` on accepted connections, as set on the
/// listener, else the serving server's keep-alive timeout while its
/// keep-alive PINGs are on.
#[test]
fn accepted_connections_take_the_user_timeout() {
    rt::test(|| async {
        let set = ListenerOptions::new().tcp_user_timeout(Duration::from_secs(3));
        assert_eq!(accepted_with(set).await.user_timeout, linux(3));
        // Set wins over the keep-alive; None leaves it unset.
        let server = Server::builder().http2_keepalive_timeout(Duration::from_secs(7));
        let set = ListenerOptions::new().tcp_user_timeout(Duration::from_secs(3));
        assert_eq!(served_with(set, server).await.user_timeout, linux(3));
        let unset = ListenerOptions::new().tcp_user_timeout(None);
        assert_eq!(accepted_with(unset).await.user_timeout, None);
        // Unset: the server's keep-alive timeout, while it pings.
        let server = Server::builder().http2_keepalive_timeout(Duration::from_secs(7));
        let options = served_with(ListenerOptions::new(), server).await;
        assert_eq!(options.user_timeout, linux(7));
        let server = Server::builder().http2_keepalive_interval(None);
        let options = served_with(ListenerOptions::new(), server).await;
        assert_eq!(options.user_timeout, None);
    });
}

/// gRFC A18 on the client: as set on the endpoint, else its keep-alive
/// timeout once keep-alive PINGs are on (they are off by default).
#[test]
fn dialed_connections_take_the_user_timeout() {
    rt::test(|| async {
        let options =
            dialed_with(|endpoint| endpoint.tcp_user_timeout(Duration::from_secs(2))).await;
        assert_eq!(options.user_timeout, linux(2));
        let options = dialed_with(|endpoint| {
            endpoint
                .http2_keep_alive_interval(Duration::from_secs(30))
                .keep_alive_timeout(Duration::from_secs(4))
        })
        .await;
        assert_eq!(options.user_timeout, linux(4));
        let options = dialed_with(|endpoint| {
            endpoint
                .http2_keep_alive_interval(Duration::from_secs(30))
                .tcp_user_timeout(None)
        })
        .await;
        assert_eq!(options.user_timeout, None);
        // grpc-compio's own connector, which knows no keep-alive.
        let options = dialed_with(|endpoint| {
            let connector = TcpConnector::new().tcp_user_timeout(Duration::from_secs(6));
            endpoint.connector(connector)
        })
        .await;
        assert_eq!(options.user_timeout, linux(6));
    });
}

#[test]
fn a_server_binding_its_own_listeners_takes_the_builder_options() {
    let server = grpc_compio::server::PerSlot::new(1)
        .serve(|_| {
            [Server::builder()
                .listen("127.0.0.1:0".parse().unwrap())
                .tcp_keepalive(Some(Duration::from_secs(21)))
                .tcp_keepalive_interval(Duration::from_secs(7))
                .tcp_keepalive_retries(5)
                .tcp_nodelay(false)
                .tcp_user_timeout(Duration::from_secs(5))
                .add_service(Okay)]
        })
        .unwrap();
    let addr = server.local_addr().unwrap();
    let options = rt::block_on(async move {
        let mut client = rt::TcpStream::connect(addr).await.unwrap();
        client.write_all(PREFACE_AND_SETTINGS).await.unwrap();
        let mut settings = [0; 9];
        client.read_exact(&mut settings).await.unwrap();
        wait_options(addr, client.local_addr()).await
    });
    server.shutdown();
    server.join().unwrap();
    assert_eq!(
        options,
        Options {
            nodelay: false,
            keepalive: Some((Duration::from_secs(21), Duration::from_secs(7), 5)),
            user_timeout: linux(5),
        }
    );
}

/// Waits until `recorder`'s `name` sums to at least `at_least`.
async fn summed(recorder: &grpc_compio::metrics::TestRecorder, name: &str, at_least: f64) -> f64 {
    for _ in 0..500 {
        if recorder.sum(name) >= at_least {
            break;
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
    recorder.sum(name)
}

/// gRFC A80: both ends count their TCP connections, and their reads and
/// writes with sizes, labelled with the connection's addresses; on Linux,
/// what `TCP_INFO` says once the connection closes.
#[test]
fn tcp_connections_record_their_metrics() {
    use std::sync::Arc;

    use grpc_compio::Request;
    use grpc_compio::client::GrpcService;
    use grpc_compio::metrics::TestRecorder;

    rt::test(|| async {
        let at_server = Arc::new(TestRecorder::default());
        let server =
            crate::common::start(Okay, Server::builder().metrics_recorder(at_server.clone())).await;
        let at_client = Arc::new(TestRecorder::default());
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .metrics_recorder(at_client.clone())
            .connect_lazy();
        let stream = GrpcService::call(&channel, "/test.Okay/M", Request::new(()), usize::MAX)
            .await
            .unwrap();
        drop(stream);
        for (side, recorder) in [("client", &at_client), ("server", &at_server)] {
            assert_eq!(
                summed(recorder, "grpc.tcp.connections_created", 1.0).await,
                1.0,
                "{side}"
            );
            assert_eq!(recorder.sum("grpc.tcp.connection_count"), 1.0, "{side}");
            assert!(
                summed(recorder, "grpc.tcp.syscall_reads", 1.0).await >= 1.0,
                "{side}"
            );
            assert!(recorder.sum("grpc.tcp.syscall_writes") >= 1.0, "{side}");
            // Each read and write recorded its size.
            let reads = recorder.of("grpc.tcp.read_size");
            assert_eq!(reads.len() as f64, recorder.sum("grpc.tcp.syscall_reads"));
            assert!(reads.iter().all(|r| r.value > 0.0), "{side}");
            let writes = recorder.of("grpc.tcp.syscall_writes");
            let created = &recorder.of("grpc.tcp.connections_created")[0];
            // No required labels; the four addresses as optional ones.
            assert!(created.labels.is_empty());
            assert_eq!(created.optional_labels.len(), 4);
            assert_eq!(writes[0].optional_labels, created.optional_labels);
        }
        // The two ends name the same connection, from each side.
        let client_end = at_client.of("grpc.tcp.connections_created")[0]
            .optional_labels
            .clone();
        let server_end = at_server.of("grpc.tcp.connections_created")[0]
            .optional_labels
            .clone();
        assert_eq!(client_end[2..], server_end[..2]);
        assert_eq!(client_end[..2], server_end[2..]);
        assert_eq!(server_end[1], server.addr.port().to_string());

        // Closed: none open, and on Linux the kernel's counts.
        channel.close();
        server.shutdown().await;
        for (side, recorder) in [("client", &at_client), ("server", &at_server)] {
            for _ in 0..500 {
                if recorder.of("grpc.tcp.connection_count").len() >= 2 {
                    break;
                }
                rt::sleep(Duration::from_millis(10)).await;
            }
            assert_eq!(recorder.sum("grpc.tcp.connection_count"), 0.0, "{side}");
            if cfg!(target_os = "linux") {
                assert!(recorder.sum("grpc.tcp.bytes_sent") > 0.0, "{side}");
                assert!(recorder.sum("grpc.tcp.packets_sent") > 0.0, "{side}");
                assert_eq!(recorder.of("grpc.tcp.min_rtt").len(), 1, "{side}");
                assert_eq!(recorder.sum("grpc.tcp.bytes_retransmitted"), 0.0, "{side}");
            } else {
                assert!(recorder.of("grpc.tcp.bytes_sent").is_empty(), "{side}");
            }
        }
    });
}

#[test]
fn endpoint_getters_read_back_the_settings() {
    let endpoint = Endpoint::from_static("http://localhost:50051");
    assert_eq!(endpoint.uri(), "http://localhost:50051/");
    // The user timeout follows the keep-alive until set (gRFC A18).
    assert_eq!(endpoint.get_tcp_user_timeout(), None);
    let pinging = endpoint
        .clone()
        .http2_keep_alive_interval(Duration::from_secs(30))
        .keep_alive_timeout(Duration::from_secs(4));
    assert_eq!(pinging.get_tcp_user_timeout(), Some(Duration::from_secs(4)));
    let set = pinging.clone().tcp_user_timeout(Duration::from_secs(9));
    assert_eq!(set.get_tcp_user_timeout(), Some(Duration::from_secs(9)));
    assert_eq!(pinging.tcp_user_timeout(None).get_tcp_user_timeout(), None);
    assert!(endpoint.get_tcp_nodelay());
    assert_eq!(endpoint.get_connect_timeout(), None);
    assert_eq!(endpoint.get_tcp_keepalive(), None);
    assert_eq!(endpoint.get_tcp_keepalive_interval(), None);
    assert_eq!(endpoint.get_tcp_keepalive_retries(), None);
    #[cfg(feature = "tls")]
    assert_eq!(endpoint.get_tls_handshake_timeout(), None);

    // The interval and retries read back before keep-alive is on, as set.
    let endpoint = endpoint
        .tcp_nodelay(false)
        .connect_timeout(Duration::from_secs(3))
        .tcp_keepalive_interval(Duration::from_secs(5))
        .tcp_keepalive_retries(4);
    assert!(!endpoint.get_tcp_nodelay());
    assert_eq!(endpoint.get_connect_timeout(), Some(Duration::from_secs(3)));
    assert_eq!(endpoint.get_tcp_keepalive(), None);
    assert_eq!(
        endpoint.get_tcp_keepalive_interval(),
        Some(Duration::from_secs(5))
    );
    assert_eq!(endpoint.get_tcp_keepalive_retries(), Some(4));

    let endpoint = endpoint.tcp_keepalive(Duration::from_secs(60));
    assert_eq!(endpoint.get_tcp_keepalive(), Some(Duration::from_secs(60)));
    let endpoint = endpoint.tcp_keepalive(None);
    assert_eq!(endpoint.get_tcp_keepalive(), None);
}

/// gRFC A18's point: a peer that stops taking what the client sends is
/// found within `TCP_USER_TIMEOUT`, not at the call's deadline. A relay
/// between client and server stops reading from the client, so the
/// client's data sits unacknowledged behind a zero window; with the user
/// timeout the kernel drops the connection and the call fails
/// `Unavailable` within seconds, without it the call waits for its
/// deadline.
///
/// Real sockets on Linux only: compio-sim keeps the option but doesn't
/// model what it does (its streams never time out unacknowledged data).
/// And Linux 5.1 or later: older kernels let `TCP_USER_TIMEOUT` bound
/// retransmissions but not zero-window probes, which this stall makes; the
/// test skips there. A packet blackhole would cover all kernels, but needs
/// root.
#[cfg(all(target_os = "linux", not(compio_sim)))]
#[test]
fn a_peer_that_stops_acknowledging_fails_the_call_within_the_user_timeout() {
    use std::cell::Cell;
    use std::rc::Rc;

    use grpc_compio::client::Grpc;
    use grpc_compio::codec::ProstCodec;
    use grpc_compio::{Code, Request};

    /// Relays one connection to `server`, until `stalled` is set: then it
    /// stops reading from the client, and keeps the connection open.
    async fn stalling_relay(server: SocketAddr, stalled: Rc<Cell<bool>>) -> SocketAddr {
        // A small receive buffer, so the window closes after a few KiB.
        let options = rt::SocketOptions {
            recv_buffer: Some(4096),
            ..Default::default()
        };
        let listener =
            rt::TcpListener::bind_with_socket_options("127.0.0.1:0".parse().unwrap(), options)
                .await
                .unwrap();
        let addr = listener.local_addr().unwrap();
        rt::spawn(async move {
            let (client, _) = listener.accept().await.unwrap();
            let upstream = rt::TcpStream::connect(server).await.unwrap();
            let (mut client_read, mut client_write) = tokio::io::split(client);
            let (mut server_read, mut server_write) = tokio::io::split(upstream);
            let up = rt::spawn(async move {
                let mut buf = vec![0; 1024];
                loop {
                    if stalled.get() {
                        // Hold the connection, read nothing more.
                        std::future::pending::<()>().await;
                    }
                    let n = client_read.read(&mut buf).await.unwrap_or(0);
                    // A read already waiting when the relay stalled (the polling
                    // driver has one) must not pass the request on: drop it.
                    if stalled.get() {
                        std::future::pending::<()>().await;
                    }
                    if n == 0 || server_write.write_all(&buf[..n]).await.is_err() {
                        break;
                    }
                    let _ = server_write.flush().await;
                }
            });
            let mut buf = vec![0; 16 * 1024];
            loop {
                let n = server_read.read(&mut buf).await.unwrap_or(0);
                if n == 0 || client_write.write_all(&buf[..n]).await.is_err() {
                    break;
                }
                let _ = client_write.flush().await;
            }
            up.await.unwrap();
        })
        .detach();
        addr
    }

    /// Connects through a relay, stalls it, and sends 4 MiB in one call
    /// with a deadline of `deadline`: the call's code and how long it took.
    async fn stalled_call(user_timeout: Option<Duration>, deadline: Duration) -> (Code, Duration) {
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let server = listener.local_addr().unwrap();
        let stop = Trigger::default();
        let mut builder = Server::builder();
        let router = builder.add_service(Okay);
        let serving = rt::spawn(
            router
                .listener(listener)
                .serve_with_shutdown(stop.clone().wait()),
        );
        let stalled = Rc::new(Cell::new(false));
        let relay = stalling_relay(server, stalled.clone()).await;
        let endpoint = Endpoint::from_shared(format!("http://{relay}"))
            .unwrap()
            .tcp_user_timeout(user_timeout);
        // Connected: the server's SETTINGS (its 1 MiB stream window) are in.
        let channel = endpoint.connect().await.unwrap();
        stalled.set(true);
        let client = Grpc::new(channel.clone());
        let mut request = Request::new(vec![7u8; 4 << 20]);
        request.set_timeout(deadline);
        let start = rt::now();
        let result = client
            .unary(
                request,
                "/test.Okay/Call",
                ProstCodec::<Vec<u8>, ()>::default(),
            )
            .await;
        let took = rt::now() - start;
        channel.close();
        stop.fire();
        serving.await.unwrap().unwrap();
        (
            result
                .expect_err("the relay never passes the request on")
                .code(),
            took,
        )
    }

    /// Whether the kernel is at least `major.minor`.
    fn kernel_at_least(major: u32, minor: u32) -> bool {
        let release = std::fs::read_to_string("/proc/sys/kernel/osrelease").unwrap_or_default();
        let mut parts = release
            .trim()
            .split(|c: char| !c.is_ascii_digit())
            .map(|part| part.parse::<u32>().unwrap_or(0));
        let found = (parts.next().unwrap_or(0), parts.next().unwrap_or(0));
        found >= (major, minor)
    }

    if !kernel_at_least(5, 1) {
        eprintln!("skipped: TCP_USER_TIMEOUT bounds zero-window probes from Linux 5.1");
        return;
    }
    rt::test(|| async {
        let (code, took) =
            stalled_call(Some(Duration::from_secs(1)), Duration::from_secs(60)).await;
        assert_eq!(code, Code::Unavailable, "after {took:?}");
        assert!(took < Duration::from_secs(30), "{took:?}");
        // Without it, nothing notices before the deadline.
        let (code, took) = stalled_call(None, Duration::from_secs(3)).await;
        assert_eq!(code, Code::DeadlineExceeded, "after {took:?}");
    });
}
