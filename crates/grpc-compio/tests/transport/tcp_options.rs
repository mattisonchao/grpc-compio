//! TCP options on the connections a server accepts and a client dials:
//! `TCP_NODELAY` (on by default) and keep-alive (off by default, with the
//! idle time, interval and probe count set when on). The test reads them
//! back from the live sockets. On compio and on compio-sim, which answers
//! socket2's option and address calls on its simulated sockets.
// Reading the options means borrowing the process's own socket descriptors.
#![allow(unsafe_code)]

use std::net::SocketAddr;
use std::os::fd::BorrowedFd;
use std::time::Duration;

use grpc_compio::client::Endpoint;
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
}

/// The options of this process's TCP socket from `local` to `peer`.
///
/// Under compio-sim, "this process" is the simulated process the scan runs
/// in: another process's socket fails with `EBADF`, as on a real machine.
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
        });
    }
    None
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
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), options)
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let mut builder = Server::builder();
    let router = builder.add_service(Okay);
    let serving = rt::spawn(router.serve_with_listener(listener, stop.clone().wait()));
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
    let serving = rt::spawn(router.serve_with_listener(listener, stop.clone().wait()));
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
                keepalive: None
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
            }
        );
        let options = accepted_with(ListenerOptions::new().tcp_nodelay(false)).await;
        assert!(!options.nodelay, "{options:?}");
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
                keepalive: None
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
            }
        );
        let options = dialed_with(|endpoint| endpoint.tcp_nodelay(false)).await;
        assert!(!options.nodelay, "{options:?}");
    });
}

/// The test below on compio-sim: `PerCoreServer::start` on the core of a
/// simulated process, where `serve_per_core` would start a thread.
#[cfg(compio_sim)]
#[test]
fn a_server_binding_its_own_listeners_takes_the_builder_options() {
    rt::test(|| async {
        let process = compio_sim::process::Builder::new("server").cores(1);
        let options = crate::common::on_process(process, async {
            let server = grpc_compio::server::PerCoreServer::start(
                1,
                "127.0.0.1:0".parse().unwrap(),
                |_| {
                    Server::builder()
                        .tcp_keepalive(Some(Duration::from_secs(21)))
                        .tcp_keepalive_interval(Duration::from_secs(7))
                        .tcp_keepalive_retries(5)
                        .tcp_nodelay(false)
                        .add_service(Okay)
                },
            )
            .await
            .unwrap();
            let addr = server.local_addr().expect("start binds a shared address");
            let mut client = rt::TcpStream::connect(addr).await.unwrap();
            client.write_all(PREFACE_AND_SETTINGS).await.unwrap();
            let mut settings = [0; 9];
            client.read_exact(&mut settings).await.unwrap();
            let options = wait_options(addr, client.local_addr()).await;
            drop(client);
            server.shutdown();
            server.wait().await.unwrap();
            options
        })
        .join()
        .await;
        assert_eq!(
            options,
            Options {
                nodelay: false,
                keepalive: Some((Duration::from_secs(21), Duration::from_secs(7), 5)),
            }
        );
    });
}

#[cfg(not(compio_sim))]
#[test]
fn a_server_binding_its_own_listeners_takes_the_builder_options() {
    let server = grpc_compio::server::serve_per_core(1, "127.0.0.1:0".parse().unwrap(), |_| {
        Server::builder()
            .tcp_keepalive(Some(Duration::from_secs(21)))
            .tcp_keepalive_interval(Duration::from_secs(7))
            .tcp_keepalive_retries(5)
            .tcp_nodelay(false)
            .add_service(Okay)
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
        }
    );
}

/// Waits until `recorder`'s `name` sums to at least `at_least`.
#[cfg(not(compio_sim))]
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
///
/// Not under compio-sim: it doesn't model `TCP_INFO` yet
/// (mattisonchao/compio-sim#34, compio-sim 0.4.0).
#[cfg(not(compio_sim))]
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
            if cfg!(all(target_os = "linux", not(compio_sim))) {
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
