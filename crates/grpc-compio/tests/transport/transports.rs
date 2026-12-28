//! Serving and calling over transports other than TCP: Unix domain sockets
//! and the in-process transport. Runs on compio and under the deterministic
//! runtime.

use crate::common;

use std::cell::Cell;
use std::path::PathBuf;
use std::time::Duration;

use common::Trigger;
use futures_util::StreamExt;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::transport::Error;
use grpc_compio::{Code, Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

fn num(value: i64) -> Num {
    Num { value }
}

type Codec = ProstCodec<Num, Num>;

#[derive(Clone, Default)]
struct Svc;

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
            // The caller's uid and pid as `uid << 32 | pid` (pid 0 when the
            // system doesn't say), or -1 without credentials.
            #[cfg(unix)]
            "/test.Svc/PeerCred" => {
                let of_call = call.peer_cred();
                grpc.unary(call, move |req| async move {
                    assert_eq!(req.peer_cred(), of_call, "the call says the same");
                    let packed = req.peer_cred().map_or(-1, |cred| {
                        (i64::from(cred.uid()) << 32) | i64::from(cred.pid().unwrap_or(0))
                    });
                    Ok(Response::new(num(packed)))
                })
                .await
            }
            // 1 when the call has no remote address.
            "/test.Svc/NoPeer" => {
                grpc.unary(call, |req| async move {
                    Ok(Response::new(num(req.remote_addr().is_none() as i64)))
                })
                .await
            }
            "/test.Svc/Count" => {
                grpc.server_streaming(call, |req| async move {
                    let n = req.into_inner().value;
                    Ok(Response::new(futures_util::stream::iter(
                        (0..n).map(|i| Ok(num(i))),
                    )))
                })
                .await
            }
            "/test.Svc/Double" => {
                grpc.streaming(call, |req| async move {
                    let s: Streaming<Num> = req.into_inner();
                    Ok(Response::new(s.map(|n| n.map(|n| num(n.value * 2)))))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

/// A running server, on any listener.
struct Running {
    stop: Trigger,
    serving: rt::JoinHandle<Result<(), Error>>,
}

impl Running {
    async fn shutdown(self) {
        self.stop.fire();
        self.serving.await.unwrap().unwrap();
    }
}

fn serve(listener: Listener) -> Running {
    serve_with(listener, Server::builder())
}

fn serve_with(listener: Listener, mut server: Server) -> Running {
    let stop = Trigger::default();
    let router = server.add_service(Svc);
    let serving = rt::spawn(
        router
            .listener(listener)
            .serve_with_shutdown(stop.clone().wait()),
    );
    Running { stop, serving }
}

/// Unary, server streaming and bidirectional streaming calls on `channel`.
async fn exercise(channel: Channel) {
    let c = Client::new(channel);
    let resp = c
        .unary(Request::new(num(7)), "/test.Svc/Echo", Codec::default())
        .await
        .unwrap();
    assert_eq!(resp.remote_addr(), None, "the transport has no address");
    assert_eq!(resp.into_inner().value, 7);
    let resp = c
        .server_streaming(Request::new(num(5)), "/test.Svc/Count", Codec::default())
        .await
        .unwrap();
    let got: Vec<i64> = resp.into_inner().map(|n| n.unwrap().value).collect().await;
    assert_eq!(got, [0, 1, 2, 3, 4]);
    let input = futures_util::stream::iter((1..=20).map(num));
    let resp = c
        .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
        .await
        .unwrap();
    let got: Vec<i64> = resp.into_inner().map(|n| n.unwrap().value).collect().await;
    assert_eq!(got, (1..=20).map(|i| i * 2).collect::<Vec<_>>());
    let resp = c
        .unary(Request::new(num(0)), "/test.Svc/NoPeer", Codec::default())
        .await
        .unwrap();
    assert_eq!(resp.into_inner().value, 1, "no remote address");
}

async fn echo(channel: Channel) -> Result<i64, Status> {
    Client::new(channel)
        .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
        .await
        .map(|r| r.into_inner().value)
}

/// A socket path no other test uses.
#[cfg(unix)]
fn socket_path() -> PathBuf {
    thread_local! {
        static NEXT: Cell<u32> = const { Cell::new(0) };
    }
    let n = NEXT.with(|n| n.replace(n.get() + 1));
    let thread = format!("{:?}", std::thread::current().id());
    let thread: String = thread.chars().filter(char::is_ascii_digit).collect();
    std::env::temp_dir().join(format!(
        "grpc-compio-{}-{thread}-{n}.sock",
        std::process::id()
    ))
}

#[cfg(unix)]
fn unix_channel(path: &std::path::Path) -> Channel {
    Endpoint::from_shared(format!("unix:{}", path.display()))
        .unwrap()
        .connect_lazy()
}

#[cfg(unix)]
#[test]
fn unix_calls() {
    rt::test(|| async {
        let path = socket_path();
        let listener = Listener::bind_unix(&path).await.unwrap();
        assert_eq!(listener.local_path(), Some(path.as_path()));
        assert!(listener.local_addr().is_err());
        let server = serve(listener);
        exercise(unix_channel(&path)).await;
        // unix://absolute_path, as gRPC names it.
        let endpoint = Endpoint::from_shared(format!("unix://{}", path.display())).unwrap();
        exercise(endpoint.connect_lazy()).await;
        server.shutdown().await;
    });
}

/// The packed credentials the `PeerCred` method sees on `channel`.
#[cfg(unix)]
async fn peer_cred(channel: Channel) -> i64 {
    Client::new(channel)
        .unary(Request::new(num(0)), "/test.Svc/PeerCred", Codec::default())
        .await
        .unwrap()
        .into_inner()
        .value
}

/// A call on a Unix socket carries the calling process's credentials; one
/// on TCP or in process carries none. compio-sim's sockets have none.
#[cfg(unix)]
#[test]
fn unix_calls_carry_the_peer_credentials() {
    use std::os::unix::fs::MetadataExt;

    rt::test(|| async {
        let path = socket_path();
        let server = serve(Listener::bind_unix(&path).await.unwrap());
        let packed = peer_cred(unix_channel(&path)).await;
        if cfg!(compio_sim) {
            assert_eq!(packed, -1);
        } else {
            // The socket file is ours: its owner is this process's user.
            let uid = std::fs::metadata(&path).unwrap().uid();
            assert_eq!(packed >> 32, i64::from(uid));
            let pid = if cfg!(any(target_os = "linux", target_os = "android")) {
                i64::from(std::process::id())
            } else {
                0
            };
            assert_eq!(packed & 0xffff_ffff, pid);
        }
        server.shutdown().await;

        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let server = serve(listener);
        let tcp = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy();
        assert_eq!(peer_cred(tcp).await, -1);
        server.shutdown().await;

        let (listener, endpoint) = Listener::in_process();
        let server = serve(listener);
        assert_eq!(peer_cred(endpoint.connect_lazy()).await, -1);
        server.shutdown().await;
    });
}

#[cfg(unix)]
#[test]
fn unix_shutdown_removes_the_socket_file() {
    rt::test(|| async {
        let path = socket_path();
        let server = serve(Listener::bind_unix(&path).await.unwrap());
        let channel = unix_channel(&path);
        assert_eq!(echo(channel.clone()).await.unwrap(), 1);
        server.shutdown().await;
        let gone = rt::UnixStream::connect(&path).await.unwrap_err();
        assert_eq!(gone.kind(), std::io::ErrorKind::NotFound);
        let err = echo(unix_channel(&path)).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
    });
}

#[cfg(unix)]
#[test]
fn unix_missing_socket_is_unavailable() {
    rt::test(|| async {
        let path = socket_path();
        let err = echo(unix_channel(&path)).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert!(err.message().contains("unix:"), "{}", err.message());
    });
}

#[cfg(unix)]
#[test]
fn unix_stale_socket_file_is_replaced() {
    rt::test(|| async {
        let path = socket_path();
        // A server that went away without removing its file.
        drop(rt::UnixListener::bind(&path).await.unwrap());
        let err = echo(unix_channel(&path)).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        let server = serve(Listener::bind_unix(&path).await.unwrap());
        assert_eq!(echo(unix_channel(&path)).await.unwrap(), 1);
        server.shutdown().await;
    });
}

#[cfg(unix)]
#[test]
fn unix_socket_in_use_is_not_replaced() {
    rt::test(|| async {
        let path = socket_path();
        let server = serve(Listener::bind_unix(&path).await.unwrap());
        let err = Listener::bind_unix(&path).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse);
        assert_eq!(echo(unix_channel(&path)).await.unwrap(), 1);
        server.shutdown().await;
    });
}

/// A file that is not a socket is never removed.
#[cfg(unix)]
#[test]
fn unix_regular_file_is_not_replaced() {
    rt::test(|| async {
        let path = socket_path();
        std::fs::write(&path, b"data").unwrap();
        let err = Listener::bind_unix(&path).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse);
        {
            assert_eq!(std::fs::read(&path).unwrap(), b"data");
            std::fs::remove_file(&path).unwrap();
        }
    });
}

#[cfg(unix)]
#[test]
fn unix_endpoint_names() {
    let e = Endpoint::from_static("unix:/tmp/a.sock");
    assert_eq!(e.uri(), "http://localhost/");
    assert!(Endpoint::from_shared("unix:relative.sock").is_ok());
    assert!(Endpoint::from_shared("unix:///tmp/a.sock").is_ok());
    assert!(Endpoint::from_shared("unix:").is_err());
    assert!(Endpoint::from_shared("unix://relative.sock").is_err());
}

#[test]
fn in_process_calls() {
    rt::test(|| async {
        let (listener, endpoint) = Listener::in_process();
        assert!(listener.local_addr().is_err());
        let server = serve(listener);
        exercise(endpoint.connect_lazy()).await;
        // Endpoint settings apply, and a second channel gets its own
        // connection.
        let other = endpoint
            .timeout(std::time::Duration::from_secs(5))
            .connect()
            .await
            .unwrap();
        exercise(other).await;
        server.shutdown().await;
    });
}

#[test]
fn in_process_graceful_shutdown() {
    rt::test(|| async {
        let (listener, endpoint) = Listener::in_process();
        let server = serve(listener);
        let channel = endpoint.connect_lazy();
        let c = Client::new(channel.clone());
        // A call in flight when the shutdown starts still finishes.
        let input = futures_util::stream::iter((1..=3).map(num));
        let resp = c
            .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
            .await
            .unwrap();
        let mut stream = resp.into_inner();
        assert_eq!(stream.message().await.unwrap().unwrap().value, 2);
        server.stop.fire();
        let mut rest = Vec::new();
        while let Some(n) = stream.message().await.unwrap() {
            rest.push(n.value);
        }
        assert_eq!(rest, [4, 6]);
        server.serving.await.unwrap().unwrap();
        // The listener is gone: new calls fail.
        let err = echo(endpoint.connect_lazy()).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
    });
}

#[test]
fn in_process_without_a_server_is_unavailable() {
    rt::test(|| async {
        let (listener, endpoint) = Listener::in_process();
        drop(listener);
        let err = echo(endpoint.connect_lazy()).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert!(err.message().contains("in-process"), "{}", err.message());
    });
}

/// An in-process endpoint dials only on the slot of its listener, not from
/// another thread.
#[test]
fn in_process_on_another_thread_is_unavailable() {
    rt::test(|| async {
        let (listener, endpoint) = Listener::in_process();
        let server = serve(listener);
        let elsewhere = endpoint.clone();
        let code = common::on_another_thread(move || async move {
            echo(elsewhere.connect_lazy()).await.unwrap_err().code()
        })
        .await;
        assert_eq!(code, Code::Unavailable);
        // Its own slot still dials it.
        echo(endpoint.connect_lazy()).await.unwrap();
        server.shutdown().await;
    });
}

/// The server's connection limits apply to these transports too: an idle
/// connection is closed, and the channel dials again for the next call.
async fn idle_connection_is_closed(listener: Listener, channel: Channel) {
    let server = serve_with(
        listener,
        Server::builder().max_connection_idle(std::time::Duration::from_millis(100)),
    );
    assert_eq!(echo(channel.clone()).await.unwrap(), 1);
    assert!(channel.is_connected());
    let start = rt::now();
    while channel.is_connected() {
        assert!(
            rt::now() - start < std::time::Duration::from_secs(5),
            "GOAWAY after idling"
        );
        rt::sleep(std::time::Duration::from_millis(10)).await;
    }
    assert_eq!(echo(channel).await.unwrap(), 1);
    server.shutdown().await;
}

#[test]
fn in_process_idle_connection_is_closed() {
    rt::test(|| async {
        let (listener, endpoint) = Listener::in_process();
        idle_connection_is_closed(listener, endpoint.connect_lazy()).await;
    });
}

#[cfg(unix)]
#[test]
fn unix_idle_connection_is_closed() {
    rt::test(|| async {
        let path = socket_path();
        let listener = Listener::bind_unix(&path).await.unwrap();
        idle_connection_is_closed(listener, unix_channel(&path)).await;
    });
}

/// TCP options on both ends change nothing about the calls; tcp_options.rs
/// reads them back.
#[test]
fn tcp_options_on_both_ends_change_no_call() {
    rt::test(|| async {
        let options = ListenerOptions::new()
            .tcp_nodelay(false)
            .tcp_keepalive(Duration::from_secs(15))
            .tcp_keepalive_interval(Duration::from_secs(15))
            .tcp_keepalive_retries(9);
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), options)
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let server = serve(listener);
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .tcp_nodelay(false)
            .tcp_keepalive(Duration::from_secs(15))
            .tcp_keepalive_interval(Duration::from_secs(15))
            .tcp_keepalive_retries(9)
            .connect_lazy();
        assert_eq!(echo(channel.clone()).await.unwrap(), 1);
        channel.close();
        server.shutdown().await;
    });
}

#[test]
fn abstract_and_vsock_endpoint_names() {
    let linux = cfg!(target_os = "linux");
    let e = Endpoint::from_shared("unix-abstract:grpc-compio-name");
    assert_eq!(e.is_ok(), linux || cfg!(target_os = "android"));
    if let Ok(e) = e {
        assert_eq!(e.uri(), "http://localhost/");
    }
    assert!(Endpoint::from_shared("unix-abstract:").is_err());
    let e = Endpoint::from_shared("vsock:2:50051");
    assert_eq!(e.is_ok(), linux);
    if let Ok(e) = e {
        assert_eq!(e.uri(), "http://localhost/");
    }
    for bad in [
        "vsock:",
        "vsock:2",
        "vsock:2:x",
        "vsock:-1:5",
        "vsock:2:5:6",
    ] {
        assert!(Endpoint::from_shared(bad).is_err(), "{bad}");
    }
}

/// A name no other test uses, in the abstract namespace.
#[cfg(any(target_os = "linux", target_os = "android"))]
fn abstract_name() -> String {
    let path = socket_path();
    let name = path.file_name().unwrap().to_string_lossy();
    format!("grpc-compio-test/{name}")
}

/// Calls over an abstract Unix socket, by endpoint and by target. compio-sim
/// doesn't simulate abstract sockets, so there binding one fails.
#[cfg(any(target_os = "linux", target_os = "android"))]
#[test]
fn unix_abstract_calls() {
    rt::test(|| async {
        let name = abstract_name();
        let bound = Listener::bind_unix_abstract(&name).await;
        if cfg!(compio_sim) {
            let err = bound.unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::Unsupported);
            let dialed = Endpoint::from_shared(format!("unix-abstract:{name}"))
                .unwrap()
                .connect()
                .await
                .unwrap_err();
            assert!(dialed.to_string().contains("unix-abstract:"), "{dialed}");
            return;
        }
        let listener = bound.unwrap();
        assert!(listener.local_addr().is_err());
        assert_eq!(listener.local_path(), None);
        // The name is taken while the listener lives.
        let taken = Listener::bind_unix_abstract(&name).await.unwrap_err();
        assert_eq!(taken.kind(), std::io::ErrorKind::AddrInUse);
        let server = serve(listener);
        let endpoint = Endpoint::from_shared(format!("unix-abstract:{name}")).unwrap();
        exercise(endpoint.connect_lazy()).await;
        exercise(Channel::from_target(&format!("unix-abstract:{name}")).unwrap()).await;
        // An abstract socket is a Unix socket: the peer's credentials come.
        let uid = std::os::unix::fs::MetadataExt::uid(&std::fs::metadata("/proc/self").unwrap());
        assert_eq!(
            peer_cred(endpoint.connect_lazy()).await >> 32,
            i64::from(uid)
        );
        server.shutdown().await;
        // Free again, and nobody listens.
        let err = echo(endpoint.connect_lazy()).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        drop(Listener::bind_unix_abstract(&name).await.unwrap());
    });
}

/// Calls over vsock, through the host's loopback (`VMADDR_CID_LOCAL`), where
/// the host has it (the `vsock_loopback` module); skipped elsewhere.
/// compio-sim doesn't simulate vsock, so there binding fails.
#[cfg(target_os = "linux")]
#[test]
fn vsock_calls() {
    const ANY: u32 = u32::MAX;
    const LOCAL: u32 = 1;

    rt::test(|| async {
        // A port per process and test thread.
        let port = 40_000 + std::process::id() % 20_000;
        let bound = Listener::bind_vsock(ANY, port).await;
        if cfg!(compio_sim) {
            let err = bound.unwrap_err();
            assert_eq!(err.kind(), std::io::ErrorKind::Unsupported);
            let dialed = Endpoint::from_shared(format!("vsock:{LOCAL}:{port}"))
                .unwrap()
                .connect()
                .await
                .unwrap_err();
            assert!(dialed.to_string().contains("vsock:"), "{dialed}");
            return;
        }
        let listener = match bound {
            Ok(listener) => listener,
            Err(e) => {
                eprintln!("skipped: this host has no vsock ({e})");
                return;
            }
        };
        assert!(listener.local_addr().is_err());
        let server = serve(listener);
        let target = format!("vsock:{LOCAL}:{port}");
        match Endpoint::from_shared(target.clone())
            .unwrap()
            .connect()
            .await
        {
            Ok(channel) => {
                exercise(channel).await;
                exercise(Channel::from_target(&target).unwrap()).await;
                // vsock peers have no Unix credentials.
                assert_eq!(peer_cred(Channel::from_target(&target).unwrap()).await, -1);
            }
            // vsock without its loopback transport: nothing to call.
            Err(e) => eprintln!("skipped: no vsock loopback ({e})"),
        }
        server.shutdown().await;
    });
}
