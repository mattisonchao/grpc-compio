//! Serving and calling over transports other than TCP: Unix domain sockets.
//! Runs on compio and under the deterministic runtime.

mod common;

use std::cell::Cell;
use std::path::PathBuf;

use common::Trigger;
use futures_util::StreamExt;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::{Error, Listener, Server};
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
        match call.method() {
            "/test.Svc/Echo" => {
                grpc.unary(
                    call,
                    |req| async move { Ok(Response::new(req.into_inner())) },
                )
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
    let stop = Trigger::default();
    let router = Server::builder().add_service(Svc);
    let serving = rt::spawn(router.serve_with_listener(listener, stop.clone().wait()));
    Running { stop, serving }
}

/// Unary, server streaming and bidirectional streaming calls on `channel`.
async fn exercise(channel: Channel) {
    let c = Client::new(channel);
    let resp = c
        .unary(Request::new(num(7)), "/test.Svc/Echo", Codec::default())
        .await
        .unwrap();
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
#[cfg(all(unix, not(grpc_compio_sim)))]
#[test]
fn unix_regular_file_is_not_replaced() {
    rt::test(|| async {
        let path = socket_path();
        std::fs::write(&path, b"data").unwrap();
        let err = Listener::bind_unix(&path).await.unwrap_err();
        assert_eq!(err.kind(), std::io::ErrorKind::AddrInUse);
        assert_eq!(std::fs::read(&path).unwrap(), b"data");
        std::fs::remove_file(&path).unwrap();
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
