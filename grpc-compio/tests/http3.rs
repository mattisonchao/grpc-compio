//! grpc-compio's client against its server over HTTP/3: every call kind,
//! metadata, errors, deadlines, cancellation and flow control. On compio
//! only: the deterministic runtime has no UDP.

#![cfg(not(grpc_compio_sim))]

mod certs;
mod common;

use std::cell::Cell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use common::Trigger;
use futures_util::StreamExt;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::metadata::MetadataValue;
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::{ClientTlsConfig, Error, Server};
use grpc_compio::{Code, Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
    #[prost(bytes = "vec", tag = "2")]
    pad: Vec<u8>,
}

fn num(value: i64) -> Num {
    Num {
        value,
        pad: Vec::new(),
    }
}

type Codec = ProstCodec<Num, Num>;

#[derive(Clone, Default)]
struct Svc {
    dropped: Rc<Cell<bool>>,
}

struct Guard(Rc<Cell<bool>>);

impl Drop for Guard {
    fn drop(&mut self) {
        self.0.set(true);
    }
}

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        match call.method() {
            "/test.Svc/Echo" => {
                grpc.unary(call, |req| async move {
                    let tag = req.metadata().get("x-tag").cloned();
                    let mut resp = Response::new(req.into_inner());
                    if let Some(tag) = tag {
                        resp.metadata_mut().insert("x-tag", tag);
                    }
                    Ok(resp)
                })
                .await
            }
            "/test.Svc/Fail" => {
                grpc.unary(call, |_req| async {
                    let mut s = Status::invalid_argument("bad value");
                    s.metadata_mut()
                        .insert("x-why", MetadataValue::from_static("because"));
                    Err::<Response<Num>, _>(s)
                })
                .await
            }
            "/test.Svc/Sum" => {
                grpc.client_streaming(call, |req| async move {
                    let mut s: Streaming<Num> = req.into_inner();
                    let mut sum = 0;
                    while let Some(n) = s.message().await? {
                        sum += n.value;
                    }
                    Ok(Response::new(num(sum)))
                })
                .await
            }
            "/test.Svc/Count" => {
                grpc.server_streaming(call, |req| async move {
                    let n = req.into_inner().value;
                    let mut items: Vec<Result<Num, Status>> =
                        (0..n.abs()).map(|i| Ok(num(i))).collect();
                    if n < 0 {
                        items.push(Err(Status::aborted("stopped")));
                    }
                    Ok(Response::new(futures_util::stream::iter(items)))
                })
                .await
            }
            "/test.Svc/Double" => {
                grpc.streaming(call, |req| async move {
                    let s = req.into_inner();
                    Ok(Response::new(s.map(|n| {
                        n.map(|n| Num {
                            value: n.value * 2,
                            pad: n.pad,
                        })
                    })))
                })
                .await
            }
            "/test.Svc/Sleep" => {
                let guard = Guard(self.dropped.clone());
                grpc.unary(call, |_req| async move {
                    let _guard = guard;
                    rt::sleep(Duration::from_secs(3600)).await;
                    Ok(Response::new(num(0)))
                })
                .await
            }
            "/test.Svc/Forever" => {
                let guard = Guard(self.dropped.clone());
                grpc.server_streaming(call, |_req| async move {
                    let stream = futures_util::stream::unfold((0, guard), |(i, g)| async move {
                        rt::sleep(Duration::from_millis(10)).await;
                        Some((Ok(num(i)), (i + 1, g)))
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
    client_tls: ClientTlsConfig,
    stop: Trigger,
    serving: rt::JoinHandle<Result<(), Error>>,
}

impl Running {
    async fn shutdown(self) {
        self.stop.fire();
        self.serving.await.unwrap().unwrap();
    }

    fn endpoint(&self) -> Endpoint {
        Endpoint::from_shared(format!("https://{}", self.addr))
            .unwrap()
            .http3(true)
            .tls_config(self.client_tls.clone())
            .unwrap()
    }

    fn client(&self) -> Client<Channel> {
        Client::new(self.endpoint().connect_lazy())
    }
}

async fn start(svc: Svc, server: Server) -> Running {
    let pki = certs::Pki::new();
    let (server_tls, client_tls) = (pki.rustls_server(), pki.client());
    let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
    let addr = socket.local_addr().unwrap();
    let stop = Trigger::default();
    let mut server = server;
    let router = server.add_service(svc);
    let serving =
        rt::spawn(router.serve_http3_with_socket(socket, server_tls, stop.clone().wait()));
    Running {
        addr,
        client_tls,
        stop,
        serving,
    }
}

/// Waits up to a second for `flag`.
async fn eventually(flag: &Cell<bool>) -> bool {
    for _ in 0..100 {
        if flag.get() {
            return true;
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
    flag.get()
}

#[test]
fn unary_with_metadata_both_ways() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let mut req = Request::new(num(7));
        req.metadata_mut()
            .insert("x-tag", MetadataValue::from_static("abc"));
        let resp = c
            .unary(req, "/test.Svc/Echo", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.metadata().get("x-tag").unwrap(), "abc");
        assert_eq!(resp.into_inner().value, 7);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn error_status_with_metadata() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Fail", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
        assert_eq!(err.message(), "bad value");
        assert_eq!(err.metadata().get("x-why").unwrap(), "because");
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Nope", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn client_streaming() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let input = futures_util::stream::iter((1..=10).map(num));
        let resp = c
            .client_streaming(Request::new(input), "/test.Svc/Sum", Codec::default())
            .await
            .unwrap();
        assert_eq!(resp.into_inner().value, 55);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn server_streaming_with_trailing_error() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let resp = c
            .server_streaming(Request::new(num(4)), "/test.Svc/Count", Codec::default())
            .await
            .unwrap();
        let got: Vec<i64> = resp.into_inner().map(|n| n.unwrap().value).collect().await;
        assert_eq!(got, [0, 1, 2, 3]);
        let resp = c
            .server_streaming(Request::new(num(-2)), "/test.Svc/Count", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        assert_eq!(s.message().await.unwrap().unwrap().value, 0);
        assert_eq!(s.message().await.unwrap().unwrap().value, 1);
        assert_eq!(s.message().await.unwrap_err().code(), Code::Aborted);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn bidirectional_streaming() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let input = futures_util::stream::iter((1..=50).map(num));
        let resp = c
            .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        let mut got = Vec::new();
        while let Some(n) = s.message().await.unwrap() {
            got.push(n.value);
        }
        assert_eq!(got, (1..=50).map(|i| i * 2).collect::<Vec<_>>());
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn messages_larger_than_the_windows() {
    rt::test(|| async {
        // 64 KiB windows each way, 300 KiB messages.
        let server = start(
            Svc::default(),
            Server::builder()
                .initial_stream_window_size(64 * 1024)
                .initial_connection_window_size(256 * 1024),
        )
        .await;
        let endpoint = server
            .endpoint()
            .initial_stream_window_size(64 * 1024)
            .initial_connection_window_size(256 * 1024);
        let c = Client::new(endpoint.connect_lazy());
        let big = |i| Num {
            value: i,
            pad: vec![i as u8; 300 * 1024],
        };
        let input = futures_util::stream::iter((1..=8).map(big));
        let resp = c
            .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        let mut got = 0;
        while let Some(n) = s.message().await.unwrap() {
            got += 1;
            assert_eq!(n.value, got * 2);
            assert_eq!(n.pad, vec![got as u8; 300 * 1024]);
        }
        assert_eq!(got, 8);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn many_concurrent_calls_on_one_connection() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let calls = (0..64).map(|i| {
            let c = c.clone();
            async move {
                c.unary(Request::new(num(i)), "/test.Svc/Echo", Codec::default())
                    .await
                    .unwrap()
                    .into_inner()
                    .value
            }
        });
        let got = futures_util::future::join_all(calls).await;
        assert_eq!(got, (0..64).collect::<Vec<_>>());
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn deadline_exceeded_drops_server_handler() {
    rt::test(|| async {
        let svc = Svc::default();
        let dropped = svc.dropped.clone();
        let server = start(svc, Server::builder()).await;
        let c = server.client();
        c.inner().ready().await.unwrap();
        let mut req = Request::new(num(0));
        req.set_timeout(Duration::from_millis(50));
        let start = rt::now();
        let err = c
            .unary(req, "/test.Svc/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        assert!(rt::now() - start < Duration::from_secs(5));
        assert!(
            eventually(&dropped).await,
            "the server handler is dropped too"
        );
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn dropping_response_stream_cancels_the_call() {
    rt::test(|| async {
        let svc = Svc::default();
        let dropped = svc.dropped.clone();
        let server = start(svc, Server::builder()).await;
        let c = server.client();
        let resp = c
            .server_streaming(Request::new(num(0)), "/test.Svc/Forever", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        assert_eq!(s.message().await.unwrap().unwrap().value, 0);
        drop(s);
        assert!(
            eventually(&dropped).await,
            "dropping the response resets the call"
        );
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn closing_the_channel_cancels_calls() {
    rt::test(|| async {
        let svc = Svc::default();
        let dropped = svc.dropped.clone();
        let server = start(svc, Server::builder()).await;
        let c = server.client();
        c.inner().ready().await.unwrap();
        let channel = c.inner().clone();
        let closer = rt::spawn(async move {
            rt::sleep(Duration::from_millis(50)).await;
            channel.close();
        });
        let err = c
            .unary(Request::new(num(0)), "/test.Svc/Sleep", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Cancelled, "{err:?}");
        closer.await.unwrap();
        // The server sees the connection go, and drops the handler.
        assert!(eventually(&dropped).await);
        server.shutdown().await;
    });
}

#[test]
fn graceful_shutdown_lets_calls_finish() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        let c = server.client();
        let resp = c
            .server_streaming(Request::new(num(3)), "/test.Svc/Count", Codec::default())
            .await
            .unwrap();
        server.stop.fire();
        let got: Vec<i64> = resp.into_inner().map(|n| n.unwrap().value).collect().await;
        assert_eq!(got, [0, 1, 2]);
        server.serving.await.unwrap().unwrap();
        c.inner().close();
    });
}

#[test]
fn no_server_is_unavailable() {
    rt::test(|| async {
        let client_tls = certs::Pki::new().client();
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let port = socket.local_addr().unwrap().port();
        drop(socket);
        let endpoint = Endpoint::from_shared(format!("https://127.0.0.1:{port}"))
            .unwrap()
            .http3(true)
            .tls_config(client_tls)
            .unwrap()
            .connect_timeout(Duration::from_millis(500));
        let c = Client::new(endpoint.connect_lazy());
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
    });
}

#[test]
fn untrusted_server_is_unavailable() {
    rt::test(|| async {
        let server = start(Svc::default(), Server::builder()).await;
        // A client that trusts another certificate.
        let other = certs::Pki::new().client();
        let endpoint = server
            .endpoint()
            .tls_config(other)
            .unwrap()
            .connect_timeout(Duration::from_secs(5));
        let c = Client::new(endpoint.connect_lazy());
        let err = c
            .unary(Request::new(num(1)), "/test.Svc/Echo", Codec::default())
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        server.shutdown().await;
    });
}
