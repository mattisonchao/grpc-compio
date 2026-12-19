//! Trailing metadata on calls that succeed: a handler sets it on its
//! `Response`, or ends its response stream with an `Ok` status that carries
//! it; the client reads it from `Response::trailers` or
//! `Streaming::trailers`. Runs on compio and under the deterministic runtime.

use crate::common;

use std::net::SocketAddr;

use common::*;
use futures_util::StreamExt;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::metadata::{MetadataMap, MetadataValue};
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::Server;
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

/// Trailers with an ASCII and a binary entry.
fn trailers(tag: &'static str) -> MetadataMap {
    let mut trailers = MetadataMap::new();
    trailers.insert("x-tail", MetadataValue::from_static(tag));
    trailers.insert_bin("x-tail-bin", MetadataValue::from_bytes(&[0, 1, 0xfe, 0xff]));
    trailers
}

fn assert_trailers(trailers: &MetadataMap, tag: &str) {
    assert_eq!(trailers.get("x-tail").unwrap(), tag);
    assert_eq!(
        trailers.get_bin("x-tail-bin").unwrap().to_bytes().unwrap(),
        &[0, 1, 0xfe, 0xff][..]
    );
}

#[derive(Clone, Default)]
struct Svc;

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        match call.method() {
            "/test.Svc/Unary" => {
                grpc.unary(call, |req| async move {
                    let mut resp = Response::new(req.into_inner());
                    resp.metadata_mut()
                        .insert("x-head", MetadataValue::from_static("h"));
                    resp.set_trailers(trailers("unary"));
                    Ok(resp)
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
                    let mut resp = Response::new(num(sum));
                    *resp.trailers_mut() = trailers("sum");
                    Ok(resp)
                })
                .await
            }
            // Trailers on the response, known before the stream starts.
            "/test.Svc/Count" => {
                grpc.server_streaming(call, |req| async move {
                    let n = req.into_inner().value;
                    let items = (0..n).map(|i| Ok(num(i)));
                    let mut resp = Response::new(futures_util::stream::iter(items));
                    resp.set_trailers(trailers("count"));
                    Ok(resp)
                })
                .await
            }
            // Trailers known only at the end: an `Ok` status ends the stream.
            // Its metadata is added to the response's trailers.
            "/test.Svc/Double" => {
                grpc.streaming(call, |req| async move {
                    let s = req.into_inner();
                    let end = Status::with_metadata(Code::Ok, "", trailers("double"));
                    let mut resp = Response::new(
                        s.map(|n| n.map(|n| num(n.value * 2)))
                            .chain(futures_util::stream::iter([Err(end)])),
                    );
                    resp.trailers_mut()
                        .insert("x-early", MetadataValue::from_static("e"));
                    Ok(resp)
                })
                .await
            }
            // A failed call sends the error's metadata, not the response's
            // trailers.
            "/test.Svc/FailStream" => {
                grpc.server_streaming(call, |_req| async move {
                    let mut end = Status::aborted("stopped");
                    end.metadata_mut()
                        .insert("x-why", MetadataValue::from_static("because"));
                    let items = [Ok(num(1)), Err(end)];
                    let mut resp = Response::new(futures_util::stream::iter(items));
                    resp.set_trailers(trailers("dropped"));
                    Ok(resp)
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

fn client(addr: SocketAddr) -> Client<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    Client::new(endpoint.connect_lazy())
}

#[test]
fn unary_trailers_on_success() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let c = client(server.addr);
        let resp = c
            .unary(Request::new(num(7)), "/test.Svc/Unary", Codec::default())
            .await
            .unwrap();
        assert_trailers(resp.trailers().unwrap(), "unary");
        assert!(resp.trailers().unwrap().get("grpc-status").is_none());
        // Merged into the metadata too, as tonic does.
        assert_eq!(resp.metadata().get("x-head").unwrap(), "h");
        assert_trailers(resp.metadata(), "unary");
        assert_eq!(resp.into_inner().value, 7);
        server.shutdown().await;
    });
}

#[test]
fn client_streaming_trailers_on_success() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let c = client(server.addr);
        let input = futures_util::stream::iter((1..=4).map(num));
        let resp = c
            .client_streaming(Request::new(input), "/test.Svc/Sum", Codec::default())
            .await
            .unwrap();
        assert_trailers(resp.trailers().unwrap(), "sum");
        assert_eq!(resp.into_inner().value, 10);
        server.shutdown().await;
    });
}

#[test]
fn server_streaming_trailers_from_the_response() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let c = client(server.addr);
        let resp = c
            .server_streaming(Request::new(num(3)), "/test.Svc/Count", Codec::default())
            .await
            .unwrap();
        assert!(resp.trailers().is_none());
        let mut s = resp.into_inner();
        let mut got = Vec::new();
        while let Some(n) = s.message().await.unwrap() {
            got.push(n.value);
        }
        assert_eq!(got, [0, 1, 2]);
        assert_trailers(&s.trailers().await.unwrap().unwrap(), "count");
        server.shutdown().await;
    });
}

#[test]
fn server_streaming_trailers_with_no_message() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let c = client(server.addr);
        let resp = c
            .server_streaming(Request::new(num(0)), "/test.Svc/Count", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        assert!(s.message().await.unwrap().is_none());
        assert_trailers(&s.trailers().await.unwrap().unwrap(), "count");
        server.shutdown().await;
    });
}

#[test]
fn stream_ends_with_ok_status_carrying_trailers() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let c = client(server.addr);
        let input = futures_util::stream::iter((1..=3).map(num));
        let resp = c
            .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
            .await
            .unwrap();
        let mut s = resp.into_inner();
        let mut got = Vec::new();
        while let Some(n) = s.message().await.unwrap() {
            got.push(n.value);
        }
        assert_eq!(got, [2, 4, 6]);
        let trailers = s.trailers().await.unwrap().unwrap();
        assert_trailers(&trailers, "double");
        assert_eq!(trailers.get("x-early").unwrap(), "e");
        server.shutdown().await;
    });
}

#[test]
fn failed_call_sends_the_errors_metadata() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let c = client(server.addr);
        let resp = c
            .server_streaming(
                Request::new(num(0)),
                "/test.Svc/FailStream",
                Codec::default(),
            )
            .await
            .unwrap();
        let mut s = resp.into_inner();
        assert_eq!(s.message().await.unwrap().unwrap().value, 1);
        let err = s.message().await.unwrap_err();
        assert_eq!(err.code(), Code::Aborted);
        assert_eq!(err.metadata().get("x-why").unwrap(), "because");
        assert!(err.metadata().get("x-tail").is_none());
        server.shutdown().await;
    });
}
