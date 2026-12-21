//! grpc-compio's client against its server: every call kind, metadata,
//! deadlines, cancellation, wait-for-ready and reconnects.

use crate::common;

use std::cell::Cell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use common::*;
use futures_util::StreamExt;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client, GrpcService};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::metadata::MetadataValue;
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::{Code, Request, Response, Status};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

mod cancellation;
mod dialing;
mod kinds;
mod streams;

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
struct Svc {
    dropped: Rc<Cell<bool>>,
    /// A `Sleep` handler has started: the server has the call.
    started: Rc<Cell<bool>>,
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
        match call.path() {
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
            "/test.Svc/Details" => {
                // Fails with the bytes of the request's `x-blob-bin` as the
                // status details, and echoes them in the trailers.
                grpc.unary(call, |req| async move {
                    let blob = req
                        .metadata()
                        .get_bin("x-blob-bin")
                        .map(|v| v.to_bytes().unwrap())
                        .unwrap_or_default();
                    let mut s = Status::with_details(
                        Code::FailedPrecondition,
                        "see the details",
                        blob.clone(),
                    );
                    s.metadata_mut()
                        .insert_bin("x-blob-bin", MetadataValue::from_bytes(&blob));
                    Err::<Response<Num>, _>(s)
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
            // Answers with the first message, without reading the rest.
            "/test.Svc/FirstOf" => {
                grpc.client_streaming(call, |req| async move {
                    let mut s: Streaming<Num> = req.into_inner();
                    Ok(Response::new(s.message().await?.unwrap_or_default()))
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
                    Ok(Response::new(s.map(|n| n.map(|n| num(n.value * 2)))))
                })
                .await
            }
            // Answers with the first message, without reading the rest.
            "/test.Svc/First" => {
                grpc.streaming(call, |req| async move {
                    let mut s: Streaming<Num> = req.into_inner();
                    let first = s.message().await?.unwrap_or_default();
                    Ok(Response::new(futures_util::stream::iter([Ok(first)])))
                })
                .await
            }
            "/test.Svc/Sleep" => {
                let guard = Guard(self.dropped.clone());
                let started = self.started.clone();
                grpc.unary(call, |_req| async move {
                    let _guard = guard;
                    started.set(true);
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

fn client(addr: SocketAddr) -> Client<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    Client::new(endpoint.connect_lazy())
}

fn client_channel(addr: SocketAddr) -> Channel {
    Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect_lazy()
}
