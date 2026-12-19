//! The kind of each call reaches the service a client calls through: calls
//! made through `Grpc` carry their `CallType` in the request's extensions,
//! for wrappers that label metrics with it. Runs on compio and under the
//! deterministic runtime.

use crate::common;

use std::cell::RefCell;
use std::rc::Rc;

use common::*;
use futures_util::StreamExt;
use grpc_compio::client::{Channel, ClientStream, Endpoint, Grpc as Client, GrpcService};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::service::CallType;
use grpc_compio::transport::Server;
use grpc_compio::{Request, Response, Status, rt};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Num, Num>;

/// One method of each kind.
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
            "/test.Svc/Sum" => {
                grpc.client_streaming(call, |req| async move {
                    let mut s: Streaming<Num> = req.into_inner();
                    let mut value = 0;
                    while let Some(n) = s.message().await? {
                        value += n.value;
                    }
                    Ok(Response::new(Num { value }))
                })
                .await
            }
            "/test.Svc/Count" => {
                grpc.server_streaming(call, |req| async move {
                    let n = req.into_inner().value;
                    let items: Vec<Result<Num, Status>> =
                        (0..n).map(|value| Ok(Num { value })).collect();
                    Ok(Response::new(futures_util::stream::iter(items)))
                })
                .await
            }
            "/test.Svc/Double" => {
                grpc.streaming(call, |req| async move {
                    let s: Streaming<Num> = req.into_inner();
                    Ok(Response::new(
                        s.map(|n| n.map(|n| Num { value: n.value * 2 })),
                    ))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

/// Each call's path and kind, in order.
type Seen = Rc<RefCell<Vec<(String, Option<CallType>)>>>;

/// A channel recording the path and the `CallType` of every call.
#[derive(Clone)]
struct Recording {
    inner: Channel,
    seen: Seen,
}

impl GrpcService for Recording {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let kind = request.extensions().get::<CallType>().copied();
        self.seen.borrow_mut().push((path.to_owned(), kind));
        self.inner.call(path, request, max_response_size).await
    }
}

#[test]
fn every_kind_of_call_carries_its_type() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
        let recording = Recording {
            inner: endpoint.connect_lazy(),
            seen: Rc::default(),
        };
        let c = Client::new(recording.clone());

        c.unary(
            Request::new(Num { value: 1 }),
            "/test.Svc/Echo",
            Codec::default(),
        )
        .await
        .unwrap();
        let input = futures_util::stream::iter((1..=3).map(|value| Num { value }));
        c.client_streaming(Request::new(input), "/test.Svc/Sum", Codec::default())
            .await
            .unwrap();
        let replies = c
            .server_streaming(
                Request::new(Num { value: 2 }),
                "/test.Svc/Count",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(replies.into_inner().count().await, 2);
        let input = futures_util::stream::iter((1..=2).map(|value| Num { value }));
        let replies = c
            .streaming(Request::new(input), "/test.Svc/Double", Codec::default())
            .await
            .unwrap();
        assert_eq!(replies.into_inner().count().await, 2);
        // A call opened on the service directly carries no kind.
        let stream = recording
            .call("/test.Svc/Echo", Request::new(()), usize::MAX)
            .await
            .unwrap();
        drop(stream);

        assert_eq!(
            *recording.seen.borrow(),
            [
                ("/test.Svc/Echo".to_owned(), Some(CallType::Unary)),
                ("/test.Svc/Sum".to_owned(), Some(CallType::ClientStreaming)),
                (
                    "/test.Svc/Count".to_owned(),
                    Some(CallType::ServerStreaming)
                ),
                ("/test.Svc/Double".to_owned(), Some(CallType::BidiStreaming)),
                ("/test.Svc/Echo".to_owned(), None),
            ]
        );
        recording.inner.close();
        server.shutdown().await;
    });
}
