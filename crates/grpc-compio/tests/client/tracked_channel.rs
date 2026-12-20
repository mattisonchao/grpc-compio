//! A channel whose calls channelz counts: calls that succeed, calls that
//! fail after opening, and calls that fail to open.

use crate::common;

use common::*;
use grpc_compio::channelz::{Channelz, TrackedChannel};
use grpc_compio::client::{ClientStream, Endpoint, Grpc as Client, GrpcService};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::{Code, Request, Response, Status, rt};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Num, Num>;

/// Echoes `Echo`; every other method is unimplemented.
struct Svc;

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        if call.path() != "/test.Svc/Echo" {
            return Status::unimplemented("no such method");
        }
        Grpc::new(Codec::default())
            .unary(
                call,
                |req| async move { Ok(Response::new(req.into_inner())) },
            )
            .await
    }
}

/// A service whose calls never open.
#[derive(Clone, Debug)]
struct Refusing;

impl GrpcService for Refusing {
    async fn call(&self, _: &str, _: Request<()>, _: usize) -> Result<ClientStream, Status> {
        Err(Status::unavailable("refused"))
    }
}

/// A tracked channel counts a call that succeeds and one that fails after
/// opening.
#[test]
fn a_tracked_channel_counts_its_calls() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let channelz = Channelz::new();
        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
        let tracked = channelz.track("echo", endpoint.connect_lazy());
        let id = tracked.node().id();
        let client = Client::new(tracked);
        let ok = client
            .unary(
                Request::new(Num { value: 1 }),
                "/test.Svc/Echo",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(ok.into_inner().value, 1);
        let err = client
            .unary(
                Request::new(Num { value: 1 }),
                "/test.Svc/Nope",
                Codec::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unimplemented);

        let info = channelz.channel_info(id).await.unwrap();
        assert_eq!(info.target, "echo");
        assert_eq!(
            (info.calls.started, info.calls.succeeded, info.calls.failed),
            (2, 1, 1)
        );
        server.shutdown().await;
    });
}

/// A call that fails to open counts as failed, and the wrapper shows what
/// it wraps.
#[test]
fn a_call_that_fails_to_open_counts_as_failed() {
    rt::test(|| async {
        let channelz = Channelz::new();
        let tracked = TrackedChannel::new(channelz.channel("refusing"), Refusing);
        assert!(format!("{tracked:?}").starts_with("TrackedChannel { inner: Refusing"));
        assert!(matches!(tracked.inner(), Refusing));
        let err = tracked
            .call("/test.Svc/Echo", Request::new(()), 1024)
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        let info = channelz.channel_info(tracked.node().id()).await.unwrap();
        assert_eq!((info.calls.started, info.calls.failed), (1, 1));
    });
}
