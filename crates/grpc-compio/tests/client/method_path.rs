//! A method path without its leading '/' ("no slash", "a.B/C"), or one a
//! request can't carry, names no method any server serves. The call fails `UNIMPLEMENTED`, as it does
//! for grpc-go's and gRPC C++'s callers (which send such a path as given,
//! and get the server's `UNIMPLEMENTED`), and at once: never `UNAVAILABLE`,
//! which would have the caller retry a call that can't work, whether the
//! server is up or not. Runs on compio and under the deterministic runtime.

use crate::common;

use common::*;
use grpc_compio::client::{Endpoint, Grpc as Client, GrpcService};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::{Listener, ListenerOptions, Server};
use grpc_compio::{Code, Request, Response, Status, rt};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Num, Num>;

struct Svc;

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        Grpc::new(Codec::default())
            .unary(
                call,
                |req| async move { Ok(Response::new(req.into_inner())) },
            )
            .await
    }
}

const PATHS: [&str; 4] = ["no slash", "a.B/C", "test.Svc/Echo", "/x y/z"];

fn assert_malformed(path: &str, status: &Status) {
    assert_eq!(status.code(), Code::Unimplemented, "{path:?}: {status:?}");
    assert!(
        status.message().contains("malformed method name"),
        "{path:?}: {status:?}"
    );
}

#[test]
fn a_path_without_a_slash_is_unimplemented() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .connect_lazy();
        for path in PATHS {
            let status = channel
                .call(path, Request::new(()), usize::MAX)
                .await
                .unwrap_err();
            assert_malformed(path, &status);
            let status = Client::new(channel.clone())
                .unary(Request::new(Num { value: 1 }), path, Codec::default())
                .await
                .unwrap_err();
            assert_malformed(path, &status);
        }
        // The same method, well formed, works.
        let reply = Client::new(channel.clone())
            .unary(
                Request::new(Num { value: 7 }),
                "/test.Svc/Echo",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(reply.into_inner().value, 7);
        channel.close();
        server.shutdown().await;
    });
}

#[test]
fn a_path_without_a_slash_is_unimplemented_with_no_server() {
    rt::test(|| async {
        // A port nobody listens on.
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let channel = Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy();
        for path in PATHS {
            let status = channel
                .call(path, Request::new(()), usize::MAX)
                .await
                .unwrap_err();
            assert_malformed(path, &status);
        }
        // A well-formed path still finds no server.
        let status = channel
            .call("/test.Svc/Echo", Request::new(()), usize::MAX)
            .await
            .unwrap_err();
        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
    });
}
