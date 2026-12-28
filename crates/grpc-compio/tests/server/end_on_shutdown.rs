//! `EndOnShutdown`, the hidden hook the health service's `Watch` uses: a
//! streaming response marked with it ends with its status as soon as the
//! server's graceful shutdown starts, so the shutdown doesn't wait for it.
//! On compio.

use crate::common;

use std::time::Duration;

use common::*;
use futures_util::StreamExt;
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::__internal::EndOnShutdown;
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::{Code, Response, Status, rt};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

/// Answers each call with one message, then a stream that never ends,
/// marked to end `CANCELLED` on shutdown. Fires `started` once a stream
/// is under way.
struct Endless {
    started: Trigger,
}

impl NamedService for Endless {
    const NAME: &'static str = "test.Endless";
}

impl Service for Endless {
    async fn call(&self, call: Call) -> Status {
        let started = self.started.clone();
        Grpc::new(ProstCodec::<Num, Num>::default())
            .server_streaming(call, |_request| async move {
                started.fire();
                let first = futures_util::stream::iter([Ok(Num { value: 1 })]);
                let mut response = Response::new(first.chain(futures_util::stream::pending()));
                let ended = Status::cancelled("the server is going away");
                response.extensions_mut().insert(EndOnShutdown(ended));
                Ok(response)
            })
            .await
    }
}

/// A server with no grace, which would wait for the stream for good, ends
/// it as its shutdown starts and stops at once. The client gets the
/// message sent, then the marked status.
#[test]
fn a_marked_stream_ends_when_the_shutdown_starts() {
    rt::test(|| async {
        let started = Trigger::default();
        let service = Endless {
            started: started.clone(),
        };
        let server = start(service, Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        let answer = rt::spawn(async move {
            let req = request("/test.Endless/Count", &[]);
            call(&mut h2, req, framed_msg(&Num { value: 0 })).await
        });
        started.wait().await;

        server.stop.fire();
        rt::timeout(Duration::from_secs(5), server.serving)
            .await
            .expect("the shutdown doesn't wait for the stream")
            .unwrap()
            .unwrap();
        let answer = answer.await.unwrap();
        assert_eq!(answer.decoded::<Num>(), [Num { value: 1 }]);
        assert_eq!(answer.code(), Code::Cancelled);
        assert_eq!(answer.status().message(), "the server is going away");
    });
}
