//! The proto's `idempotency_level` in generated code: the client marks its
//! calls to safe methods idempotent (`Request::set_idempotent`), unless the
//! caller decided, and the server reports them (`Service::is_idempotent`).
//! Runs on compio and on compio-sim.

#[path = "../../../crates/grpc-compio/tests/common/mod.rs"]
mod common;

use std::cell::Cell;

use codegen_tests::Calc;
use codegen_tests::pb::Num;
use codegen_tests::pb::math_client::MathClient;
use codegen_tests::pb::math_server::MathServer;
use common::*;
use grpc_compio::client::Endpoint;
use grpc_compio::server::{Call, Server, Service};
use grpc_compio::service::{Layer, Layered, Next};
use grpc_compio::{Request, Status, rt};

thread_local! {
    /// Whether the last call the client's interceptor saw was idempotent.
    static SEEN: Cell<Option<bool>> = const { Cell::new(None) };
}

fn record(req: Request<()>) -> Result<Request<()>, Status> {
    SEEN.with(|seen| seen.set(Some(req.idempotent())));
    Ok(req)
}

#[test]
fn the_server_reports_the_safe_methods() {
    let server = MathServer::new(Calc::default());
    assert!(server.is_idempotent("/test.Math/Double"), "NO_SIDE_EFFECTS");
    assert!(server.is_idempotent("/test.Math/Count"), "IDEMPOTENT");
    assert!(!server.is_idempotent("/test.Math/Sum"), "no level");
    assert!(!server.is_idempotent("/test.Math/Echo"));
    assert!(!server.is_idempotent("/test.Math/Nope"));
    // By the method, under any name the server was added under.
    assert!(server.is_idempotent("/legacy.Calculator/Double"));
    assert!(!server.is_idempotent("/legacy.Calculator/Sum"));
}

/// A server wrapped in an interceptor or a layer still reports them.
#[test]
fn wrapped_servers_report_the_safe_methods() {
    let intercepted = MathServer::with_interceptor(Calc::default(), Ok);
    assert!(intercepted.is_idempotent("/test.Math/Double"));
    assert!(!intercepted.is_idempotent("/test.Math/Sum"));
    let layered = Layered::new(MathServer::new(Calc::default()), PassThrough);
    assert!(layered.is_idempotent("/test.Math/Count"));
    assert!(!layered.is_idempotent("/test.Math/Echo"));
}

/// A layer that only passes calls on.
struct PassThrough;

impl Layer for PassThrough {
    async fn call(&self, call: Call, next: Next<'_>) -> grpc_compio::Status {
        next.run(call).await
    }
}

#[test]
fn the_client_marks_calls_to_safe_methods() {
    rt::test(|| async {
        let server = start(MathServer::new(Calc::default()), Server::builder()).await;
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .connect_lazy();
        let client = MathClient::with_interceptor(channel.clone(), record);

        client.double(Num { value: 1 }).await.unwrap();
        assert_eq!(SEEN.with(Cell::get), Some(true), "Double");

        let mut count = client.count(Num { value: 2 }).await.unwrap().into_inner();
        while count.message().await.unwrap().is_some() {}
        assert_eq!(SEEN.with(Cell::get), Some(true), "Count");

        let sum = client.sum(futures_util::stream::iter([Num { value: 1 }]));
        sum.await.unwrap();
        assert_eq!(SEEN.with(Cell::get), Some(false), "Sum");

        // The caller's own choice stays.
        let mut req = Request::new(Num { value: 1 });
        req.set_idempotent(false);
        client.double(req).await.unwrap();
        assert_eq!(SEEN.with(Cell::get), Some(false), "set_idempotent(false)");

        channel.close();
        server.shutdown().await;
    });
}
