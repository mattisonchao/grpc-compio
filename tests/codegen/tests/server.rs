//! A generated server, driven by a raw h2 client: unary, client streaming,
//! server streaming and bidirectional methods. Runs on compio and on
//! compio-sim.

#[path = "../../../crates/grpc-compio/tests/common/mod.rs"]
mod common;

use std::rc::Rc;

use bytes::{BufMut, Bytes, BytesMut};
use codegen_tests::Calc;
use codegen_tests::pb::Num;
use codegen_tests::pb::math_server::MathServer;
use common::*;

use grpc_compio::server::NamedService;
use grpc_compio::server::{Listener, ListenerOptions, Server, Service};
use grpc_compio::service::CallType;
use grpc_compio::{Code, rt};

fn num(value: i64) -> Num {
    Num { value }
}

fn many(values: impl IntoIterator<Item = i64>) -> Bytes {
    let mut out = BytesMut::new();
    for v in values {
        out.put(framed_msg(&num(v)));
    }
    out.freeze()
}

fn values(answer: &Answer) -> Vec<i64> {
    answer.decoded::<Num>().iter().map(|n| n.value).collect()
}

#[test]
fn service_name() {
    assert_eq!(<MathServer<Calc> as NamedService>::NAME, "test.Math");
}

#[test]
fn all_four_kinds_of_method() {
    rt::test(|| async {
        let calc = Calc::default();
        let calls = calc.calls.clone();
        let server = start(MathServer::new(calc), Server::builder()).await;
        let mut h2 = connect(server.addr).await;

        let a = call(&mut h2, request("/test.Math/Double", &[]), many([21])).await;
        assert_eq!(a.code(), Code::Ok);
        assert_eq!(values(&a), [42]);

        let a = call(&mut h2, request("/test.Math/Double", &[]), many([-1])).await;
        assert_eq!(a.code(), Code::InvalidArgument);
        assert_eq!(a.status().message(), "negative");

        let a = call(&mut h2, request("/test.Math/Sum", &[]), many(1..=10)).await;
        assert_eq!(a.code(), Code::Ok);
        assert_eq!(values(&a), [55]);

        let a = call(&mut h2, request("/test.Math/Count", &[]), many([4])).await;
        assert_eq!(a.code(), Code::Ok);
        assert_eq!(values(&a), [0, 1, 2, 3]);

        let a = call(&mut h2, request("/test.Math/Echo", &[]), many([1, 2, 3])).await;
        assert_eq!(a.code(), Code::Ok);
        assert_eq!(values(&a), [2, 4, 6]);

        assert_eq!(calls.get(), 5);
        drop(h2);
        server.shutdown().await;
    });
}

#[test]
fn unknown_method_is_unimplemented() {
    rt::test(|| async {
        let server = start(MathServer::new(Calc::default()), Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        let a = call(&mut h2, request("/test.Math/Nope", &[]), many([1])).await;
        assert_eq!(a.code(), Code::Unimplemented);
        drop(h2);
        server.shutdown().await;
    });
}

/// Added under a second name too (`add_service_named`), a generated server
/// answers every method there: the router chose it by the service, and it
/// matches the call by the method alone.
#[test]
fn a_second_name_answers_every_method() {
    rt::test(|| async {
        let calc = Calc::default();
        let calls = calc.calls.clone();
        let service = MathServer::new(calc);
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Trigger::default();
        let router = Server::builder()
            .add_service(service.clone())
            .add_service_named("legacy.Calculator", service);
        let serving = rt::spawn(
            router
                .listener(listener)
                .serve_with_shutdown(stop.clone().wait()),
        );
        let mut h2 = connect(addr).await;
        for name in ["test.Math", "legacy.Calculator"] {
            let path = |method: &str| format!("/{name}/{method}");
            let a = call(&mut h2, request(&path("Double"), &[]), many([21])).await;
            assert_eq!((a.code(), values(&a)), (Code::Ok, vec![42]), "{name}");
            let a = call(&mut h2, request(&path("Sum"), &[]), many(1..=10)).await;
            assert_eq!((a.code(), values(&a)), (Code::Ok, vec![55]), "{name}");
            let a = call(&mut h2, request(&path("Count"), &[]), many([3])).await;
            assert_eq!((a.code(), values(&a)), (Code::Ok, vec![0, 1, 2]), "{name}");
            let a = call(&mut h2, request(&path("Echo"), &[]), many([1, 2])).await;
            assert_eq!((a.code(), values(&a)), (Code::Ok, vec![2, 4]), "{name}");
            let a = call(&mut h2, request(&path("Nope"), &[]), many([1])).await;
            assert_eq!(a.code(), Code::Unimplemented, "{name}");
        }
        assert_eq!(calls.get(), 8);
        // A name it wasn't added under is still unknown.
        let a = call(&mut h2, request("/other.Math/Double", &[]), many([1])).await;
        assert_eq!(a.code(), Code::Unimplemented);
        drop(h2);
        stop.fire();
        serving.await.unwrap().unwrap();
    });
}

/// A generated server knows the kind of each method under any service
/// name: what a call observer sees.
#[test]
fn call_types_by_the_method_under_any_name() {
    let server = MathServer::new(Calc::default());
    for name in ["test.Math", "legacy.Calculator"] {
        let kind = |method: &str| server.call_type(&format!("/{name}/{method}"));
        assert_eq!(kind("Double"), Some(CallType::Unary), "{name}");
        assert_eq!(kind("Sum"), Some(CallType::ClientStreaming), "{name}");
        assert_eq!(kind("Count"), Some(CallType::ServerStreaming), "{name}");
        assert_eq!(kind("Echo"), Some(CallType::BidiStreaming), "{name}");
        assert_eq!(kind("Nope"), None, "{name}");
    }
}

#[test]
fn max_decoding_message_size_is_enforced() {
    rt::test(|| async {
        let service = MathServer::new(Calc::default()).max_decoding_message_size(1);
        let server = start(service, Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        // A Num of 1000 encodes to 3 bytes, over the limit.
        let a = call(&mut h2, request("/test.Math/Double", &[]), many([1000])).await;
        assert_eq!(a.code(), Code::ResourceExhausted);
        drop(h2);
        server.shutdown().await;
    });
}

#[test]
fn max_encoding_message_size_is_enforced() {
    rt::test(|| async {
        let service = MathServer::new(Calc::default()).max_encoding_message_size(1);
        let server = start(service, Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        let a = call(&mut h2, request("/test.Math/Double", &[]), many([1000])).await;
        assert_eq!(a.code(), Code::ResourceExhausted);
        drop(h2);
        server.shutdown().await;
    });
}

#[test]
fn from_rc_shares_the_service() {
    rt::test(|| async {
        let calc = Rc::new(Calc::default());
        let server = start(MathServer::from_rc(calc.clone()), Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        let a = call(&mut h2, request("/test.Math/Double", &[]), many([1])).await;
        assert_eq!(a.code(), Code::Ok);
        assert_eq!(calc.calls.get(), 1);
        drop(h2);
        server.shutdown().await;
    });
}

// --- use_rc_self -------------------------------------------------------------

use std::cell::Cell;

use codegen_tests::rcself;

/// `Math` generated with `use_rc_self`: `double` keeps its service in a task
/// that outlives the call.
#[derive(Default)]
struct Later {
    /// Set by the task `double` spawns, after the call has answered.
    done: Cell<i64>,
}

impl rcself::math_server::Math for Later {
    async fn double(
        self: Rc<Self>,
        request: grpc_compio::Request<rcself::Num>,
    ) -> Result<grpc_compio::Response<rcself::Num>, grpc_compio::Status> {
        let value = request.into_inner().value * 2;
        rt::spawn(async move { self.done.set(value) }).detach();
        Ok(grpc_compio::Response::new(rcself::Num { value }))
    }
}

#[test]
fn rc_self_handlers_keep_their_service_past_the_call() {
    rt::test(|| async {
        let later = Rc::new(Later::default());
        let service = rcself::math_server::MathServer::from_rc(later.clone());
        let server = start(service, Server::builder()).await;
        let mut h2 = connect(server.addr).await;
        let a = call(&mut h2, request("/test.Math/Double", &[]), many([21])).await;
        assert_eq!(a.code(), Code::Ok);
        assert_eq!(values(&a), [42]);
        rt::timeout(std::time::Duration::from_secs(5), async {
            while later.done.get() != 42 {
                rt::sleep(std::time::Duration::from_millis(1)).await;
            }
        })
        .await
        .expect("the spawned task ran with the service");
        // A method left to its default stub answers Unimplemented.
        let a = call(&mut h2, request("/test.Math/Sum", &[]), many([1])).await;
        assert_eq!(a.code(), Code::Unimplemented);
        drop(h2);
        server.shutdown().await;
    });
}
