//! A generated server, driven by a raw h2 client: unary, client streaming,
//! server streaming and bidirectional methods. Runs on compio and under the
//! deterministic runtime.

#[path = "../../../crates/grpc-compio/tests/common/mod.rs"]
mod common;

use std::rc::Rc;

use bytes::{BufMut, Bytes, BytesMut};
use codegen_tests::Calc;
use codegen_tests::pb::Num;
use codegen_tests::pb::math_server::MathServer;
use common::*;

use grpc_compio::server::NamedService;
use grpc_compio::transport::Server;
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
