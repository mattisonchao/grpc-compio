//! A generated server, driven by a raw h2 client: unary, client streaming,
//! server streaming and bidirectional methods. Runs on compio and under the
//! deterministic runtime.

#[path = "../../../grpc-compio/tests/common/mod.rs"]
mod common;

use std::cell::Cell;
use std::rc::Rc;

use bytes::{BufMut, Bytes, BytesMut};
use codegen_tests::pb::Num;
use codegen_tests::pb::math_server::{Math, MathServer};
use common::*;
use futures_util::stream::{self, StreamExt};
use grpc_compio::codec::Streaming;
use grpc_compio::server::NamedService;
use grpc_compio::transport::Server;
use grpc_compio::{Code, Request, Response, Status, rt};

/// Counts the calls it serves in an `Rc<Cell>`: handlers need no `Send`.
#[derive(Default)]
struct Calc {
    calls: Rc<Cell<usize>>,
}

type NumStream = stream::LocalBoxStream<'static, Result<Num, Status>>;

impl Math for Calc {
    async fn double(&self, request: Request<Num>) -> Result<Response<Num>, Status> {
        self.calls.set(self.calls.get() + 1);
        let value = request.into_inner().value;
        if value < 0 {
            return Err(Status::invalid_argument("negative"));
        }
        Ok(Response::new(Num { value: value * 2 }))
    }

    async fn sum(&self, request: Request<Streaming<Num>>) -> Result<Response<Num>, Status> {
        self.calls.set(self.calls.get() + 1);
        let mut stream = request.into_inner();
        let mut value = 0;
        while let Some(n) = stream.message().await? {
            value += n.value;
        }
        Ok(Response::new(Num { value }))
    }

    type CountStream = NumStream;

    async fn count(&self, request: Request<Num>) -> Result<Response<NumStream>, Status> {
        self.calls.set(self.calls.get() + 1);
        let n = request.into_inner().value;
        Ok(Response::new(
            stream::iter((0..n).map(|value| Ok(Num { value }))).boxed_local(),
        ))
    }

    type EchoStream =
        futures_util::stream::Map<Streaming<Num>, fn(Result<Num, Status>) -> Result<Num, Status>>;

    async fn echo(
        &self,
        request: Request<Streaming<Num>>,
    ) -> Result<Response<Self::EchoStream>, Status> {
        self.calls.set(self.calls.get() + 1);
        let double: fn(Result<Num, Status>) -> Result<Num, Status> =
            |n| n.map(|n| Num { value: n.value * 2 });
        Ok(Response::new(request.into_inner().map(double)))
    }
}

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
        assert_eq!(a.code(), Code::OutOfRange);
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
