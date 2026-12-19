//! A call observer on a generated server: generated services report each
//! method's call type. Runs on compio and under the deterministic runtime.

#[path = "../../../crates/grpc-compio/tests/common/mod.rs"]
mod common;

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use codegen_tests::Calc;
use codegen_tests::pb::Num;
use codegen_tests::pb::math_client::MathClient;
use codegen_tests::pb::math_server::MathServer;
use common::*;
use futures_util::stream;
use grpc_compio::client::Endpoint;
use grpc_compio::server::Service;
use grpc_compio::service::{CallInfo, CallObserver, CallSpan, CallType};
use grpc_compio::transport::Server;
use grpc_compio::{Code, Status, rt};

type Log = Rc<RefCell<Vec<(String, Option<CallType>, Option<Code>)>>>;

#[derive(Clone, Default)]
struct Recorder(Log);

struct Span(Log, usize);

impl CallObserver for Recorder {
    type Span = Span;

    fn on_start(&self, call: &CallInfo<'_>) -> Span {
        let mut log = self.0.borrow_mut();
        log.push((call.method().to_owned(), call.call_type(), None));
        Span(self.0.clone(), log.len() - 1)
    }
}

impl CallSpan for Span {
    fn on_end(self, status: &Status, _elapsed: Duration) {
        let mut log = self.0.borrow_mut();
        assert!(log[self.1].2.is_none(), "ends once");
        log[self.1].2 = Some(status.code());
    }
}

#[test]
fn generated_call_types() {
    let server = MathServer::new(Calc::default());
    assert_eq!(server.call_type("/test.Math/Double"), Some(CallType::Unary));
    assert_eq!(
        server.call_type("/test.Math/Sum"),
        Some(CallType::ClientStreaming)
    );
    assert_eq!(
        server.call_type("/test.Math/Count"),
        Some(CallType::ServerStreaming)
    );
    assert_eq!(
        server.call_type("/test.Math/Echo"),
        Some(CallType::BidiStreaming)
    );
    assert_eq!(server.call_type("/test.Math/Nope"), None);
}

#[test]
fn observer_sees_generated_call_types() {
    rt::test(|| async {
        let recorder = Recorder::default();
        let server = start(
            MathServer::new(Calc::default()),
            Server::builder().observer(recorder.clone()),
        )
        .await;
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .connect_lazy();
        let client = MathClient::new(channel.clone());
        client.double(Num { value: 1 }).await.unwrap();
        let err = client.double(Num { value: -1 }).await.unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
        client
            .sum(stream::iter([1, 2].map(|value| Num { value })))
            .await
            .unwrap();
        channel.close();
        server.shutdown().await;
        let log = recorder.0.borrow().clone();
        assert_eq!(
            log,
            [
                (
                    "/test.Math/Double".to_owned(),
                    Some(CallType::Unary),
                    Some(Code::Ok)
                ),
                (
                    "/test.Math/Double".to_owned(),
                    Some(CallType::Unary),
                    Some(Code::InvalidArgument)
                ),
                (
                    "/test.Math/Sum".to_owned(),
                    Some(CallType::ClientStreaming),
                    Some(Code::Ok)
                ),
            ]
        );
    });
}
