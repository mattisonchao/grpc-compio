//! The `shielded()` option of a generated server (`Service::is_shielded`):
//! clones and interceptors keep it, a handler runs on past its deadline and
//! learns of it from `Request::caller_gone`, and a server-streaming handler
//! whose caller is gone ends as its sends fail. On compio.

#[path = "../../../crates/grpc-compio/tests/common/mod.rs"]
mod common;

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

use codegen_tests::Calc;
use codegen_tests::pb::Num;
use codegen_tests::pb::math_client::MathClient;
use codegen_tests::pb::math_server::{Math, MathServer};
use common::*;
use futures_util::stream::{self, LocalBoxStream, StreamExt};
use grpc_compio::client::Endpoint;
use grpc_compio::codec::Streaming;
use grpc_compio::server::{Call, Server, Service};
use grpc_compio::service::{InterceptedService, Interceptor, Next};
use grpc_compio::{Code, Request, Response, Status, rt};

#[test]
fn the_option_is_off_by_default_and_interceptors_keep_it() {
    assert!(!MathServer::new(Calc::default()).is_shielded());
    let shielded = MathServer::new(Calc::default()).shielded();
    assert!(shielded.is_shielded());
    assert!(shielded.clone().is_shielded());
    // Behind an interceptor, a type or an async closure.
    let by_type = InterceptedService::new(shielded.clone(), PassThrough);
    assert!(by_type.is_shielded());
    let by_closure = InterceptedService::new(shielded, async |_: &mut Call| Ok(()));
    assert!(by_closure.is_shielded());
    let unshielded = MathServer::with_interceptor(Calc::default(), PassThrough);
    assert!(!unshielded.is_shielded());
}

/// An interceptor that only passes calls on.
struct PassThrough;

impl Interceptor for PassThrough {
    async fn call(&self, call: Call, next: Next<'_>) -> Status {
        next.run(call).await
    }
}

/// Sets its cell when dropped.
struct Dropped(Rc<Cell<bool>>);

impl Drop for Dropped {
    fn drop(&mut self) {
        self.0.set(true);
    }
}

/// `Double` waits for its caller to go, then notes whether its token fired
/// and answers; `Count` sends a number every 10 ms for ever.
#[derive(Default)]
struct Patient {
    /// `Double` found a token and saw it fire.
    saw: Rc<RefCell<Option<bool>>>,
    /// `Count`'s stream was dropped: its handler ended.
    counted: Rc<Cell<bool>>,
}

impl Math for Patient {
    async fn double(&self, request: Request<Num>) -> Result<Response<Num>, Status> {
        let caller = request.caller_gone().expect("a shielded call has a token");
        caller.gone().await;
        *self.saw.borrow_mut() = Some(caller.is_gone());
        Ok(Response::new(request.into_inner()))
    }

    async fn sum(&self, _request: Request<Streaming<Num>>) -> Result<Response<Num>, Status> {
        Err(Status::unimplemented(""))
    }

    type CountStream = LocalBoxStream<'static, Result<Num, Status>>;

    async fn count(&self, _request: Request<Num>) -> Result<Response<Self::CountStream>, Status> {
        let dropped = Dropped(self.counted.clone());
        let numbers = stream::unfold((0, dropped), |(value, dropped)| async move {
            rt::sleep(Duration::from_millis(10)).await;
            Some((Ok(Num { value }), (value + 1, dropped)))
        });
        Ok(Response::new(numbers.boxed_local()))
    }

    type EchoStream = LocalBoxStream<'static, Result<Num, Status>>;

    async fn echo(
        &self,
        _request: Request<Streaming<Num>>,
    ) -> Result<Response<Self::EchoStream>, Status> {
        Err(Status::unimplemented(""))
    }
}

#[test]
fn a_shielded_handler_runs_on_past_its_deadline_and_hears_of_it() {
    rt::test(|| async {
        let patient = Patient::default();
        let (saw, counted) = (patient.saw.clone(), patient.counted.clone());
        let server = start(MathServer::new(patient).shielded(), Server::builder()).await;
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .connect_lazy();
        let client = MathClient::new(channel.clone());

        let mut request = Request::new(Num { value: 1 });
        request.set_timeout(Duration::from_millis(200));
        let err = client.double(request).await.unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        for _ in 0..500 {
            if saw.borrow().is_some() {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(*saw.borrow(), Some(true), "the handler ran on and heard");

        // A stream that never ends ends with its caller: its sends fail.
        let mut request = Request::new(Num { value: 0 });
        request.set_timeout(Duration::from_millis(200));
        let mut numbers = client.count(request).await.unwrap().into_inner();
        let err = loop {
            match numbers.message().await {
                Ok(Some(_)) => {}
                Ok(None) => panic!("the stream ended OK"),
                Err(err) => break err,
            }
        };
        assert_eq!(err.code(), Code::DeadlineExceeded);
        for _ in 0..500 {
            if counted.get() {
                break;
            }
            rt::sleep(Duration::from_millis(10)).await;
        }
        assert!(counted.get(), "the handler ended as its send failed");

        channel.close();
        server.shutdown().await;
    });
}
