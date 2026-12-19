//! A handler that panics: the call ends UNKNOWN ("Unexpected error in RPC
//! handling", as gRPC C++ answers an exception), and the server goes on
//! serving, or with `HandlerPanics::Propagate` its `serve` ends with the
//! panic. Runs on compio and under the deterministic runtime.

use crate::common;

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::time::Duration;

use common::*;
use futures_util::FutureExt;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::{HandlerPanics, Listener, ListenerOptions, Server};
use grpc_compio::{Code, Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    #[prost(string, tag = "1")]
    text: String,
}

type Codec = ProstCodec<Msg, Msg>;

/// `Panic` panics in the handler; `Ok` answers.
struct Svc;

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let panics = call.method().ends_with("/Panic");
        Grpc::new(Codec::default())
            .unary(call, move |_req: Request<Msg>| async move {
                if panics {
                    panic!("the handler panicked");
                }
                Ok(Response::new(Msg { text: "ok".into() }))
            })
            .await
    }
}

/// Panics in `call` itself, before there is a future to poll.
struct PanicsEarly;

impl NamedService for PanicsEarly {
    const NAME: &'static str = "test.Early";
}

impl Service for PanicsEarly {
    #[allow(unreachable_code, clippy::diverging_sub_expression)]
    fn call<'a>(&'a self, _call: Call) -> impl Future<Output = Status> + 'a {
        panic!("call panicked before its future");
        std::future::ready(Status::ok(""))
    }
}

fn client(addr: std::net::SocketAddr) -> Client<Channel> {
    Client::new(
        Endpoint::from_shared(format!("http://{addr}"))
            .unwrap()
            .connect_lazy(),
    )
}

async fn unary(client: &Client<Channel>, path: &str) -> Result<String, Status> {
    rt::timeout(
        Duration::from_secs(5),
        client.unary(Request::new(Msg::default()), path, Codec::default()),
    )
    .await
    .expect("an answer in time")
    .map(|r| r.into_inner().text)
}

#[test]
fn a_panicking_handler_answers_unknown_and_the_server_goes_on() {
    rt::test(|| async {
        let router = Server::builder().add_service(Svc).add_service(PanicsEarly);
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Trigger::default();
        let serving = rt::spawn(router.serve_with_listener(listener, stop.clone().wait()));
        let client = client(addr);

        let status = unary(&client, "/test.Svc/Panic").await.unwrap_err();
        assert_eq!(status.code(), Code::Unknown, "{status:?}");
        assert_eq!(status.message(), "Unexpected error in RPC handling");
        // The same connection and core go on serving.
        assert_eq!(unary(&client, "/test.Svc/Ok").await.unwrap(), "ok");
        let early = unary(&client, "/test.Early/M").await.unwrap_err();
        assert_eq!(early.code(), Code::Unknown, "{early:?}");
        assert_eq!(unary(&client, "/test.Svc/Ok").await.unwrap(), "ok");

        stop.fire();
        rt::timeout(Duration::from_secs(5), serving)
            .await
            .expect("serving ends on the signal")
            .unwrap()
            .unwrap();
    });
}

#[test]
fn with_propagate_the_call_ends_unknown_then_serve_panics() {
    rt::test(|| async {
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let serve = Server::builder()
            .handler_panics(HandlerPanics::Propagate)
            .add_service(Svc)
            .serve_with_listener(listener, std::future::pending());
        let caller = rt::spawn(async move {
            let client = client(addr);
            // A call that doesn't panic is served as usual first.
            assert_eq!(unary(&client, "/test.Svc/Ok").await.unwrap(), "ok");
            unary(&client, "/test.Svc/Panic").await
        });
        let ended = rt::timeout(
            Duration::from_secs(5),
            AssertUnwindSafe(serve).catch_unwind(),
        )
        .await
        .expect("serve ends with the panic");
        let payload = ended.expect_err("serve panics");
        assert_eq!(
            payload.downcast_ref::<&str>().copied(),
            Some("the handler panicked")
        );
        let status = caller.await.unwrap().unwrap_err();
        assert_eq!(status.code(), Code::Unknown, "{status:?}");
        assert_eq!(status.message(), "Unexpected error in RPC handling");
    });
}
