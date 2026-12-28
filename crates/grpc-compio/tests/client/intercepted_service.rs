//! A channel, or any other `GrpcService`, behind a client interceptor
//! (`InterceptedService`, a generated client's `with_interceptor`): adding
//! metadata, failing calls without sending them, async work, opening a call
//! again, hooks, panics, and its place around the channel's own interceptors.

use crate::common;

use std::cell::{Cell, RefCell};
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use common::*;
use grpc_compio::client::{Channel, ClientStream, Endpoint, Grpc as Client, GrpcService};
use grpc_compio::codec::ProstCodec;
use grpc_compio::metadata::MetadataValue;
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::service::{
    CallHook, CallInfo, CallObserver, CallSpan, ClientInterceptor, ClientNext, InterceptedService,
};
use grpc_compio::{Code, Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

fn num(value: i64) -> Num {
    Num { value }
}

type Codec = ProstCodec<Num, Num>;

/// Echoes the request, with its `x-user` metadata in the response's, and
/// counts the calls it handles.
#[derive(Clone, Default)]
struct Echo {
    handled: Rc<Cell<usize>>,
}

impl NamedService for Echo {
    const NAME: &'static str = "test.Echo";
}

impl Service for Echo {
    async fn call(&self, call: Call) -> Status {
        self.handled.set(self.handled.get() + 1);
        Grpc::new(Codec::default())
            .unary(call, |req| async move {
                let user = req.metadata().get("x-user").cloned();
                let mut resp = Response::new(req.into_inner());
                if let Some(user) = user {
                    resp.metadata_mut().insert("x-user", user);
                }
                Ok(resp)
            })
            .await
    }
}

fn channel(addr: SocketAddr) -> Channel {
    Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .connect_lazy()
}

async fn echo<T: GrpcService>(c: &Client<T>, req: Request<Num>) -> Result<Response<Num>, Status> {
    c.unary(req, "/test.Echo/Say", Codec::default()).await
}

#[test]
fn client_interceptor_adds_metadata() {
    rt::test(|| async {
        let server = start(Echo::default(), Server::builder()).await;
        let sent = Rc::new(Cell::new(0));
        let counter = sent.clone();
        let c = Client::new(InterceptedService::new(
            channel(server.addr),
            async move |path: &str, request: &mut Request<()>| {
                assert_eq!(path, "/test.Echo/Say");
                counter.set(counter.get() + 1);
                request
                    .metadata_mut()
                    .insert("x-user", MetadataValue::from_static("alice"));
                Ok(())
            },
        ));
        let resp = echo(&c, Request::new(num(3))).await.unwrap();
        assert_eq!(resp.metadata().get("x-user").unwrap(), "alice");
        assert_eq!(resp.into_inner().value, 3);
        // Clones share the interceptor.
        let c2 = c.clone();
        echo(&c2, Request::new(num(4))).await.unwrap();
        assert_eq!(sent.get(), 2);
        c.inner().inner().close();
        server.shutdown().await;
    });
}

#[test]
fn client_interceptor_rejects_locally() {
    rt::test(|| async {
        let svc = Echo::default();
        let handled = svc.handled.clone();
        let server = start(svc, Server::builder()).await;
        let channel = channel(server.addr);
        let c = Client::new(InterceptedService::new(
            channel.clone(),
            async |_: &str, _: &mut Request<()>| Err(Status::failed_precondition("not logged in")),
        ));
        let err = echo(&c, Request::new(num(1))).await.unwrap_err();
        assert_eq!(err.code(), Code::FailedPrecondition);
        assert_eq!(err.message(), "not logged in");
        assert_eq!(handled.get(), 0);
        assert!(!channel.is_connected(), "nothing was sent");
        server.shutdown().await;
    });
}

/// Waits, as a token lookup would, and counts its calls.
#[derive(Default)]
struct SlowCheck {
    calls: Cell<usize>,
}

impl ClientInterceptor for SlowCheck {
    async fn call(
        &self,
        path: &str,
        mut request: Request<()>,
        next: ClientNext<'_>,
    ) -> Result<ClientStream, Status> {
        self.calls.set(self.calls.get() + 1);
        rt::sleep(Duration::from_millis(50)).await;
        if request.metadata().get("authorization").is_none() {
            return Err(Status::permission_denied("no token"));
        }
        request
            .metadata_mut()
            .insert("x-user", MetadataValue::from_static("checked"));
        next.run(path, request).await
    }
}

#[test]
fn async_client_interceptor_waits() {
    rt::test(|| async {
        let server = start(Echo::default(), Server::builder()).await;
        let c = Client::new(InterceptedService::new(
            channel(server.addr),
            SlowCheck::default(),
        ));
        let begin = rt::now();
        let mut request = Request::new(num(1));
        request
            .metadata_mut()
            .insert("authorization", MetadataValue::from_static("anything"));
        let resp = echo(&c, request).await.unwrap();
        assert!(rt::now() - begin >= Duration::from_millis(50));
        assert_eq!(resp.metadata().get("x-user").unwrap(), "checked");
        assert_eq!(c.inner().interceptor().calls.get(), 1);
        let err = echo(&c, Request::new(num(1))).await.unwrap_err();
        assert_eq!(err.code(), Code::PermissionDenied);
        c.inner().inner().close();
        server.shutdown().await;
    });
}

/// A `GrpcService` that isn't a channel: its first openings fail
/// `Unavailable`, the rest open on a channel.
#[derive(Clone)]
struct Flaky {
    failures: Rc<Cell<u32>>,
    channel: Channel,
}

impl GrpcService for Flaky {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        if let Some(left) = self.failures.get().checked_sub(1) {
            self.failures.set(left);
            return Err(Status::unavailable("flaky"));
        }
        self.channel.call(path, request, max_response_size).await
    }
}

/// Opens a call again while its opening fails `Unavailable`, and records how
/// it ended.
struct Retry {
    openings: Rc<Cell<u32>>,
    ends: Rc<RefCell<Vec<Code>>>,
}

struct End(Rc<RefCell<Vec<Code>>>);

impl CallHook for End {
    fn on_end(&self, status: &mut Status) {
        self.0.borrow_mut().push(status.code());
    }
}

impl ClientInterceptor for Retry {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        next: ClientNext<'_>,
    ) -> Result<ClientStream, Status> {
        let (metadata, extensions, ()) = request.into_parts();
        loop {
            self.openings.set(self.openings.get() + 1);
            let request = Request::from_parts(metadata.clone(), extensions.clone(), ());
            match next.run(path, request).await {
                Err(status) if status.code() == Code::Unavailable => {}
                opened => {
                    let stream = opened?;
                    stream.hook(End(self.ends.clone()));
                    return Ok(stream);
                }
            }
        }
    }
}

/// Around any `GrpcService`, an interceptor can do what it can on a channel:
/// open the call again, and follow it to its end with a hook.
#[test]
fn an_interceptor_around_any_grpc_service_retries_and_hooks() {
    rt::test(|| async {
        let server = start(Echo::default(), Server::builder()).await;
        let flaky = Flaky {
            failures: Rc::new(Cell::new(2)),
            channel: channel(server.addr),
        };
        let (openings, ends) = (Rc::new(Cell::new(0)), Rc::default());
        let retry = Retry {
            openings: openings.clone(),
            ends: Rc::clone(&ends),
        };
        let c = Client::new(InterceptedService::new(flaky, retry));
        let resp = echo(&c, Request::new(num(7))).await.unwrap();
        assert_eq!(resp.into_inner().value, 7);
        assert_eq!(openings.get(), 3, "two failures, then the call");
        assert_eq!(*ends.borrow(), [Code::Ok]);
        c.inner().inner().channel.close();
        server.shutdown().await;
    });
}

/// Panics on the calls to `/test.Echo/Early` while it makes its future, on
/// those to `/test.Echo/Late` while it runs.
struct Panics;

impl ClientInterceptor for Panics {
    fn call<'a>(
        &'a self,
        path: &'a str,
        request: Request<()>,
        next: ClientNext<'a>,
    ) -> impl Future<Output = Result<ClientStream, Status>> + 'a {
        assert!(path != "/test.Echo/Early", "panicked early");
        async move {
            assert!(path != "/test.Echo/Late", "panicked late");
            next.run(path, request).await
        }
    }
}

/// A panic around a channel fails its call `Unknown`, as one in the
/// channel's own interceptors does, and not the caller's task.
#[test]
fn a_panic_around_a_channel_fails_only_that_call() {
    rt::test(|| async {
        let server = start(Echo::default(), Server::builder()).await;
        let c = Client::new(InterceptedService::new(channel(server.addr), Panics));
        for path in ["/test.Echo/Early", "/test.Echo/Late"] {
            let err = c
                .unary(Request::new(num(1)), path, Codec::default())
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::Unknown, "{path}: {err:?}");
            assert_eq!(err.message(), "Unexpected error in RPC handling", "{path}");
        }
        assert_eq!(
            echo(&c, Request::new(num(5)))
                .await
                .unwrap()
                .into_inner()
                .value,
            5
        );
        c.inner().inner().close();
        server.shutdown().await;
    });
}

type Log = Rc<RefCell<Vec<&'static str>>>;

/// Logs each call it passes on.
fn mark(name: &'static str, log: &Log) -> impl ClientInterceptor + use<> {
    let log = log.clone();
    async move |_: &str, _: &mut Request<()>| {
        log.borrow_mut().push(name);
        Ok(())
    }
}

/// Logs the calls it sees start.
struct Starts(Log);

impl CallObserver for Starts {
    type Span = Ignores;
    fn on_start(&self, _: &CallInfo<'_>) -> Ignores {
        self.0.borrow_mut().push("observer");
        Ignores
    }
}

struct Ignores;

impl CallSpan for Ignores {
    fn on_end(self, _: &Status, _: Duration) {}
}

/// A wrapped channel stays whole: the outer wrapper runs first, then the
/// inner one, then the channel's observers and its own interceptors.
#[test]
fn wrappers_run_before_what_the_channel_has() {
    rt::test(|| async {
        let server = start(Echo::default(), Server::builder()).await;
        let log = Log::default();
        let channel = channel(server.addr)
            .interceptor(mark("channel", &log))
            .observer(Starts(log.clone()));
        let inner = InterceptedService::new(channel.clone(), mark("inner", &log));
        let c = Client::new(InterceptedService::new(inner, mark("outer", &log)));
        echo(&c, Request::new(num(1))).await.unwrap();
        assert_eq!(*log.borrow(), ["outer", "inner", "observer", "channel"]);
        channel.close();
        server.shutdown().await;
    });
}
