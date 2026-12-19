//! Interceptors on the server and the client: rejecting calls, adding
//! metadata and extensions, and async work. Runs on compio and under the
//! deterministic runtime.

use crate::common;

use std::cell::Cell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use common::*;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::metadata::MetadataValue;
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::service::{InterceptedService, Interceptor};
use grpc_compio::transport::Server;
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

/// The user an interceptor found, as an extension.
#[derive(Clone)]
struct User(&'static str);

/// Echoes the request, with its `x-user` metadata and `User` extension in
/// the response metadata, and counts the calls it handles.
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
                let header = req.metadata().get("x-user").cloned();
                let user = req.extensions().get::<User>().map(|u| u.0);
                let mut resp = Response::new(req.into_inner());
                if let Some(header) = header {
                    resp.metadata_mut().insert("x-user", header);
                }
                if let Some(user) = user {
                    resp.metadata_mut()
                        .insert("x-user-ext", MetadataValue::from_static(user));
                }
                Ok(resp)
            })
            .await
    }
}

fn client(addr: SocketAddr) -> Client<Channel> {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    Client::new(endpoint.connect_lazy())
}

async fn echo<T: grpc_compio::client::GrpcService>(
    c: &Client<T>,
    req: Request<Num>,
) -> Result<Response<Num>, Status> {
    c.unary(req, "/test.Echo/Say", Codec::default()).await
}

fn with_token(token: &'static str) -> Request<Num> {
    let mut req = Request::new(num(1));
    req.metadata_mut()
        .insert("authorization", MetadataValue::from_static(token));
    req
}

/// A tonic-style closure: checks the token, and names the user in the
/// metadata and the extensions.
fn auth(mut req: Request<()>) -> Result<Request<()>, Status> {
    match req.metadata().get("authorization") {
        Some(t) if t == "Bearer alice" => {
            req.metadata_mut()
                .insert("x-user", MetadataValue::from_static("alice"));
            req.extensions_mut().insert(User("alice"));
            Ok(req)
        }
        _ => Err(Status::unauthenticated("bad token")),
    }
}

#[test]
fn server_interceptor_rejects_without_calling_the_handler() {
    rt::test(|| async {
        let svc = Echo::default();
        let handled = svc.handled.clone();
        let server = start(InterceptedService::new(svc, auth), Server::builder()).await;
        let c = client(server.addr);
        let err = echo(&c, Request::new(num(1))).await.unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated);
        assert_eq!(err.message(), "bad token");
        let err = echo(&c, with_token("Bearer mallory")).await.unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated);
        assert_eq!(handled.get(), 0);
        let resp = echo(&c, with_token("Bearer alice")).await.unwrap();
        assert_eq!(resp.into_inner().value, 1);
        assert_eq!(handled.get(), 1);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn server_interceptor_metadata_and_extensions_reach_the_handler() {
    rt::test(|| async {
        let server = start(
            InterceptedService::new(Echo::default(), auth),
            Server::builder(),
        )
        .await;
        let c = client(server.addr);
        let resp = echo(&c, with_token("Bearer alice")).await.unwrap();
        assert_eq!(resp.metadata().get("x-user").unwrap(), "alice");
        assert_eq!(resp.metadata().get("x-user-ext").unwrap(), "alice");
        c.inner().close();
        server.shutdown().await;
    });
}

/// An async interceptor: waits, as a token lookup would, and counts its
/// calls.
#[derive(Default)]
struct SlowCheck {
    calls: Cell<usize>,
}

impl Interceptor for SlowCheck {
    async fn call(&self, mut req: Request<()>) -> Result<Request<()>, Status> {
        self.calls.set(self.calls.get() + 1);
        rt::sleep(Duration::from_millis(50)).await;
        if req.metadata().get("authorization").is_none() {
            return Err(Status::permission_denied("no token"));
        }
        req.metadata_mut()
            .insert("x-user", MetadataValue::from_static("checked"));
        Ok(req)
    }
}

#[test]
fn async_server_interceptor_waits() {
    rt::test(|| async {
        let server = start(
            InterceptedService::new(Echo::default(), SlowCheck::default()),
            Server::builder(),
        )
        .await;
        let c = client(server.addr);
        let begin = rt::now();
        let resp = echo(&c, with_token("anything")).await.unwrap();
        assert!(rt::now() - begin >= Duration::from_millis(50));
        assert_eq!(resp.metadata().get("x-user").unwrap(), "checked");
        let err = echo(&c, Request::new(num(1))).await.unwrap_err();
        assert_eq!(err.code(), Code::PermissionDenied);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn server_interceptor_is_cut_short_by_the_deadline() {
    rt::test(|| async {
        struct Stuck;
        impl Interceptor for Stuck {
            async fn call(&self, req: Request<()>) -> Result<Request<()>, Status> {
                rt::sleep(Duration::from_secs(3600)).await;
                Ok(req)
            }
        }
        let server = start(
            InterceptedService::new(Echo::default(), Stuck),
            Server::builder().timeout(Duration::from_millis(50)),
        )
        .await;
        let c = client(server.addr);
        let err = echo(&c, Request::new(num(1))).await.unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded);
        c.inner().close();
        server.shutdown().await;
    });
}

#[test]
fn client_interceptor_adds_metadata() {
    rt::test(|| async {
        let server = start(
            InterceptedService::new(Echo::default(), auth),
            Server::builder(),
        )
        .await;
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .connect_lazy();
        let sent = Rc::new(Cell::new(0));
        let counter = sent.clone();
        let c = Client::new(InterceptedService::new(
            channel,
            move |mut req: Request<()>| {
                counter.set(counter.get() + 1);
                req.metadata_mut()
                    .insert("authorization", MetadataValue::from_static("Bearer alice"));
                Ok(req)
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
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .connect_lazy();
        let c = Client::new(InterceptedService::new(channel.clone(), |_req| {
            Err(Status::failed_precondition("not logged in"))
        }));
        let err = echo(&c, Request::new(num(1))).await.unwrap_err();
        assert_eq!(err.code(), Code::FailedPrecondition);
        assert_eq!(err.message(), "not logged in");
        assert_eq!(handled.get(), 0);
        assert!(!channel.is_connected(), "nothing was sent");
        server.shutdown().await;
    });
}

#[test]
fn async_client_interceptor_waits() {
    rt::test(|| async {
        let server = start(Echo::default(), Server::builder()).await;
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .connect_lazy();
        let c = Client::new(InterceptedService::new(channel, SlowCheck::default()));
        let begin = rt::now();
        let resp = echo(&c, with_token("anything")).await.unwrap();
        assert!(rt::now() - begin >= Duration::from_millis(50));
        assert_eq!(resp.metadata().get("x-user").unwrap(), "checked");
        assert_eq!(c.inner().interceptor().calls.get(), 1);
        let err = echo(&c, Request::new(num(1))).await.unwrap_err();
        assert_eq!(err.code(), Code::PermissionDenied);
        c.inner().inner().close();
        server.shutdown().await;
    });
}
