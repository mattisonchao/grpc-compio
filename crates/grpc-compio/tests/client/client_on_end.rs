//! `CallHook::on_end`: a hook set by a wrapper around a channel sees
//! every call end exactly once, with the status the caller gets, or
//! `Cancelled` when the call is dropped. Runs on compio and on
//! compio-sim.

use crate::common;

use std::cell::RefCell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use common::*;
use grpc_compio::client::{Channel, ClientStream, Endpoint, Grpc as Client, GrpcService};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::service::CallHook;
use grpc_compio::{Code, Request, Response, Status, rt};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Num, Num>;

/// How each call ended, as each hook saw it.
type Ends = Rc<RefCell<Vec<(&'static str, Code)>>>;

struct Svc;

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            "/test.Svc/Echo" => {
                grpc.unary(
                    call,
                    |req| async move { Ok(Response::new(req.into_inner())) },
                )
                .await
            }
            "/test.Svc/Fail" => {
                grpc.unary(call, |_req| async {
                    Err::<Response<Num>, _>(Status::not_found("nothing"))
                })
                .await
            }
            "/test.Svc/Forever" => {
                grpc.server_streaming(call, |_req| async move {
                    let stream = futures_util::stream::unfold(0, |i| async move {
                        rt::sleep(Duration::from_millis(10)).await;
                        Some((Ok(Num { value: i }), i + 1))
                    });
                    Ok(Response::new(Box::pin(stream)))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

/// A channel recording how each call ended, twice over to check that
/// hooks chain.
#[derive(Clone)]
struct Recording {
    inner: Channel,
    ends: Ends,
}

impl GrpcService for Recording {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let stream = self.inner.call(path, request, max_response_size).await?;
        // Hooks end inner first: the last one attached sees the end first.
        for hook in ["second", "first"] {
            stream.hook(End(hook, self.ends.clone()));
        }
        Ok(stream)
    }
}

/// Records how its call ended.
struct End(&'static str, Ends);

impl CallHook for End {
    fn on_end(&self, status: &mut Status) {
        self.1.borrow_mut().push((self.0, status.code()));
    }
}

fn client(addr: SocketAddr) -> (Client<Recording>, Ends) {
    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
    let ends = Rc::default();
    let channel = Recording {
        inner: endpoint.connect_lazy(),
        ends: Rc::clone(&ends),
    };
    (Client::new(channel), ends)
}

fn take(ends: &RefCell<Vec<(&'static str, Code)>>) -> Vec<(&'static str, Code)> {
    std::mem::take(&mut ends.borrow_mut())
}

#[test]
fn every_end_is_seen_once() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let (c, ends) = client(server.addr);

        c.unary(
            Request::new(Num { value: 1 }),
            "/test.Svc/Echo",
            Codec::default(),
        )
        .await
        .unwrap();
        assert_eq!(take(&ends), [("first", Code::Ok), ("second", Code::Ok)]);

        let err = c
            .unary(
                Request::new(Num { value: 1 }),
                "/test.Svc/Fail",
                Codec::default(),
            )
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::NotFound);
        assert_eq!(
            take(&ends),
            [("first", Code::NotFound), ("second", Code::NotFound)]
        );

        let mut req = Request::new(Num { value: 0 });
        req.set_timeout(Duration::from_millis(30));
        // The deadline may end the call before its response head arrives
        // (a slow machine), or while the messages stream: either way it
        // ends once, with DEADLINE_EXCEEDED.
        let err = match c
            .server_streaming(req, "/test.Svc/Forever", Codec::default())
            .await
        {
            Err(status) => status,
            Ok(resp) => {
                let mut s = resp.into_inner();
                loop {
                    match s.message().await {
                        Ok(Some(_)) => continue,
                        Ok(None) => panic!("the stream ended"),
                        Err(status) => break status,
                    }
                }
            }
        };
        assert_eq!(err.code(), Code::DeadlineExceeded);
        assert_eq!(
            take(&ends),
            [
                ("first", Code::DeadlineExceeded),
                ("second", Code::DeadlineExceeded)
            ]
        );

        let resp = c
            .server_streaming(
                Request::new(Num { value: 0 }),
                "/test.Svc/Forever",
                Codec::default(),
            )
            .await
            .unwrap();
        let mut s = resp.into_inner();
        s.message().await.unwrap().unwrap();
        assert!(take(&ends).is_empty());
        drop(s);
        assert_eq!(
            take(&ends),
            [("first", Code::Cancelled), ("second", Code::Cancelled)]
        );

        c.inner().inner.close();
        server.shutdown().await;
    });
}
