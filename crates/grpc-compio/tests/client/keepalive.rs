//! Connection lifetime rules: idle and age limits on the server, and HTTP/2
//! keep-alive on both sides.

use crate::common;

use std::cell::Cell;
use std::rc::Rc;
use std::time::Duration;

use common::*;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::{Code, Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Num, Num>;

#[derive(Clone, Default)]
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
            // Sleeps for `value` milliseconds, then echoes.
            "/test.Svc/Sleep" => {
                grpc.unary(call, |req| async move {
                    let n = req.into_inner();
                    rt::sleep(Duration::from_millis(n.value as u64)).await;
                    Ok(Response::new(n))
                })
                .await
            }
            _ => Status::unimplemented(""),
        }
    }
}

/// Opens a raw h2 connection and reports when it ends.
async fn watched_connection(
    addr: std::net::SocketAddr,
) -> (h2::client::SendRequest<bytes::Bytes>, Rc<Cell<bool>>) {
    let io = rt::TcpStream::connect(addr).await.unwrap();
    let (send, conn) = h2::client::handshake(io).await.unwrap();
    let ended = Rc::new(Cell::new(false));
    let flag = ended.clone();
    rt::spawn(async move {
        let _ = conn.await;
        flag.set(true);
    })
    .detach();
    (send, ended)
}

async fn wait_until(flag: &Cell<bool>, limit: Duration) -> bool {
    let until = rt::now() + limit;
    while rt::now() < until {
        if flag.get() {
            return true;
        }
        rt::sleep(Duration::from_millis(10)).await;
    }
    flag.get()
}

#[test]
fn idle_connection_is_closed() {
    rt::test(|| async {
        let server = start(
            Svc,
            Server::builder().max_connection_idle(Duration::from_millis(100)),
        )
        .await;
        let (mut send, ended) = watched_connection(server.addr).await;
        let a = call(
            &mut send,
            request("/test.Svc/Echo", &[]),
            framed_msg(&Num { value: 1 }),
        )
        .await;
        assert_eq!(a.code(), Code::Ok);
        assert!(
            wait_until(&ended, Duration::from_secs(2)).await,
            "GOAWAY after idling"
        );
        server.shutdown().await;
    });
}

#[test]
fn busy_connection_is_not_idle() {
    rt::test(|| async {
        let server = start(
            Svc,
            Server::builder().max_connection_idle(Duration::from_millis(100)),
        )
        .await;
        let (mut send, ended) = watched_connection(server.addr).await;
        // A call open for 400 ms keeps the connection busy past the limit.
        let a = call(
            &mut send,
            request("/test.Svc/Sleep", &[]),
            framed_msg(&Num { value: 400 }),
        )
        .await;
        assert_eq!(a.code(), Code::Ok);
        assert!(!ended.get(), "not idle while a call is open");
        drop(send);
        server.shutdown().await;
    });
}

#[test]
fn old_connection_drains_then_closes_after_grace() {
    rt::test(|| async {
        let server = start(
            Svc,
            Server::builder()
                .max_connection_age(Duration::from_millis(100))
                .max_connection_age_grace(Duration::from_millis(300)),
        )
        .await;
        let (mut send, ended) = watched_connection(server.addr).await;
        // A short call that spans the age limit finishes within the grace.
        let a = call(
            &mut send,
            request("/test.Svc/Sleep", &[]),
            framed_msg(&Num { value: 150 }),
        )
        .await;
        assert_eq!(a.code(), Code::Ok);
        assert!(wait_until(&ended, Duration::from_secs(2)).await);
        // A call longer than the grace is cut off with the connection.
        let (send2, _ended2) = watched_connection(server.addr).await;
        let mut ready = send2.ready().await.unwrap();
        let (response, mut body) = ready
            .send_request(request("/test.Svc/Sleep", &[]), false)
            .unwrap();
        body.send_data(framed_msg(&Num { value: 10_000 }), true)
            .unwrap();
        let answer = rt::timeout(Duration::from_secs(5), response).await;
        assert!(
            matches!(answer, Ok(Err(_))),
            "the call fails when the grace runs out"
        );
        server.shutdown().await;
    });
}

#[test]
fn client_reconnects_after_server_drains() {
    rt::test(|| async {
        let server = start(
            Svc,
            Server::builder().max_connection_age(Duration::from_millis(50)),
        )
        .await;
        let endpoint = Endpoint::from_shared(format!("http://{}", server.addr)).unwrap();
        let client = Client::new(endpoint.connect_lazy());
        for i in 0..10 {
            let r = client
                .unary(
                    Request::new(Num { value: i }),
                    "/test.Svc/Echo",
                    Codec::default(),
                )
                .await;
            assert_eq!(r.unwrap().into_inner().value, i);
            rt::sleep(Duration::from_millis(40)).await;
        }
        client.inner().close();
        server.shutdown().await;
    });
}
