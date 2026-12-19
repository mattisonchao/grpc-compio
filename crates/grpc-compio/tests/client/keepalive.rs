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
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::Server;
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
        match call.method() {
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

/// Keep-alive needs a peer that stops answering, which only the simulated
/// network can arrange (a partition).
#[cfg(grpc_compio_sim)]
mod sim_only {
    use super::*;
    use grpc_compio::rt::sim;
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    const SERVER: IpAddr = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
    const CLIENT: IpAddr = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2));

    async fn server_on_host(builder: Server) -> SocketAddr {
        let addr = SocketAddr::new(SERVER, 50051);
        sim::spawn_on_host(SERVER, async move {
            let listener = grpc_compio::transport::Listener::bind(
                addr,
                grpc_compio::transport::ListenerOptions::new(),
            )
            .await
            .unwrap();
            let mut builder = builder;
            let _ = builder
                .add_service(Svc)
                .serve_with_listener(listener, std::future::pending())
                .await;
        })
        .detach();
        rt::sleep(Duration::from_millis(1)).await;
        addr
    }

    #[test]
    fn server_keepalive_closes_silent_client() {
        rt::test(|| async {
            let addr = server_on_host(
                Server::builder()
                    .http2_keepalive_interval(Duration::from_secs(1))
                    .http2_keepalive_timeout(Duration::from_secs(1)),
            )
            .await;
            sim::spawn_on_host(CLIENT, async move {
                let (mut send, ended) = watched_connection(addr).await;
                let a = call(
                    &mut send,
                    request("/test.Svc/Echo", &[]),
                    framed_msg(&Num { value: 1 }),
                )
                .await;
                assert_eq!(a.code(), Code::Ok);
                sim::net::partition(CLIENT, SERVER);
                // The server's ping goes unanswered; it closes the connection,
                // which the client sees once the partition heals.
                rt::sleep(Duration::from_secs(5)).await;
                sim::net::heal(CLIENT, SERVER);
                assert!(wait_until(&ended, Duration::from_secs(10)).await);
            })
            .await
            .unwrap();
        });
    }

    /// By default the server pings a connection it has read nothing from
    /// for 2 hours, and closes it 20 s after an unanswered ping, as gRPC
    /// C++ and grpc-go do.
    #[test]
    fn server_keepalive_by_default_closes_a_client_silent_for_two_hours() {
        // Over 4 hours of virtual time, past the usual limit.
        let config = sim::Config {
            time_limit: Duration::from_secs(6 * 60 * 60),
            ..sim::Config::default()
        };
        sim::check(config, || async {
            let addr = server_on_host(Server::builder()).await;
            sim::spawn_on_host(CLIENT, async move {
                let (mut send, ended) = watched_connection(addr).await;
                let a = call(
                    &mut send,
                    request("/test.Svc/Echo", &[]),
                    framed_msg(&Num { value: 1 }),
                )
                .await;
                assert_eq!(a.code(), Code::Ok);
                // Unreachable for just under 2 hours: no ping yet.
                sim::net::partition(CLIENT, SERVER);
                rt::sleep(Duration::from_secs(2 * 60 * 60 - 60)).await;
                sim::net::heal(CLIENT, SERVER);
                // The ping comes at 2 hours and is answered.
                assert!(!wait_until(&ended, Duration::from_secs(5 * 60)).await);
                // Unreachable past the ping and its 20 s: the server closes.
                sim::net::partition(CLIENT, SERVER);
                rt::sleep(Duration::from_secs(2 * 60 * 60 + 60)).await;
                sim::net::heal(CLIENT, SERVER);
                assert!(wait_until(&ended, Duration::from_secs(60)).await);
            })
            .await
            .unwrap();
        });
    }

    #[test]
    fn client_keepalive_fails_a_call_on_a_dead_connection() {
        rt::test(|| async {
            let addr = server_on_host(Server::builder()).await;
            sim::spawn_on_host(CLIENT, async move {
                let endpoint = Endpoint::from_shared(format!("http://{addr}"))
                    .unwrap()
                    .http2_keep_alive_interval(Duration::from_secs(1))
                    .keep_alive_timeout(Duration::from_secs(1));
                let client = Client::new(endpoint.connect_lazy());
                let r = client
                    .unary(
                        Request::new(Num { value: 1 }),
                        "/test.Svc/Echo",
                        Codec::default(),
                    )
                    .await;
                assert!(r.is_ok());
                sim::net::partition(CLIENT, SERVER);
                // No deadline: only keep-alive can end this call.
                let start = rt::now();
                let err = client
                    .unary(
                        Request::new(Num { value: 60_000 }),
                        "/test.Svc/Sleep",
                        Codec::default(),
                    )
                    .await
                    .unwrap_err();
                assert_eq!(err.code(), Code::Unavailable);
                assert!(rt::now() - start < Duration::from_secs(10));
            })
            .await
            .unwrap();
        });
    }
}
