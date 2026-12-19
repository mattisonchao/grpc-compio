//! Server keep-alive enforcement (gRFC A8), off by default in 0.4.x: once
//! set, a client that pings too often gets GOAWAY ENHANCE_YOUR_CALM,
//! "too_many_pings".

use crate::common;

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use common::Trigger;
use grpc_compio::rt;
use grpc_compio::server::{Call, NamedService, Service};
use grpc_compio::transport::{Listener, ListenerOptions, Server};
use grpc_compio::{Code, Status};

/// Holds every call open until the test ends.
struct Hold;

impl NamedService for Hold {
    const NAME: &'static str = "test.Hold";
}

impl Service for Hold {
    async fn call(&self, _call: Call) -> Status {
        rt::sleep(Duration::from_secs(3600)).await;
        Status::new(Code::Ok, "")
    }
}

struct Running {
    addr: std::net::SocketAddr,
    stop: Trigger,
    serving: rt::JoinHandle<Result<(), grpc_compio::transport::Error>>,
}

async fn start(server: Server) -> Running {
    let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
        .await
        .unwrap();
    let addr = listener.local_addr().unwrap();
    let stop = Trigger::default();
    let mut server = server;
    let serving = rt::spawn(
        server
            .add_service(Hold)
            .serve_with_listener(listener, stop.clone().wait()),
    );
    Running {
        addr,
        stop,
        serving,
    }
}

/// How a client's connection ended, once it has.
type Ended = Rc<RefCell<Option<String>>>;

/// Connects, opens a call when `with_call`, then pings `n` times, `every`
/// apart. Returns how many pings were answered and how the connection
/// ended, if it did.
async fn pings(
    addr: std::net::SocketAddr,
    with_call: bool,
    n: usize,
    every: Duration,
) -> (usize, Option<String>) {
    let io = rt::TcpStream::connect(addr).await.unwrap();
    let (send, mut conn) = h2::client::handshake(io).await.unwrap();
    let mut ping_pong = conn.ping_pong().unwrap();
    let ended: Ended = Rc::default();
    let e = ended.clone();
    rt::spawn(async move {
        let result = conn.await;
        *e.borrow_mut() = Some(format!("{result:?}"));
    })
    .detach();
    let mut send = send.ready().await.unwrap();
    let _call = with_call.then(|| {
        let req = common::request("/test.Hold/Forever", &[]);
        send.send_request(req, false).unwrap()
    });
    let mut answered = 0;
    for _ in 0..n {
        if ping_pong.ping(h2::Ping::opaque()).await.is_err() {
            break;
        }
        answered += 1;
        rt::sleep(every).await;
    }
    // Long enough for a GOAWAY and the close to arrive.
    for _ in 0..50 {
        if ended.borrow().is_some() {
            break;
        }
        rt::sleep(Duration::from_millis(20)).await;
    }
    let how = ended.borrow().clone();
    drop(send);
    (answered, how)
}

fn too_many_pings(how: &Option<String>) -> bool {
    how.as_deref().is_some_and(|how| {
        how.contains("ENHANCE_YOUR_CALM")
            && how.contains("too_many_pings")
            && how.contains("Remote")
    })
}

#[test]
fn pinging_too_often_gets_goaway_too_many_pings() {
    rt::test(|| async {
        // As grpc-go and gRPC C++ servers: 5 minutes between pings.
        let server =
            start(Server::builder().http2_keepalive_min_time(Duration::from_secs(300))).await;
        let (answered, how) = pings(server.addr, true, 10, Duration::from_millis(10)).await;
        // One free ping, then three too soon: the fourth gets the GOAWAY
        // (its ACK may or may not make it out before the connection closes).
        assert!((3..=4).contains(&answered), "{answered}: {how:?}");
        assert!(too_many_pings(&how), "{how:?}");
        server.stop.fire();
        server.serving.await.unwrap().unwrap();
    });
}

#[test]
fn idle_pings_need_permission() {
    rt::test(|| async {
        let server =
            start(Server::builder().http2_keepalive_min_time(Duration::from_millis(50))).await;
        // With no call open, even pings min_time apart are too many...
        let (_, how) = pings(server.addr, false, 6, Duration::from_millis(100)).await;
        assert!(too_many_pings(&how), "{how:?}");
        // ...but with a call open they're fine.
        let (answered, how) = pings(server.addr, true, 6, Duration::from_millis(100)).await;
        assert_eq!((answered, how), (6, None));
        server.stop.fire();
        server.serving.await.unwrap().unwrap();

        let server = start(
            Server::builder()
                .http2_keepalive_min_time(Duration::from_millis(50))
                .http2_keepalive_permit_without_stream(true),
        )
        .await;
        let (answered, how) = pings(server.addr, false, 6, Duration::from_millis(100)).await;
        assert_eq!((answered, how), (6, None), "permitted");
        server.stop.fire();
        server.serving.await.unwrap().unwrap();
    });
}

/// Off by default in 0.4.x: a patch update must not disconnect a client
/// that pings often, even with no call open.
#[test]
fn enforcement_is_off_by_default() {
    rt::test(|| async {
        let server = start(Server::builder()).await;
        let (answered, how) = pings(server.addr, false, 20, Duration::from_millis(1)).await;
        assert_eq!((answered, how), (20, None));
        server.stop.fire();
        server.serving.await.unwrap().unwrap();
    });
}

#[test]
fn no_min_time_lets_clients_ping_at_will() {
    rt::test(|| async {
        // Turned on, then off again.
        let server = start(
            Server::builder()
                .http2_keepalive_min_time(Duration::from_secs(300))
                .http2_keepalive_min_time(None),
        )
        .await;
        let (answered, how) = pings(server.addr, false, 20, Duration::from_millis(1)).await;
        assert_eq!((answered, how), (20, None));
        server.stop.fire();
        server.serving.await.unwrap().unwrap();
    });
}
