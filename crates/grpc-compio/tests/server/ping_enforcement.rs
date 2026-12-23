//! Server keep-alive enforcement (gRFC A8): a client that pings too often
//! gets GOAWAY ENHANCE_YOUR_CALM, "too_many_pings".

use crate::common;

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use common::Trigger;
use grpc_compio::rt;
use grpc_compio::server::{Call, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan, OverloadEvent};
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
            .listener(listener)
            .serve_with_shutdown(stop.clone().wait()),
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
        // The defaults: 5 minutes between pings.
        let server = start(Server::builder()).await;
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
            start(Server::builder().http2_keepalive_min_interval(Duration::from_millis(50))).await;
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
                .http2_keepalive_min_interval(Duration::from_millis(50))
                .http2_keepalive_permit_while_idle(true),
        )
        .await;
        let (answered, how) = pings(server.addr, false, 6, Duration::from_millis(100)).await;
        assert_eq!((answered, how), (6, None), "permitted");
        server.stop.fire();
        server.serving.await.unwrap().unwrap();
    });
}

/// A call waiting behind the connection's concurrency limit hasn't started:
/// it doesn't make the client's pings permitted.
#[test]
fn a_queued_call_is_not_open_for_pings() {
    /// Counts the calls that waited.
    #[derive(Clone, Default)]
    struct Queued(Rc<std::cell::Cell<usize>>);
    struct Quiet;
    impl CallSpan for Quiet {
        fn on_end(self, _status: &Status, _elapsed: Duration) {}
    }
    impl CallObserver for Queued {
        type Span = Quiet;
        fn on_start(&self, _call: &CallInfo<'_>) -> Quiet {
            Quiet
        }
        fn on_overload(&self, event: OverloadEvent) {
            if matches!(event, OverloadEvent::CallQueued { .. }) {
                self.0.set(self.0.get() + 1);
            }
        }
    }

    rt::test(|| async {
        let queued = Queued::default();
        let server = start(
            Server::builder()
                .http2_keepalive_min_interval(Duration::from_millis(50))
                .concurrency_limit_per_connection(0)
                .queue_limit_per_connection(1)
                .observer(queued.clone()),
        )
        .await;
        let (_, how) = pings(server.addr, true, 6, Duration::from_millis(100)).await;
        assert_eq!(queued.0.get(), 1, "the call waits, it isn't shed");
        assert!(too_many_pings(&how), "{how:?}");
        server.stop.fire();
        server.serving.await.unwrap().unwrap();
    });
}

#[test]
fn no_min_time_lets_clients_ping_at_will() {
    rt::test(|| async {
        let server = start(Server::builder().http2_keepalive_min_interval(None)).await;
        let (answered, how) = pings(server.addr, false, 20, Duration::from_millis(1)).await;
        assert_eq!((answered, how), (20, None));
        server.stop.fire();
        server.serving.await.unwrap().unwrap();
    });
}

/// One HTTP/2 frame.
fn frame(kind: u8, flags: u8, payload: &[u8]) -> Vec<u8> {
    let len = u32::try_from(payload.len()).unwrap().to_be_bytes();
    let mut bytes = vec![len[1], len[2], len[3], kind, flags, 0, 0, 0, 0];
    bytes.extend_from_slice(payload);
    bytes
}

/// A client still sending when the server gives up on it gets the GOAWAY
/// and then the end of the stream, not a reset: the server doesn't close
/// with the client's bytes unread, which would turn its close into a RST
/// that can cost the client the GOAWAY.
#[test]
fn a_client_still_sending_gets_the_goaway_and_a_clean_close() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    const SETTINGS: u8 = 0x4;
    const PING: u8 = 0x6;
    const GOAWAY: u8 = 0x7;
    const ENHANCE_YOUR_CALM: u32 = 0xb;
    rt::test(|| async {
        let server = start(Server::builder()).await;
        let mut io = rt::TcpStream::connect(server.addr).await.unwrap();
        // The preface, then far more pings than the server allows, at once:
        // it gives up long before it has read them all.
        let mut bytes = b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n".to_vec();
        bytes.extend(frame(SETTINGS, 0, &[]));
        for _ in 0..1000 {
            bytes.extend(frame(PING, 0, b"12345678"));
        }
        io.write_all(&bytes).await.unwrap();
        io.flush().await.unwrap();
        let mut goaway = None;
        loop {
            let mut head = [0; 9];
            match io.read_exact(&mut head).await {
                Ok(_) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => break,
                Err(e) => panic!("the connection ended with {e} (GOAWAY: {goaway:?})"),
            }
            let len = usize::from(head[0]) << 16 | usize::from(head[1]) << 8 | usize::from(head[2]);
            let mut payload = vec![0; len];
            io.read_exact(&mut payload)
                .await
                .unwrap_or_else(|e| panic!("the connection ended with {e} (GOAWAY: {goaway:?})"));
            if head[3] == GOAWAY {
                let code = u32::from_be_bytes([payload[4], payload[5], payload[6], payload[7]]);
                goaway = Some((code, String::from_utf8_lossy(&payload[8..]).into_owned()));
            }
        }
        assert_eq!(
            goaway,
            Some((ENHANCE_YOUR_CALM, "too_many_pings".to_owned()))
        );
        drop(io);
        server.stop.fire();
        server.serving.await.unwrap().unwrap();
    });
}
