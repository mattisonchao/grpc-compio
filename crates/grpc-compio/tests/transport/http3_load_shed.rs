//! Load shedding over HTTP/3: a core past its `LoadShed` limits turns new
//! calls away with `RESOURCE_EXHAUSTED`, whichever protocol they came on.
//! With a raw h3 client, on compio and on compio-sim.
//!
//! `queue_limit` has nothing to count here: calls wait only behind
//! `concurrency_limit_per_connection`, which is HTTP/2 only, so every HTTP/3
//! call starts (or is shed) as soon as it arrives.

use crate::certs;
use crate::common;

use std::cell::{Cell, RefCell};
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use common::script::{Script, path, script};
use common::{Trigger, framed};
use compio::quic::h3;
use grpc_compio::server::{Call, LoadShed, Server};
use grpc_compio::server::{Listener, ListenerOptions};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan, OverloadEvent};
use grpc_compio::transport::Error;
use grpc_compio::{Code, Status, rt};
use http::{HeaderMap, Request};

/// An echo service that counts the handlers that started.
fn counted_echo() -> (Script, Rc<Cell<usize>>) {
    let started = Rc::new(Cell::new(0));
    let count = started.clone();
    let service = script(move |mut call: Call| {
        count.set(count.get() + 1);
        async move {
            match call.requests.message().await {
                Ok(Some(message)) => {
                    let _ = call.responses.send_message(message).await;
                    Status::ok("")
                }
                Ok(None) => Status::ok(""),
                Err(status) => status,
            }
        }
    });
    (service, started)
}

/// Keeps what overload protection told the observer.
#[derive(Clone, Default)]
struct Events(Rc<RefCell<Vec<OverloadEvent>>>);

struct Quiet;

impl CallSpan for Quiet {
    fn on_end(self, _status: &Status, _elapsed: Duration) {}
}

impl CallObserver for Events {
    type Span = Quiet;
    fn on_start(&self, _call: &CallInfo<'_>) -> Quiet {
        Quiet
    }
    fn on_overload(&self, event: OverloadEvent) {
        self.0.borrow_mut().push(event);
    }
}

struct Running {
    addr: SocketAddr,
    stop: Trigger,
    serving: rt::JoinHandle<Result<(), Error>>,
    tls: rustls::ClientConfig,
    started: Rc<Cell<usize>>,
    events: Events,
}

impl Running {
    async fn shutdown(self) {
        self.stop.fire();
        rt::timeout(Duration::from_secs(10), self.serving)
            .await
            .expect("the server stops")
            .unwrap()
            .unwrap();
    }

    /// Waits until `n` handlers have started.
    async fn until_started(&self, n: usize) {
        let until = rt::now() + Duration::from_secs(5);
        while self.started.get() < n {
            assert!(
                rt::now() < until,
                "{} handlers started, not {n}",
                self.started.get()
            );
            rt::sleep(Duration::from_millis(5)).await;
        }
    }

    /// What the observer saw, as kinds; asserts every event names its peer.
    fn events(&self) -> Vec<&'static str> {
        self.events
            .0
            .borrow()
            .iter()
            .map(|event| match event {
                OverloadEvent::CallShed { peer } => {
                    assert!(peer.is_some_and(|p| p.ip().is_loopback()), "{peer:?}");
                    "shed"
                }
                OverloadEvent::CallQueued { .. } => "queued",
                OverloadEvent::CallOverMemoryBudget { .. } => "memory",
                OverloadEvent::ConnectionRefused { .. } => "refused",
                _ => "other",
            })
            .collect()
    }
}

/// How the server serves HTTP/3.
#[derive(Clone, Copy, Debug)]
enum Serving {
    /// HTTP/3 alone, on a UDP socket (`serve_http3_with_socket`).
    Http3Only,
    /// HTTP/3 next to h2 on the same port (`serve_with_http3_listeners`).
    WithHttp2,
}

/// A server of the counted echo over HTTP/3, shedding past `shed`.
async fn start(shed: LoadShed, serving: Serving) -> Running {
    let pki = certs::Pki::new();
    let stop = Trigger::default();
    let (service, started) = counted_echo();
    let events = Events::default();
    let router = Server::builder()
        .tls_config(pki.server())
        .unwrap()
        .observer(events.clone())
        .load_shed(shed)
        .add_service(service);
    let (addr, serving) = match serving {
        // A std socket on compio; a compio socket on compio-sim, which
        // simulates compio's sockets only.
        Serving::Http3Only => {
            #[cfg(not(compio_sim))]
            let (addr, serving) = {
                let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
                let addr = socket.local_addr().unwrap();
                let serving =
                    rt::spawn(router.serve_http3_with_socket(socket, stop.clone().wait()));
                (addr, serving)
            };
            #[cfg(compio_sim)]
            let (addr, serving) = {
                let socket = compio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
                let addr = socket.local_addr().unwrap();
                let serving =
                    rt::spawn(router.serve_http3_with_compio_socket(socket, stop.clone().wait()));
                (addr, serving)
            };
            (addr, serving)
        }
        Serving::WithHttp2 => {
            // The port the TCP listener got may already be taken for UDP,
            // by another test's socket, so a clash tries another port.
            let mut clashes = 0;
            loop {
                let listener =
                    Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
                        .await
                        .unwrap();
                let addr = listener.local_addr().unwrap();
                #[cfg(not(compio_sim))]
                let socket = std::net::UdpSocket::bind(addr);
                #[cfg(compio_sim)]
                let socket = compio::net::UdpSocket::bind(addr).await;
                let socket = match socket {
                    Ok(socket) => socket,
                    Err(e) if e.kind() == std::io::ErrorKind::AddrInUse && clashes < 100 => {
                        clashes += 1;
                        continue;
                    }
                    Err(e) => panic!("binding UDP on the listener's port, {addr}: {e}"),
                };
                #[cfg(not(compio_sim))]
                let serving = rt::spawn(router.serve_with_http3_listeners(
                    listener,
                    socket,
                    stop.clone().wait(),
                ));
                #[cfg(compio_sim)]
                let serving = rt::spawn(router.serve_with_http3_compio_listeners(
                    listener,
                    socket,
                    stop.clone().wait(),
                ));
                break (addr, serving);
            }
        }
    };
    Running {
        addr,
        stop,
        serving,
        tls: pki.rustls_client(),
        started,
        events,
    }
}

type SendRequest = h3::client::SendRequest<h3::OpenStreams, Bytes>;
type RequestStream = h3::client::RequestStream<h3::BidiStream<Bytes>, Bytes>;

/// A new QUIC connection to `server`.
async fn connect(server: &Running) -> (compio::quic::Endpoint, SendRequest) {
    let endpoint = compio::quic::ClientBuilder::new_with_rustls_client_config(server.tls.clone())
        .with_alpn_protocols(&["h3"])
        .bind("127.0.0.1:0")
        .await
        .unwrap();
    let conn = endpoint
        .connect(server.addr, "localhost", None)
        .unwrap()
        .await
        .unwrap();
    let (mut driver, send) = h3::client::new(conn).await.unwrap();
    compio::runtime::spawn(async move {
        let _ = driver.wait_idle().await;
    })
    .detach();
    (endpoint, send)
}

fn echo_request(addr: SocketAddr) -> Request<()> {
    Request::builder()
        .method("POST")
        .uri(format!("https://localhost:{}{}", addr.port(), path("Echo")))
        .header("content-type", "application/grpc")
        .header("te", "trailers")
        .body(())
        .unwrap()
}

struct Answer {
    headers: HeaderMap,
    data: Bytes,
    trailers: Option<HeaderMap>,
}

impl Answer {
    fn grpc(&self) -> &HeaderMap {
        self.trailers.as_ref().unwrap_or(&self.headers)
    }

    fn status(&self) -> Status {
        Status::from_header_map(self.grpc()).expect("a gRPC status")
    }
}

/// Reads the rest of a call's answer.
async fn read_answer(stream: &mut RequestStream) -> Answer {
    let read = async {
        let response = stream.recv_response().await.unwrap();
        let mut data = BytesMut::new();
        while let Some(mut chunk) = stream.recv_data().await.unwrap() {
            data.put(chunk.copy_to_bytes(chunk.remaining()));
        }
        let trailers = stream.recv_trailers().await.unwrap();
        Answer {
            headers: response.headers().clone(),
            data: data.freeze(),
            trailers,
        }
    };
    rt::timeout(Duration::from_secs(5), read)
        .await
        .expect("an answer within 5 s")
}

/// An echo call whose handler, once started, waits for its request until
/// `release` sends it.
struct Held(RequestStream);

impl Held {
    async fn open(send: &mut SendRequest, addr: SocketAddr) -> Held {
        Held(send.send_request(echo_request(addr)).await.unwrap())
    }

    async fn release(mut self, message: &'static [u8]) -> Answer {
        self.0.send_data(framed(message)).await.unwrap();
        self.0.finish().await.unwrap();
        read_answer(&mut self.0).await
    }
}

/// One whole echo call. The server may answer before it reads the request,
/// so a failed send isn't an error here.
async fn call(send: &mut SendRequest, addr: SocketAddr, message: &'static [u8]) -> Answer {
    let mut stream = send.send_request(echo_request(addr)).await.unwrap();
    if stream.send_data(framed(message)).await.is_ok() {
        let _ = stream.finish().await;
    }
    read_answer(&mut stream).await
}

/// With two calls running on a core limited to two, a third, on another
/// connection, is shed; once one ends, the next call runs.
async fn sheds_past_max_calls_then_recovers(serving: Serving) {
    let server = start(LoadShed::new().concurrency_limit(2), serving).await;
    let (_one_endpoint, mut one) = connect(&server).await;
    let (_two_endpoint, mut two) = connect(&server).await;
    let a = Held::open(&mut one, server.addr).await;
    let b = Held::open(&mut one, server.addr).await;
    server.until_started(2).await;

    // The limit is the core's: a call on another connection is shed too,
    // at once, Trailers-Only, before its handler runs.
    let shed = call(&mut two, server.addr, b"c").await;
    assert_eq!(shed.status().code(), Code::ResourceExhausted, "{serving:?}");
    assert!(
        shed.status().message().starts_with("server overloaded: "),
        "{}",
        shed.status().message()
    );
    assert!(shed.trailers.is_none());
    assert!(shed.data.is_empty());
    assert!(shed.grpc().get("grpc-retry-pushback-ms").is_none());
    assert_eq!(server.started.get(), 2);
    assert_eq!(server.events(), ["shed"]);

    // A call that ends makes room for the next one.
    let a = a.release(b"a").await;
    assert_eq!(a.status().code(), Code::Ok);
    assert_eq!(a.data, framed(b"a"));
    let c = call(&mut two, server.addr, b"c").await;
    assert_eq!(c.status().code(), Code::Ok);
    assert_eq!(c.data, framed(b"c"));
    assert_eq!(server.started.get(), 3);

    assert_eq!(b.release(b"b").await.status().code(), Code::Ok);
    assert_eq!(server.events(), ["shed"]);
    drop((one, two));
    server.shutdown().await;
}

/// A shed call carries the pushback in `grpc-retry-pushback-ms`; a call
/// that runs doesn't.
async fn a_shed_call_carries_the_retry_pushback(serving: Serving) {
    let shed = LoadShed::new()
        .concurrency_limit(1)
        .retry_pushback(Duration::from_millis(100));
    let server = start(shed, serving).await;
    let (_endpoint, mut send) = connect(&server).await;
    let a = Held::open(&mut send, server.addr).await;
    server.until_started(1).await;

    let b = call(&mut send, server.addr, b"b").await;
    assert_eq!(b.status().code(), Code::ResourceExhausted, "{serving:?}");
    assert_eq!(b.grpc()["grpc-retry-pushback-ms"], "100");
    assert_eq!(server.started.get(), 1);
    assert_eq!(server.events(), ["shed"]);

    assert_eq!(a.release(b"a").await.status().code(), Code::Ok);
    let c = call(&mut send, server.addr, b"c").await;
    assert_eq!(c.status().code(), Code::Ok);
    let trailers = c.trailers.expect("a call that ran ends with trailers");
    assert!(trailers.get("grpc-retry-pushback-ms").is_none());
    drop(send);
    server.shutdown().await;
}

#[test]
fn http3_alone_sheds_past_max_calls_then_recovers() {
    rt::test(|| sheds_past_max_calls_then_recovers(Serving::Http3Only));
}

#[test]
fn http3_with_http2_sheds_past_max_calls_then_recovers() {
    rt::test(|| sheds_past_max_calls_then_recovers(Serving::WithHttp2));
}

#[test]
fn http3_alone_sheds_with_the_retry_pushback() {
    rt::test(|| a_shed_call_carries_the_retry_pushback(Serving::Http3Only));
}

#[test]
fn http3_with_http2_sheds_with_the_retry_pushback() {
    rt::test(|| a_shed_call_carries_the_retry_pushback(Serving::WithHttp2));
}

/// A request message that doesn't fit in the core's memory budget fails
/// its call before the rest of it arrives; the core serves on.
async fn a_message_past_the_memory_budget_fails_its_call(serving: Serving) {
    let server = start(LoadShed::new().max_buffered_bytes(1000), serving).await;
    let (_endpoint, mut send) = connect(&server).await;
    let mut big = send.send_request(echo_request(server.addr)).await.unwrap();
    // Announces 2000 bytes; 100 of them arrive.
    big.send_data(framed(&[1; 2000]).slice(..105))
        .await
        .unwrap();
    let big = read_answer(&mut big).await;
    assert_eq!(big.status().code(), Code::ResourceExhausted, "{serving:?}");
    assert!(
        big.status().message().contains("memory budget"),
        "{}",
        big.status().message()
    );
    assert_eq!(server.events(), ["memory"]);

    let c = call(&mut send, server.addr, b"c").await;
    assert_eq!(c.status().code(), Code::Ok);
    assert_eq!(c.data, framed(b"c"));
    drop(send);
    server.shutdown().await;
}

#[test]
fn http3_alone_fails_a_message_past_the_memory_budget() {
    rt::test(|| a_message_past_the_memory_budget_fails_its_call(Serving::Http3Only));
}

#[test]
fn http3_with_http2_fails_a_message_past_the_memory_budget() {
    rt::test(|| a_message_past_the_memory_budget_fails_its_call(Serving::WithHttp2));
}
