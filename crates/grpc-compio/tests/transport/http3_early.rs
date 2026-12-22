//! HTTP/3 0-RTT early data: a client resuming a TLS session sends calls
//! safe to repeat before the handshake completes, and only those; the
//! server runs early only the methods it says are safe to repeat, and holds
//! any other early call for the handshake, which a replay never completes.
//!
//! What ran early shows in the client certificates a handler sees: with
//! mutual TLS, an early call has none yet, a call after the handshake has
//! the client's. compio only: the replaying proxy runs on OS threads with
//! OS sockets.

#![cfg(not(compio_sim))]

use crate::certs;

use std::cell::Cell;
use std::net::{SocketAddr, UdpSocket};
use std::rc::Rc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::transport::{Certificate, ClientTlsConfig, Error, Identity, ServerTlsConfig};
use grpc_compio::{Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Num, Num>;

/// Answers with how many client certificates the call has. `Peers` isn't
/// safe to repeat; `SafePeers` is.
#[derive(Clone, Default)]
struct Svc {
    /// How many times each method ran.
    peers: Rc<Cell<u32>>,
    safe_peers: Rc<Cell<u32>>,
}

impl NamedService for Svc {
    const NAME: &'static str = "test.Early";
}

impl Service for Svc {
    fn is_idempotent(&self, method: &str) -> bool {
        method == "/test.Early/SafePeers"
    }

    async fn call(&self, call: Call) -> Status {
        let ran = match call.path() {
            "/test.Early/Peers" => self.peers.clone(),
            "/test.Early/SafePeers" => self.safe_peers.clone(),
            _ => return Status::unimplemented("no such method"),
        };
        Grpc::new(Codec::default())
            .unary(call, move |req| async move {
                ran.set(ran.get() + 1);
                let peers = req.peer_certs().map_or(0, |certs| certs.len());
                Ok(Response::new(Num {
                    value: peers as i64,
                }))
            })
            .await
    }
}

/// Mutual TLS for both sides.
struct Pki {
    server: ServerTlsConfig,
    client: ClientTlsConfig,
}

impl Pki {
    fn new() -> Pki {
        let server_pki = certs::Pki::new();
        let client_pki = certs::Pki::new();
        Pki {
            server: server_pki
                .server()
                .client_ca_root(Certificate::from_pem(&client_pki.cert)),
            client: server_pki
                .client()
                .identity(Identity::from_pem(&client_pki.cert, &client_pki.key)),
        }
    }
}

struct Running {
    addr: SocketAddr,
    svc: Svc,
    stop: Rc<Cell<bool>>,
    serving: rt::JoinHandle<Result<(), Error>>,
}

impl Running {
    async fn shutdown(self) {
        self.stop.set(true);
        self.serving.await.unwrap().unwrap();
    }
}

/// A server on `socket`, taking early data or not.
fn serve(socket: UdpSocket, pki: &Pki, early_data: bool) -> Running {
    serve_with(socket, pki.server.clone(), early_data, None)
}

/// A server on `socket` with `tls`, taking early data or not, closing
/// connections quiet for `idle` if set.
fn serve_with(
    socket: UdpSocket,
    tls: ServerTlsConfig,
    early_data: bool,
    idle: Option<Duration>,
) -> Running {
    let addr = socket.local_addr().unwrap();
    let svc = Svc::default();
    let stop = Rc::new(Cell::new(false));
    let stopped = {
        let stop = stop.clone();
        async move {
            while !stop.get() {
                rt::sleep(Duration::from_millis(5)).await;
            }
        }
    };
    let mut builder = Server::builder()
        .http3_socket(socket)
        .http3_early_data(early_data);
    if let Some(idle) = idle {
        builder = builder.http3_idle_timeout(idle);
    }
    let serving = rt::spawn(
        builder
            .tls_config(tls)
            .unwrap()
            .add_service(svc.clone())
            .serve_with_shutdown(stopped),
    );
    Running {
        addr,
        svc,
        stop,
        serving,
    }
}

fn client_endpoint(addr: SocketAddr, pki: &Pki, early_data: bool) -> Endpoint {
    Endpoint::from_shared(format!("https://{addr}"))
        .unwrap()
        .http3(true)
        .http3_early_data(early_data)
        .tls_config(pki.client.clone())
        .unwrap()
}

/// One call to `method` on a new connection of `endpoint` (so a resumed
/// session, after the first), marked idempotent if `idempotent` is set:
/// the client certificates the handler saw.
async fn call_on_new_connection(
    endpoint: &Endpoint,
    method: &str,
    idempotent: Option<bool>,
) -> Result<i64, Status> {
    let channel: Channel = endpoint.connect_lazy();
    let mut req = Request::new(Num { value: 0 });
    req.set_timeout(Duration::from_secs(5));
    if let Some(idempotent) = idempotent {
        req.set_idempotent(idempotent);
    }
    let reply = Client::new(channel.clone())
        .unary(req, method, Codec::default())
        .await
        .map(|reply| reply.into_inner().value);
    channel.close();
    // The server's session tickets come after the handshake: give them a
    // moment before the next connection.
    rt::sleep(Duration::from_millis(50)).await;
    reply
}

fn local_socket() -> UdpSocket {
    UdpSocket::bind("127.0.0.1:0").unwrap()
}

#[test]
fn a_resumed_connection_runs_a_safe_call_early() {
    rt::test(|| async {
        let pki = Pki::new();
        let server = serve(local_socket(), &pki, true);
        let endpoint = client_endpoint(server.addr, &pki, true);
        // The first connection has no session to resume: a full handshake.
        let first = call_on_new_connection(&endpoint, "/test.Early/SafePeers", Some(true));
        assert_eq!(first.await.unwrap(), 1, "no early data without a session");
        // Resumed: the call goes out and runs before the handshake ends.
        let resumed = call_on_new_connection(&endpoint, "/test.Early/SafePeers", Some(true));
        assert_eq!(resumed.await.unwrap(), 0, "ran in early data");
        assert_eq!(server.svc.safe_peers.get(), 2);
        server.shutdown().await;
    });
}

#[test]
fn a_call_not_marked_idempotent_waits_for_the_handshake() {
    rt::test(|| async {
        let pki = Pki::new();
        let server = serve(local_socket(), &pki, true);
        let endpoint = client_endpoint(server.addr, &pki, true);
        call_on_new_connection(&endpoint, "/test.Early/SafePeers", None)
            .await
            .unwrap();
        // The server would run it early, but the client holds it.
        let unmarked = call_on_new_connection(&endpoint, "/test.Early/SafePeers", None);
        assert_eq!(unmarked.await.unwrap(), 1, "sent after the handshake");
        let refused = call_on_new_connection(&endpoint, "/test.Early/SafePeers", Some(false));
        assert_eq!(
            refused.await.unwrap(),
            1,
            "set_idempotent(false) holds it too"
        );
        server.shutdown().await;
    });
}

#[test]
fn the_server_holds_an_early_call_its_service_calls_unsafe() {
    rt::test(|| async {
        let pki = Pki::new();
        let server = serve(local_socket(), &pki, true);
        let endpoint = client_endpoint(server.addr, &pki, true);
        call_on_new_connection(&endpoint, "/test.Early/Peers", Some(true))
            .await
            .unwrap();
        // The client marked it safe and sent it early; the service says it
        // isn't, so it runs once the handshake has completed.
        let held = call_on_new_connection(&endpoint, "/test.Early/Peers", Some(true));
        assert_eq!(held.await.unwrap(), 1, "ran after the handshake");
        assert_eq!(server.svc.peers.get(), 2);
        server.shutdown().await;
    });
}

#[test]
fn without_early_data_on_both_sides_every_call_waits() {
    rt::test(|| async {
        let pki = Pki::new();
        // The client doesn't send early data.
        let server = serve(local_socket(), &pki, true);
        let endpoint = client_endpoint(server.addr, &pki, false);
        for _ in 0..2 {
            let call = call_on_new_connection(&endpoint, "/test.Early/SafePeers", Some(true));
            assert_eq!(call.await.unwrap(), 1);
        }
        server.shutdown().await;
        // The server doesn't take it: its tickets allow none.
        let server = serve(local_socket(), &pki, false);
        let endpoint = client_endpoint(server.addr, &pki, true);
        for _ in 0..2 {
            let call = call_on_new_connection(&endpoint, "/test.Early/SafePeers", Some(true));
            assert_eq!(call.await.unwrap(), 1);
        }
        server.shutdown().await;
    });
}

/// A server that can't resume the client's session (a new process on the
/// same port) turns the early data down: the call sent in it is retried
/// once the handshake completes, and runs once.
#[test]
fn a_call_in_turned_down_early_data_is_retried() {
    rt::test(|| async {
        let pki = Pki::new();
        let first = serve(local_socket(), &pki, true);
        let addr = first.addr;
        let endpoint = client_endpoint(addr, &pki, true);
        call_on_new_connection(&endpoint, "/test.Early/SafePeers", Some(true))
            .await
            .unwrap();
        first.shutdown().await;
        let second = serve(UdpSocket::bind(addr).unwrap(), &pki, true);
        // Two calls on the resumed connection: one goes out early and is
        // retried; the other waits for the handshake and, as the
        // connection ends, goes to the next.
        let channel: Channel = endpoint.connect_lazy();
        let client = Client::new(channel.clone());
        let call = |method: &'static str, idempotent: bool| {
            let client = client.clone();
            async move {
                let mut req = Request::new(Num { value: 0 });
                req.set_timeout(Duration::from_secs(5));
                req.set_idempotent(idempotent);
                client
                    .unary(req, method, Codec::default())
                    .await
                    .map(|reply| reply.into_inner().value)
            }
        };
        let (early, waiting) = futures_util::future::join(
            call("/test.Early/SafePeers", true),
            call("/test.Early/Peers", false),
        )
        .await;
        assert_eq!(early.unwrap(), 1, "ran after a full handshake");
        assert_eq!(waiting.unwrap(), 1);
        assert_eq!(second.svc.safe_peers.get(), 1, "once");
        assert_eq!(second.svc.peers.get(), 1, "once");
        channel.close();
        second.shutdown().await;
    });
}

/// Between the client and the server: forwards both ways, and records the
/// client's datagrams so an attacker can replay them later.
struct Recorder {
    inside: SocketAddr,
    seen: Arc<Mutex<Vec<Vec<u8>>>>,
    stop: Arc<AtomicBool>,
    thread: std::thread::JoinHandle<()>,
}

impl Recorder {
    fn start(server: SocketAddr) -> Recorder {
        let inside = UdpSocket::bind("127.0.0.1:0").unwrap();
        inside.set_nonblocking(true).unwrap();
        let outside = UdpSocket::bind("127.0.0.1:0").unwrap();
        outside.set_nonblocking(true).unwrap();
        let addr = inside.local_addr().unwrap();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let stop = Arc::new(AtomicBool::new(false));
        let thread = {
            let (seen, stop) = (seen.clone(), stop.clone());
            std::thread::spawn(move || {
                let mut client = None;
                let mut buf = [0; 65536];
                while !stop.load(Ordering::Relaxed) {
                    let mut idle = true;
                    while let Ok((n, from)) = inside.recv_from(&mut buf) {
                        client = Some(from);
                        seen.lock().unwrap().push(buf[..n].to_vec());
                        let _ = outside.send_to(&buf[..n], server);
                        idle = false;
                    }
                    while let Ok((n, _)) = outside.recv_from(&mut buf) {
                        if let Some(client) = client {
                            let _ = inside.send_to(&buf[..n], client);
                        }
                        idle = false;
                    }
                    if idle {
                        std::thread::sleep(Duration::from_micros(200));
                    }
                }
            })
        };
        Recorder {
            inside: addr,
            seen,
            stop,
            thread,
        }
    }

    /// Sends what the client sent so far to `server` again, from another
    /// address, as an attacker who captured it would.
    fn replay(&self, server: SocketAddr) {
        let attacker = UdpSocket::bind("127.0.0.1:0").unwrap();
        for datagram in self.seen.lock().unwrap().iter() {
            attacker.send_to(datagram, server).unwrap();
        }
    }

    fn clear(&self) {
        self.seen.lock().unwrap().clear();
    }

    fn stop(self) {
        self.stop.store(true, Ordering::Relaxed);
        self.thread.join().unwrap();
    }
}

/// An attacker replays the datagrams of a resumed connection that carried
/// a call the service says isn't safe to repeat: it doesn't run again.
#[test]
fn a_replayed_early_call_never_runs_twice() {
    rt::test(|| async {
        let pki = Pki::new();
        let server = serve(local_socket(), &pki, true);
        let recorder = Recorder::start(server.addr);
        let endpoint = client_endpoint(recorder.inside, &pki, true);
        call_on_new_connection(&endpoint, "/test.Early/Peers", Some(true))
            .await
            .unwrap();
        recorder.clear();
        // Resumed, with the call in early data (the client marked it safe).
        call_on_new_connection(&endpoint, "/test.Early/Peers", Some(true))
            .await
            .unwrap();
        assert_eq!(server.svc.peers.get(), 2);
        recorder.replay(server.addr);
        rt::sleep(Duration::from_millis(500)).await;
        assert_eq!(server.svc.peers.get(), 2, "the replay ran nothing");
        recorder.stop();
        server.shutdown().await;
    });
}

/// Between the client and the server: forwards both ways, holding the
/// client's second datagram back for `hold`, or dropping it and every
/// later one if `hold` is `None`. A ClientHello over two datagrams then
/// reaches the server in two parts, well apart, or never whole.
struct Delayer {
    inside: SocketAddr,
    stop: Arc<AtomicBool>,
    thread: std::thread::JoinHandle<()>,
}

impl Delayer {
    fn start(server: SocketAddr, hold: Option<Duration>) -> Delayer {
        let inside = UdpSocket::bind("127.0.0.1:0").unwrap();
        inside.set_nonblocking(true).unwrap();
        let outside = UdpSocket::bind("127.0.0.1:0").unwrap();
        outside.set_nonblocking(true).unwrap();
        let addr = inside.local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let thread = {
            let stop = stop.clone();
            std::thread::spawn(move || {
                let mut client = None;
                let mut sent = 0;
                let mut held: Option<(Vec<u8>, std::time::Instant)> = None;
                let mut buf = [0; 65536];
                while !stop.load(Ordering::Relaxed) {
                    let mut idle = true;
                    while let Ok((n, from)) = inside.recv_from(&mut buf) {
                        client = Some(from);
                        sent += 1;
                        if sent >= 2 && hold.is_none() {
                            // Dropped.
                        } else if let (2, Some(hold)) = (sent, hold) {
                            held = Some((buf[..n].to_vec(), std::time::Instant::now() + hold));
                        } else {
                            let _ = outside.send_to(&buf[..n], server);
                        }
                        idle = false;
                    }
                    if held
                        .as_ref()
                        .is_some_and(|(_, at)| std::time::Instant::now() >= *at)
                    {
                        let (datagram, _) = held.take().unwrap();
                        let _ = outside.send_to(&datagram, server);
                    }
                    while let Ok((n, _)) = outside.recv_from(&mut buf) {
                        if let Some(client) = client {
                            let _ = inside.send_to(&buf[..n], client);
                        }
                        idle = false;
                    }
                    if idle {
                        std::thread::sleep(Duration::from_micros(200));
                    }
                }
            })
        };
        Delayer {
            inside: addr,
            stop,
            thread,
        }
    }

    fn stop(self) {
        self.stop.store(true, Ordering::Relaxed);
        self.thread.join().unwrap();
    }
}

/// A server taking early data, and a client whose ClientHello takes two
/// datagrams (a post-quantum key share does; here, a long ALPN list), the
/// second held back: the server waits for the whole ClientHello, with the
/// client's transport parameters, before HTTP/3 opens its streams, and
/// serves the call. It used to open them too early and wait for good
/// (#175).
#[test]
fn a_client_hello_over_two_datagrams_is_served_with_early_data_on() {
    rt::test(|| async {
        let pki = certs::Pki::new();
        let socket = local_socket();
        let addr = socket.local_addr().unwrap();
        let svc = Svc::default();
        let stop = Rc::new(Cell::new(false));
        let stopped = {
            let stop = stop.clone();
            async move {
                while !stop.get() {
                    rt::sleep(Duration::from_millis(5)).await;
                }
            }
        };
        let serving = rt::spawn(
            Server::builder()
                .http3_socket(socket)
                .http3_early_data(true)
                .tls_config(pki.server())
                .unwrap()
                .add_service(svc.clone())
                .serve_with_shutdown(stopped),
        );
        let delayer = Delayer::start(addr, Some(Duration::from_millis(300)));
        let mut tls = pki.rustls_client();
        // Long enough that the ClientHello doesn't fit one datagram.
        tls.alpn_protocols
            .extend((0..40).map(|i| format!("x-padding-{i:040}").into_bytes()));
        let endpoint = Endpoint::from_shared(format!("https://{}", delayer.inside))
            .unwrap()
            .http3(true)
            .tls_config(ClientTlsConfig::from_rustls(Arc::new(tls)))
            .unwrap();
        let call = call_on_new_connection(&endpoint, "/test.Early/SafePeers", None);
        let peers = rt::timeout(Duration::from_secs(10), call)
            .await
            .expect("the server serves the call")
            .unwrap();
        assert_eq!(peers, 0, "no client certificate here");
        assert_eq!(svc.safe_peers.get(), 1);
        delayer.stop();
        stop.set(true);
        serving.await.unwrap().unwrap();
    });
}

/// A client whose datagrams after the first never reach the server, which
/// takes early data and closes quiet connections after `idle`: the
/// handshake never completes, the client's call fails, and the server
/// drops the connection and goes on serving. `split_hello` makes the
/// ClientHello take two datagrams, so the server never has all of it.
async fn a_handshake_cut_short(split_hello: bool) {
    let pki = certs::Pki::new();
    let idle = Duration::from_millis(300);
    let server = serve_with(local_socket(), pki.server(), true, Some(idle));
    let delayer = Delayer::start(server.addr, None);
    let mut tls = pki.rustls_client();
    if split_hello {
        tls.alpn_protocols
            .extend((0..40).map(|i| format!("x-padding-{i:040}").into_bytes()));
    }
    let endpoint = Endpoint::from_shared(format!("https://{}", delayer.inside))
        .unwrap()
        .http3(true)
        .connect_timeout(Duration::from_secs(1))
        .tls_config(ClientTlsConfig::from_rustls(Arc::new(tls)))
        .unwrap();
    let call = call_on_new_connection(&endpoint, "/test.Early/SafePeers", None);
    let cut = rt::timeout(Duration::from_secs(10), call)
        .await
        .expect("the call ends");
    assert!(cut.is_err(), "no handshake, no call: {cut:?}");
    // Past the server's idle timeout: it has given the connection up.
    rt::sleep(idle * 3).await;
    delayer.stop();
    let direct = Endpoint::from_shared(format!("https://{}", server.addr))
        .unwrap()
        .http3(true)
        .tls_config(pki.client())
        .unwrap();
    let served = call_on_new_connection(&direct, "/test.Early/SafePeers", None);
    assert_eq!(served.await.unwrap(), 0, "the server goes on serving");
    assert_eq!(server.svc.safe_peers.get(), 1);
    server.shutdown().await;
}

/// The ClientHello's second datagram never arrives: the server, waiting
/// for the whole ClientHello before it opens streams, gives the
/// connection up when it goes quiet.
#[test]
fn a_client_hello_that_never_completes_is_given_up() {
    rt::test(|| a_handshake_cut_short(true));
}

/// The whole ClientHello arrives but nothing after it: the server, already
/// serving the connection in 0.5-RTT, never sees the handshake complete
/// and gives the connection up when it goes quiet.
#[test]
fn a_handshake_the_client_never_finishes_is_given_up() {
    rt::test(|| a_handshake_cut_short(false));
}
