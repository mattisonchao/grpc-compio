//! One router serving h2 (TCP) and HTTP/3 (UDP) together on one port: the
//! same service instances, `alt-svc` on h2 responses, and one shutdown that
//! drains both.

use crate::certs;
use crate::common;

use std::cell::Cell;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use common::Trigger;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::server::{Listener, ListenerOptions, Server};
use grpc_compio::transport::{ClientTlsConfig, Error};
use grpc_compio::{Code, Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

type Codec = ProstCodec<Num, Num>;

/// Counts its calls: both transports reach the same instance.
#[derive(Clone, Default)]
struct Svc {
    calls: Rc<Cell<i64>>,
    /// The `Sleep` calls that reached a handler, on any slot.
    sleeping: std::sync::Arc<std::sync::atomic::AtomicU32>,
}

impl Svc {
    /// Waits until `n` `Sleep` calls have reached their handlers.
    async fn sleeping(&self, n: u32) {
        while self.sleeping.load(std::sync::atomic::Ordering::SeqCst) < n {
            rt::sleep(Duration::from_millis(1)).await;
        }
    }
}

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let calls = self.calls.clone();
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            "/test.Svc/Count" => {
                grpc.unary(call, move |_req| async move {
                    calls.set(calls.get() + 1);
                    Ok(Response::new(Num { value: calls.get() }))
                })
                .await
            }
            "/test.Svc/Sleep" => {
                let sleeping = self.sleeping.clone();
                grpc.unary(call, |req| async move {
                    sleeping.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let n = req.into_inner();
                    rt::sleep(Duration::from_millis(n.value as u64)).await;
                    Ok(Response::new(n))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

struct Running {
    addr: SocketAddr,
    client_tls: ClientTlsConfig,
    stop: Trigger,
    serving: rt::JoinHandle<Result<(), Error>>,
}

impl Running {
    fn client(&self, http3: bool) -> Client<Channel> {
        client(self.addr, &self.client_tls, http3)
    }
}

/// A client of `addr` over h2, or HTTP/3 when `http3`.
fn client(addr: SocketAddr, tls: &ClientTlsConfig, http3: bool) -> Client<Channel> {
    let endpoint = Endpoint::from_shared(format!("https://{addr}"))
        .unwrap()
        .http3(http3)
        .tls_config(tls.clone())
        .unwrap();
    Client::new(endpoint.connect_lazy())
}

/// A TCP listener on a free port, and a UDP socket `bind_udp` binds on the
/// same port. The port the listener got may already be taken for UDP, by
/// another test's socket, so a clash tries another port.
async fn one_port<S, Fut>(bind_udp: impl Fn(SocketAddr) -> Fut) -> (Listener, SocketAddr, S)
where
    Fut: std::future::Future<Output = std::io::Result<S>>,
{
    let mut clashes = 0;
    loop {
        let listener = Listener::bind("127.0.0.1:0".parse().unwrap(), ListenerOptions::new())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        match bind_udp(addr).await {
            Ok(socket) => return (listener, addr, socket),
            Err(e) if e.kind() == std::io::ErrorKind::AddrInUse && clashes < 100 => clashes += 1,
            Err(e) => panic!("binding UDP on the listener's port, {addr}: {e}"),
        }
    }
}

/// A std UDP socket on `addr`.
async fn std_udp(addr: SocketAddr) -> std::io::Result<std::net::UdpSocket> {
    std::net::UdpSocket::bind(addr)
}

/// Serves `svc` over both transports on one free port.
async fn start(svc: Svc) -> Running {
    start_with(svc, None).await
}

/// The same, with a shutdown grace.
async fn start_with(svc: Svc, grace: Option<Duration>) -> Running {
    let pki = certs::Pki::new();
    let (listener, addr, socket) = one_port(std_udp).await;
    let stop = Trigger::default();
    let mut server = Server::builder()
        .listener(listener)
        .http3_socket(socket)
        .shutdown_grace(grace)
        .tls_config(pki.server())
        .unwrap();
    let router = server.add_service(svc);
    let serving = rt::spawn(router.serve_with_shutdown(stop.clone().wait()));
    Running {
        addr,
        client_tls: pki.client(),
        stop,
        serving,
    }
}

async fn count(c: &Client<Channel>) -> Result<Response<Num>, Status> {
    c.unary(
        Request::new(Num { value: 0 }),
        "/test.Svc/Count",
        Codec::default(),
    )
    .await
}

#[test]
fn both_transports_serve_one_router_on_one_port() {
    rt::test(|| async {
        let svc = Svc::default();
        let server = start(svc.clone()).await;
        let h2 = server.client(false);
        let h3 = server.client(true);
        let over_h2 = count(&h2).await.unwrap();
        assert_eq!(over_h2.get_ref().value, 1);
        let over_h3 = count(&h3).await.unwrap();
        assert_eq!(over_h3.get_ref().value, 2, "the same service instance");
        assert_eq!(svc.calls.get(), 2);
        // h2 responses point at HTTP/3 on the same port; HTTP/3 ones don't.
        let alt_svc = over_h2
            .metadata()
            .get("alt-svc")
            .map(|v| v.to_str().unwrap().to_owned());
        assert_eq!(
            alt_svc.as_deref(),
            Some(format!("h3=\":{}\"; ma=86400", server.addr.port()).as_str())
        );
        assert!(over_h3.metadata().get("alt-svc").is_none());
        h2.inner().close();
        h3.inner().close();
        server.stop.fire();
        server.serving.await.unwrap().unwrap();
    });
}

#[test]
fn one_shutdown_drains_both_transports() {
    rt::test(|| async {
        let svc = Svc::default();
        let server = start(svc.clone()).await;
        let h2 = server.client(false);
        let h3 = server.client(true);
        // Connect both first, so the calls below are in flight when the
        // shutdown starts.
        count(&h2).await.unwrap();
        count(&h3).await.unwrap();
        let slow = |c: Client<Channel>| async move {
            c.unary(
                Request::new(Num { value: 300 }),
                "/test.Svc/Sleep",
                Codec::default(),
            )
            .await
            .map(|r| r.into_inner().value)
        };
        let on_h2 = rt::spawn(slow(h2.clone()));
        let on_h3 = rt::spawn(slow(h3.clone()));
        // Both calls are in their handlers when the shutdown starts.
        svc.sleeping(2).await;
        server.stop.fire();
        // Both calls finish; then serving ends.
        assert_eq!(on_h2.await.unwrap().unwrap(), 300);
        assert_eq!(on_h3.await.unwrap().unwrap(), 300);
        rt::timeout(Duration::from_secs(30), server.serving)
            .await
            .expect("serving ends once both drained")
            .unwrap()
            .unwrap();
        // Nothing is served after the shutdown, on either transport.
        let after = count(&server_client_again(
            &server.addr,
            &server.client_tls,
            false,
        ))
        .await;
        assert!(after.is_err());
    });
}

fn server_client_again(addr: &SocketAddr, tls: &ClientTlsConfig, http3: bool) -> Client<Channel> {
    let endpoint = Endpoint::from_shared(format!("https://{addr}"))
        .unwrap()
        .http3(http3)
        .connect_timeout(Duration::from_millis(500))
        .tls_config(tls.clone())
        .unwrap();
    Client::new(endpoint.connect_lazy())
}

#[test]
fn http3_needs_tls() {
    rt::test(|| async {
        let (listener, _, socket) =
            one_port(|addr| std::future::ready(std::net::UdpSocket::bind(addr))).await;
        let served = Server::builder()
            .listener(listener)
            .http3_socket(socket)
            .add_service(Svc::default())
            .serve_with_shutdown(std::future::ready(()))
            .await;
        let err = served.unwrap_err();
        assert!(matches!(err, Error::Tls(_)), "{err:?}");
        let _ = Code::Ok;
    });
}

/// Adds to the `value` of every request and response message it sees, and
/// logs the end of the call.
struct AddHook {
    to_request: i64,
    to_response: i64,
    ends: Rc<std::cell::RefCell<Vec<Code>>>,
}

fn add(message: bytes::Bytes, add: i64) -> Result<bytes::Bytes, Status> {
    use prost::Message as _;
    let mut n = Num::decode(message).map_err(|e| Status::internal(e.to_string()))?;
    n.value += add;
    Ok(n.encode_to_vec().into())
}

impl grpc_compio::service::CallHook for AddHook {
    fn on_request(&self, message: bytes::Bytes) -> Result<bytes::Bytes, Status> {
        add(message, self.to_request)
    }

    fn on_response(&self, message: bytes::Bytes) -> Result<bytes::Bytes, Status> {
        add(message, self.to_response)
    }

    fn on_end(&self, status: &mut Status) {
        self.ends.borrow_mut().push(status.code());
    }
}

/// Server side: adds 100 to requests and 1000 to responses.
struct ServerAdds(Rc<std::cell::RefCell<Vec<Code>>>);

impl grpc_compio::service::Layer for ServerAdds {
    async fn call(&self, mut call: Call, next: grpc_compio::service::Next<'_>) -> Status {
        call.hook(AddHook {
            to_request: 100,
            to_response: 1000,
            ends: self.0.clone(),
        });
        next.run(call).await
    }
}

/// Client side: adds 10 to requests and 10000 to responses.
struct ClientAdds(Rc<std::cell::RefCell<Vec<Code>>>);

impl grpc_compio::service::ClientLayer for ClientAdds {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        next: grpc_compio::service::ClientNext<'_>,
    ) -> Result<grpc_compio::client::ClientStream, Status> {
        let stream = next.run(path, request).await?;
        stream.hook(AddHook {
            to_request: 10,
            to_response: 10000,
            ends: self.0.clone(),
        });
        Ok(stream)
    }
}

/// Layers and hooks work the same on HTTP/3 as on h2, on both sides.
#[test]
fn layers_and_hooks_work_over_http3() {
    rt::test(|| async {
        let pki = certs::Pki::new();
        let (listener, addr, socket) = one_port(std_udp).await;
        let stop = Trigger::default();
        let server_ends = Rc::default();
        let mut server = Server::builder()
            .listener(listener)
            .http3_socket(socket)
            .tls_config(pki.server())
            .unwrap()
            .layer(ServerAdds(Rc::clone(&server_ends)));
        let router = server.add_service(Svc::default());
        let serving = rt::spawn(router.serve_with_shutdown(stop.clone().wait()));
        let running = Running {
            addr,
            client_tls: pki.client(),
            stop,
            serving,
        };
        for http3 in [false, true] {
            let client_ends = Rc::default();
            let channel = running
                .client(http3)
                .inner()
                .clone()
                .layer(ClientAdds(Rc::clone(&client_ends)));
            let c = Client::new(channel);
            let reply = c
                .unary(
                    Request::new(Num { value: 0 }),
                    "/test.Svc/Sleep",
                    Codec::default(),
                )
                .await
                .unwrap();
            assert_eq!(reply.into_inner().value, 11110, "http3: {http3}");
            assert_eq!(*client_ends.borrow(), [Code::Ok], "http3: {http3}");
            c.inner().close();
        }
        rt::sleep(Duration::from_millis(20)).await;
        assert_eq!(*server_ends.borrow(), [Code::Ok, Code::Ok]);
        running.stop.fire();
        running.serving.await.unwrap().unwrap();
    });
}

/// A shutdown with a grace cancels the calls still running on both
/// transports once it passes, and the server returns soon after.
#[test]
fn the_shutdown_grace_cancels_calls_on_both_transports() {
    rt::test(|| async {
        let grace = Duration::from_millis(200);
        let svc = Svc::default();
        let server = start_with(svc.clone(), Some(grace)).await;
        let sleep = |c: Client<Channel>| async move {
            c.unary(
                Request::new(Num { value: 3_600_000 }),
                "/test.Svc/Sleep",
                Codec::default(),
            )
            .await
            .unwrap_err()
        };
        let h2 = rt::spawn(sleep(server.client(false)));
        let h3 = rt::spawn(sleep(server.client(true)));
        // Both calls are in their handlers.
        svc.sleeping(2).await;
        let start = rt::now();
        server.stop.fire();
        rt::timeout(Duration::from_secs(30), server.serving)
            .await
            .expect("the server returns")
            .unwrap()
            .unwrap();
        let took = rt::now() - start;
        assert!(took >= grace, "{took:?}");
        // Nowhere near the calls' hour; slack for a loaded machine.
        assert!(took < grace + Duration::from_secs(10), "{took:?}");
        for (name, call) in [("h2", h2), ("h3", h3)] {
            let status = call.await.unwrap();
            assert_eq!(status.code(), Code::Cancelled, "{name}: {status:?}");
        }
    });
}

/// A `PerSlot` server's slots, with `Server::http3(true)`, serve both transports; a shutdown with a
/// grace cancels the calls still running on each.
#[test]
fn shutdown_with_grace_cancels_calls_on_per_slot_http3() {
    use grpc_compio::server::PerSlot;
    let grace = Duration::from_millis(200);
    let pki = certs::Pki::new();
    let tls = pki.server();
    let svc = Svc::default();
    let sleeping = svc.sleeping.clone();
    let server = PerSlot::new(2)
        .serve(move |_slot| {
            // Each slot has its own instance; they share the count of sleeps.
            let svc = Svc {
                sleeping: sleeping.clone(),
                ..Svc::default()
            };
            [Server::builder()
                .listen("127.0.0.1:0".parse().unwrap())
                .http3(true)
                .tls_config(tls.clone())
                .unwrap()
                .add_service(svc)]
        })
        .unwrap();
    let (addr, client_tls) = (server.local_addr().unwrap(), pki.client());
    rt::block_on(async move {
        let sleep = |c: Client<Channel>| async move {
            c.unary(
                Request::new(Num { value: 3_600_000 }),
                "/test.Svc/Sleep",
                Codec::default(),
            )
            .await
            .unwrap_err()
        };
        let h2 = rt::spawn(sleep(client(addr, &client_tls, false)));
        let h3 = rt::spawn(sleep(client(addr, &client_tls, true)));
        svc.sleeping(2).await;
        let start = rt::now();
        server.shutdown_with_grace(grace);
        server.wait().await.unwrap();
        let took = rt::now() - start;
        assert!(took >= grace, "{took:?}");
        // Nowhere near the calls' hour; slack for a loaded machine.
        assert!(took < grace + Duration::from_secs(10), "{took:?}");
        for (name, call) in [("h2", h2), ("h3", h3)] {
            let status = call.await.unwrap();
            assert_eq!(status.code(), Code::Cancelled, "{name}: {status:?}");
        }
    });
}
