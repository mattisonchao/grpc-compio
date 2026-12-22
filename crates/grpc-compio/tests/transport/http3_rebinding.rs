//! QUIC connection migration on the server: a client's address changes (a
//! NAT rebinding, or a client moving to a new network) and the connection
//! follows it, as quinn validates the new path, with each call seeing the
//! client's address of the moment. On a per-slot server every slot serves
//! its own UDP socket on one port (`SO_REUSEPORT`); the kernel would hash
//! the new address to any slot's socket, so the steering program sends the
//! datagrams to the slot named in their connection ID instead. Linux only
//! (the program is Linux's).

#![cfg(target_os = "linux")]

use crate::certs;
use crate::common;

use std::cell::{Cell, RefCell};
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use compio::net::UdpSocket;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::routing::Slot;
use grpc_compio::rt;
use grpc_compio::server::{self, Server};
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::{Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// The slot that answered.
    #[prost(uint32, tag = "1")]
    slot: u32,
    /// The client port the handler saw.
    #[prost(uint32, tag = "2")]
    port: u32,
}

type Codec = ProstCodec<Msg, Msg>;

/// Answers with the slot it runs on and the client's port.
struct Where {
    slot: u32,
}

impl NamedService for Where {
    const NAME: &'static str = "test.Where";
}

impl Service for Where {
    async fn call(&self, call: Call) -> Status {
        let slot = self.slot;
        Grpc::new(Codec::default())
            .unary(call, move |req| async move {
                let port = req.remote_addr().map_or(0, |addr| u32::from(addr.port()));
                Ok(Response::new(Msg { slot, port }))
            })
            .await
    }
}

/// `n` slots serving HTTP/3 on one UDP port, one `SO_REUSEPORT` socket each,
/// each on its own thread.
struct PerSlot {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    threads: Vec<std::thread::JoinHandle<()>>,
}

impl PerSlot {
    fn start(n: u32, pki: &certs::Pki) -> PerSlot {
        let sockets =
            server::bind_http3_per_slot("127.0.0.1:0".parse().unwrap(), n as usize).unwrap();
        let addr = sockets[0].local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let threads = sockets
            .into_iter()
            .zip(Slot::group(n))
            .map(|(socket, slot)| {
                let stop = stop.clone();
                let tls = pki.server();
                std::thread::Builder::new()
                    .name(format!("slot-{}", slot.id().get()))
                    .spawn(move || {
                        rt::block_on(async move {
                            let stopped = async {
                                while !stop.load(Ordering::Relaxed) {
                                    rt::sleep(Duration::from_millis(5)).await;
                                }
                            };
                            Server::builder()
                                .tls_config(tls)
                                .unwrap()
                                .slot(&slot)
                                .add_service(Where {
                                    slot: slot.id().get(),
                                })
                                .serve_http3_with_socket(socket, stopped)
                                .await
                                .unwrap();
                        });
                    })
                    .unwrap()
            })
            .collect();
        PerSlot {
            addr,
            stop,
            threads,
        }
    }

    fn stop(self) {
        self.stop.store(true, Ordering::Relaxed);
        for thread in self.threads {
            thread.join().unwrap();
        }
    }
}

/// A NAT in front of the client, run by tasks on this slot: it forwards the
/// client's datagrams to the server from an outside socket, and the server's
/// replies back. `rebind` moves it to a new outside socket (a new source
/// port), dropping the old mapping, as a NAT whose mapping expired does.
///
/// Its tasks end on their own, each woken by a datagram once its socket is
/// retired, rather than being cancelled mid-receive.
struct Nat {
    /// Where the client sends.
    inside: SocketAddr,
    state: Rc<NatState>,
    outbound: rt::JoinHandle<()>,
}

struct NatState {
    inside: UdpSocket,
    server: SocketAddr,
    /// The client's address, once it has sent.
    client: Cell<Option<SocketAddr>>,
    /// How many client addresses it has seen: a new one for each new
    /// connection the client dials, from a new socket.
    clients: Cell<usize>,
    /// The current outside socket, and its generation; a reply task whose
    /// generation is past ends. `u64::MAX` once the NAT stops.
    outside: RefCell<(Rc<UdpSocket>, u64)>,
}

impl Nat {
    async fn start(server: SocketAddr) -> Nat {
        let inside = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let addr = inside.local_addr().unwrap();
        let outside = Rc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let state = Rc::new(NatState {
            inside,
            server,
            client: Cell::new(None),
            clients: Cell::new(0),
            outside: RefCell::new((outside, 0)),
        });
        state.relay_replies();
        let outbound = rt::spawn({
            let state = state.clone();
            async move {
                let mut buf = vec![0u8; 65536];
                loop {
                    let compio::BufResult(result, back) = state.inside.recv_from(buf).await;
                    buf = back;
                    let (outside, generation) = state.outside.borrow().clone();
                    if generation == u64::MAX {
                        return;
                    }
                    let Ok((n, from)) = result else { return };
                    // A source becomes the client by sending a client Initial: a long
                    // header, padded to at least 1,200 bytes (RFC 9000 14.1). Other
                    // datagrams from other sources are strays: another process's
                    // QUIC packets to a port this socket was given after they
                    // freed it (#191). They are neither relayed nor counted.
                    if state.client.get() != Some(from) {
                        let initial = n >= 1200 && buf[0] & 0x80 != 0;
                        if !initial {
                            continue;
                        }
                        state.client.set(Some(from));
                        state.clients.set(state.clients.get() + 1);
                    }
                    let _ = outside.send_to(buf[..n].to_vec(), state.server).await;
                }
            }
        });
        Nat {
            inside: addr,
            state,
            outbound,
        }
    }

    /// Moves to a new outside port; later datagrams come from it, and the
    /// old port's replies are dropped.
    async fn rebind(&self) {
        let outside = Rc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let old = {
            let mut current = self.state.outside.borrow_mut();
            let old = current.0.clone();
            *current = (outside.clone(), current.1 + 1);
            old
        };
        self.state.relay_replies();
        // Wakes the old reply task, which sees its generation is past.
        poke(&outside, &old).await;
    }

    /// Ends both tasks and waits for them. Returns how many client
    /// addresses it saw.
    async fn stop(self) -> usize {
        let outside = {
            let mut current = self.state.outside.borrow_mut();
            current.1 = u64::MAX;
            current.0.clone()
        };
        poke(&outside, &self.state.inside).await;
        poke(&self.state.inside, &outside).await;
        self.outbound.await.unwrap();
        self.state.clients.get()
    }
}

/// Sends one byte from `from` to `to`.
async fn poke(from: &UdpSocket, to: &UdpSocket) {
    let to = to.local_addr().unwrap();
    from.send_to(vec![0u8], to).await.0.unwrap();
}

impl NatState {
    /// Relays the replies to the current outside socket back to the client,
    /// until that socket is retired.
    fn relay_replies(self: &Rc<Self>) {
        let (outside, generation) = self.outside.borrow().clone();
        let state = self.clone();
        rt::spawn(async move {
            let mut buf = vec![0u8; 65536];
            loop {
                let compio::BufResult(result, back) = outside.recv_from(buf).await;
                buf = back;
                if state.outside.borrow().1 != generation {
                    return;
                }
                let Ok((n, _)) = result else { return };
                if let Some(client) = state.client.get() {
                    let _ = state.inside.send_to(buf[..n].to_vec(), client).await;
                }
            }
        })
        .detach();
    }
}

/// Calls `addr` through a NAT that moves to a new source port 16 times, and
/// checks every call runs on the slot the first one ran on, over the one
/// connection (QUIC migrates it to each new address), with its handler
/// seeing the client's address of the moment.
async fn calls_survive_rebinding(addr: SocketAddr, pki: &certs::Pki) {
    let nat = Nat::start(addr).await;
    let endpoint = Endpoint::from_shared(format!("https://{}", nat.inside))
        .unwrap()
        .http3(true)
        .tls_config(pki.client())
        .unwrap();
    let client = Client::new(endpoint.connect_lazy());
    let call = || async {
        let mut req = Request::new(Msg::default());
        req.set_timeout(Duration::from_secs(3));
        client
            .unary(req, "/test.Where/Where", Codec::default())
            .await
            .map(|reply| reply.into_inner())
    };
    let first = call().await.unwrap();
    let mut port = first.port;
    for rebinding in 1..=16 {
        // Lets the server validate the path the last call moved it to
        // before the next rebind. A validation that times out (3 PTOs,
        // a few ms on loopback, easy to miss on a loaded machine) trips
        // a debug assertion in quinn-proto 0.11.19: it restores the old
        // path without re-arming its loss-detection timer
        // (quinn-rs/quinn#2658, fixed on quinn's main by #2660).
        // TODO: remove once a quinn-proto release has #2660.
        rt::sleep(Duration::from_millis(100)).await;
        nat.rebind().await;
        let reply = call()
            .await
            .unwrap_or_else(|e| panic!("call after rebinding {rebinding} failed: {e:?}"));
        assert_eq!(reply.slot, first.slot, "the connection moved slots");
        assert_ne!(
            reply.port, port,
            "the handler sees the client's new address"
        );
        port = reply.port;
    }
    client.inner().close();
    assert_eq!(nat.stop().await, 1, "one connection, never dialed again");
}

/// Sockets from `bind_http3_per_slot`, each served by hand on its slot: a
/// client behind a NAT keeps its connection across 16 rebindings, and its
/// calls keep running on the slot that accepted the connection. compio
/// only: `PerSlot` starts threads.
#[test]
fn http3_survives_nat_rebinding_on_a_per_slot_server() {
    rt::test(|| async {
        let pki = certs::Pki::new();
        let server = PerSlot::start(4, &pki);
        calls_survive_rebinding(server.addr, &pki).await;
        server.stop();
    });
}

/// The same through `PerSlot` with `Server::http3(true)`, which steers by default.
#[test]
fn serve_per_slot_http3_survives_nat_rebinding() {
    rt::test(|| {
        common::with_slots(4, async {
            // Made in the run: every run of a seed draws the same entropy.
            let pki = certs::Pki::new();
            let tls = pki.server();
            let server = server::PerSlot::new(4)
                .serve(move |slot| {
                    [Server::builder()
                        .listen("127.0.0.1:0".parse().unwrap())
                        .http3(true)
                        .tls_config(tls.clone())
                        .unwrap()
                        .add_service(Where {
                            slot: slot.id().get(),
                        })]
                })
                .unwrap();
            calls_survive_rebinding(server.local_addr().unwrap(), &pki).await;
            server.shutdown();
            server.wait().await.unwrap();
        })
    });
}

/// One server on one UDP socket, no reuseport group and no steering:
/// QUIC's own migration keeps the connection across 16 client address
/// changes, validating each new path, and its handlers see each new
/// address.
#[test]
fn a_single_socket_server_follows_a_migrating_client() {
    rt::test(|| async {
        let pki = certs::Pki::new();
        let stop = Rc::new(Cell::new(false));
        let stopped = {
            let stop = stop.clone();
            async move {
                while !stop.get() {
                    rt::sleep(Duration::from_millis(5)).await;
                }
            }
        };
        let router = Server::builder()
            .tls_config(pki.server())
            .unwrap()
            .add_service(Where { slot: 0 });
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let addr = socket.local_addr().unwrap();
        let serving = rt::spawn(router.serve_http3_with_socket(socket, stopped));
        calls_survive_rebinding(addr, &pki).await;
        stop.set(true);
        serving.await.unwrap().unwrap();
    });
}
