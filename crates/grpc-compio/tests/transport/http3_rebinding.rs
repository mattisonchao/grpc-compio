//! NAT rebinding over HTTP/3 on a per-core server: every core serves its own
//! UDP socket on one port (`SO_REUSEPORT`). When a client's NAT gives it a
//! new source port, the kernel would hash the new address to any core's
//! socket; the steering program sends the datagrams to the core named in
//! their connection ID instead, so the connection keeps working. Linux only
//! (the program is Linux's). Under compio-sim, which runs the program too,
//! `serve_per_core_http3` serves on the cores of a simulated process.

#![cfg(target_os = "linux")]

use crate::certs;
use crate::common;

use std::cell::{Cell, RefCell};
use std::net::SocketAddr;
use std::rc::Rc;
#[cfg(not(compio_sim))]
use std::sync::{
    Arc,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;

use compio::net::UdpSocket;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
#[cfg(not(compio_sim))]
use grpc_compio::routing::Core;
use grpc_compio::rt;
use grpc_compio::server::{self, Server};
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::{Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// The core that answered.
    #[prost(uint32, tag = "1")]
    core: u32,
}

type Codec = ProstCodec<Msg, Msg>;

/// Answers with the core it runs on.
struct Where {
    core: u32,
}

impl NamedService for Where {
    const NAME: &'static str = "test.Where";
}

impl Service for Where {
    async fn call(&self, call: Call) -> Status {
        let core = self.core;
        Grpc::new(Codec::default())
            .unary(
                call,
                move |_req| async move { Ok(Response::new(Msg { core })) },
            )
            .await
    }
}

/// `n` cores serving HTTP/3 on one UDP port, one `SO_REUSEPORT` socket each,
/// each on its own thread.
#[cfg(not(compio_sim))]
struct PerCore {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    threads: Vec<std::thread::JoinHandle<()>>,
}

#[cfg(not(compio_sim))]
impl PerCore {
    fn start(n: u32, pki: &certs::Pki) -> PerCore {
        let sockets =
            server::bind_http3_per_core("127.0.0.1:0".parse().unwrap(), n as usize).unwrap();
        let addr = sockets[0].local_addr().unwrap();
        let stop = Arc::new(AtomicBool::new(false));
        let threads = sockets
            .into_iter()
            .zip(Core::group(n))
            .map(|(socket, core)| {
                let stop = stop.clone();
                let tls = pki.server();
                std::thread::Builder::new()
                    .name(format!("core-{}", core.id().get()))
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
                                .core(&core)
                                .add_service(Where {
                                    core: core.id().get(),
                                })
                                .serve_http3_with_socket(socket, stopped)
                                .await
                                .unwrap();
                        });
                    })
                    .unwrap()
            })
            .collect();
        PerCore {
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

/// A NAT in front of the client, run by tasks on this core: it forwards the
/// client's datagrams to the server from an outside socket, and the server's
/// replies back. `rebind` moves it to a new outside socket (a new source
/// port), dropping the old mapping, as a NAT whose mapping expired does.
///
/// Its tasks end on their own, each woken by a datagram once its socket is
/// retired, rather than being cancelled mid-receive: a socket dropped with a
/// receive in flight trips compio-sim#31.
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
                    state.client.set(Some(from));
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

    /// Ends both tasks and waits for them.
    async fn stop(self) {
        let outside = {
            let mut current = self.state.outside.borrow_mut();
            current.1 = u64::MAX;
            current.0.clone()
        };
        poke(&outside, &self.state.inside).await;
        poke(&self.state.inside, &outside).await;
        self.outbound.await.unwrap();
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
/// checks every call runs on the core the first one ran on.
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
            .map(|reply| reply.into_inner().core)
    };
    let first = call().await.unwrap();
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
        let core = call()
            .await
            .unwrap_or_else(|e| panic!("call after rebinding {rebinding} failed: {e:?}"));
        assert_eq!(core, first, "the connection moved cores");
    }
    client.inner().close();
    nat.stop().await;
}

/// Sockets from `bind_http3_per_core`, each served by hand on its core: a
/// client behind a NAT keeps its connection across 16 rebindings, and its
/// calls keep running on the core that accepted the connection. compio
/// only: `PerCore` starts threads.
#[cfg(not(compio_sim))]
#[test]
fn http3_survives_nat_rebinding_on_a_per_core_server() {
    rt::test(|| async {
        let pki = certs::Pki::new();
        let server = PerCore::start(4, &pki);
        calls_survive_rebinding(server.addr, &pki).await;
        server.stop();
    });
}

/// The same through `serve_per_core_http3`, which steers by default.
#[test]
fn serve_per_core_http3_survives_nat_rebinding() {
    rt::test(|| {
        common::with_cores(4, async {
            // Made in the run: every run of a seed draws the same entropy.
            let pki = certs::Pki::new();
            let tls = pki.server();
            let server =
                server::serve_per_core_http3(4, "127.0.0.1:0".parse().unwrap(), move |core| {
                    Server::builder()
                        .tls_config(tls.clone())
                        .unwrap()
                        .add_service(Where {
                            core: core.id().get(),
                        })
                })
                .unwrap();
            calls_survive_rebinding(server.local_addr().unwrap(), &pki).await;
            server.shutdown();
            server.wait().await.unwrap();
        })
    });
}
