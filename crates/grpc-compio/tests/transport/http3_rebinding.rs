//! NAT rebinding over HTTP/3 on a per-core server: every core serves its own
//! UDP socket on one port (`SO_REUSEPORT`). When a client's NAT gives it a
//! new source port, the kernel would hash the new address to any core's
//! socket; the steering program sends the datagrams to the core named in
//! their connection ID instead, so the connection keeps working. Linux only
//! (the program is Linux's), and compio only: the deterministic runtime has
//! no UDP.

#![cfg(all(target_os = "linux", not(compio_sim)))]

use crate::certs;

use std::net::{SocketAddr, UdpSocket};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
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

/// `n` cores serving HTTP/3 on one UDP port, one `SO_REUSEPORT` socket each.
struct PerCore {
    addr: SocketAddr,
    stop: Arc<AtomicBool>,
    threads: Vec<std::thread::JoinHandle<()>>,
}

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

/// A NAT in front of the client: it forwards the client's datagrams to the
/// server from an outside socket, and the server's replies back. `rebind`
/// moves it to a new outside socket (a new source port), dropping the old
/// mapping, as a NAT whose mapping expired does.
struct Nat {
    /// Where the client sends.
    inside: SocketAddr,
    generation: Arc<AtomicUsize>,
    stop: Arc<AtomicBool>,
    thread: std::thread::JoinHandle<()>,
}

impl Nat {
    fn start(server: SocketAddr) -> Nat {
        let inside = UdpSocket::bind("127.0.0.1:0").unwrap();
        inside.set_nonblocking(true).unwrap();
        let addr = inside.local_addr().unwrap();
        let generation = Arc::new(AtomicUsize::new(0));
        let stop = Arc::new(AtomicBool::new(false));
        let thread = {
            let (generation, stop) = (generation.clone(), stop.clone());
            std::thread::spawn(move || {
                let outside_socket = || {
                    let socket = UdpSocket::bind("127.0.0.1:0").unwrap();
                    socket.set_nonblocking(true).unwrap();
                    socket
                };
                let mut outside = outside_socket();
                let mut seen = 0;
                let mut client = None;
                let mut buf = [0; 65536];
                while !stop.load(Ordering::Relaxed) {
                    let now = generation.load(Ordering::Relaxed);
                    if now != seen {
                        seen = now;
                        outside = outside_socket();
                    }
                    let mut idle = true;
                    while let Ok((n, from)) = inside.recv_from(&mut buf) {
                        client = Some(from);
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
        Nat {
            inside: addr,
            generation,
            stop,
            thread,
        }
    }

    /// Moves to a new outside port; later datagrams come from it.
    fn rebind(&self) {
        self.generation.fetch_add(1, Ordering::Relaxed);
    }

    fn stop(self) {
        self.stop.store(true, Ordering::Relaxed);
        self.thread.join().unwrap();
    }
}

/// Calls `addr` through a NAT that moves to a new source port 16 times, and
/// checks every call runs on the core the first one ran on.
fn calls_survive_rebinding(addr: SocketAddr, pki: &certs::Pki) {
    let nat = Nat::start(addr);
    rt::block_on(async {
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
            nat.rebind();
            let core = call()
                .await
                .unwrap_or_else(|e| panic!("call after rebinding {rebinding} failed: {e:?}"));
            assert_eq!(core, first, "the connection moved cores");
        }
        client.inner().close();
    });
    nat.stop();
}

/// Sockets from `bind_http3_per_core`, each served by hand on its core: a
/// client behind a NAT keeps its connection across 16 rebindings, and its
/// calls keep running on the core that accepted the connection.
#[test]
fn http3_survives_nat_rebinding_on_a_per_core_server() {
    let pki = certs::Pki::new();
    let server = PerCore::start(4, &pki);
    calls_survive_rebinding(server.addr, &pki);
    server.stop();
}

/// The same through `serve_per_core_http3`, which steers by default.
#[test]
fn serve_per_core_http3_survives_nat_rebinding() {
    let pki = certs::Pki::new();
    let tls = pki.server();
    let server = server::serve_per_core_http3(4, "127.0.0.1:0".parse().unwrap(), move |core| {
        Server::builder()
            .tls_config(tls.clone())
            .unwrap()
            .add_service(Where {
                core: core.id().get(),
            })
    })
    .unwrap();
    calls_survive_rebinding(server.local_addr().unwrap(), &pki);
    server.shutdown();
    server.join().unwrap();
}
