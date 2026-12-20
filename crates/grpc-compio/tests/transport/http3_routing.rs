//! Core routing over HTTP/3: a call that arrives on a core that doesn't own
//! its route key runs on the owner core. Its QUIC connection stays on the
//! accepting core, which relays the stream, and the response names the owner
//! core. On compio only: its cores are OS threads, which compio-sim doesn't
//! simulate.

#![cfg(not(compio_sim))]

use crate::certs;
use crate::common::placements::{HashPlacement, shard_router};

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::StreamExt;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::routing::Core;
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::transport::ClientTlsConfig;
use grpc_compio::{Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// Who answered: `core/thread`.
    #[prost(string, tag = "1")]
    text: String,
    #[prost(int64, tag = "2")]
    value: i64,
    #[prost(bytes = "vec", tag = "3")]
    pad: Vec<u8>,
}

type Codec = ProstCodec<Msg, Msg>;

/// Answers name the core and thread that ran them.
struct Shard {
    core: u32,
}

impl NamedService for Shard {
    const NAME: &'static str = "test.Shard";
}

fn who(core: u32) -> String {
    let thread = std::thread::current().name().unwrap_or("?").to_owned();
    format!("{core}/{thread}")
}

impl Service for Shard {
    async fn call(&self, call: Call) -> Status {
        let core = self.core;
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            "/test.Shard/Where" => {
                grpc.unary(call, move |req| async move {
                    Ok(Response::new(Msg {
                        text: who(core),
                        ..req.into_inner()
                    }))
                })
                .await
            }
            "/test.Shard/Echo" => {
                grpc.streaming(call, move |req| async move {
                    let s: Streaming<Msg> = req.into_inner();
                    Ok(Response::new(s.map(move |m| {
                        m.map(|m| Msg {
                            text: who(core),
                            ..m
                        })
                    })))
                })
                .await
            }
            "/test.Shard/Sum" => {
                grpc.client_streaming(call, move |req| async move {
                    let mut s: Streaming<Msg> = req.into_inner();
                    let (mut sum, mut bytes) = (0, 0);
                    while let Some(m) = s.message().await? {
                        sum += m.value;
                        bytes += m.pad.len();
                    }
                    Ok(Response::new(Msg {
                        text: who(core),
                        value: sum,
                        pad: vec![0; bytes.min(1 << 20)],
                    }))
                })
                .await
            }
            _ => Status::unimplemented("no such method"),
        }
    }
}

/// The calls every core's observer saw start: the core, and whether the
/// call was handed off to it.
type Log = Arc<Mutex<Vec<(u32, bool)>>>;

/// Logs each call it sees start.
struct Starts {
    core: u32,
    log: Log,
}

struct NoSpan;

impl CallSpan for NoSpan {
    fn on_end(self, _status: &Status, _elapsed: Duration) {}
}

impl CallObserver for Starts {
    type Span = NoSpan;

    fn on_start(&self, call: &CallInfo<'_>) -> NoSpan {
        self.log
            .lock()
            .unwrap()
            .push((self.core, call.is_handed_off()));
        NoSpan
    }
}

/// `n` cores on threads, each serving HTTP/3 on its own UDP port.
struct Cluster {
    addrs: Vec<SocketAddr>,
    client_tls: ClientTlsConfig,
    /// Each call the observers saw start: its core, and whether it was
    /// handed off.
    started: Log,
    stop: Arc<AtomicBool>,
    threads: Vec<std::thread::JoinHandle<()>>,
}

impl Cluster {
    fn start(n: u32) -> Cluster {
        Cluster::start_with(n, 0)
    }

    /// Starts `n` cores, each with `early` datagrams already queued on its
    /// socket when it starts serving.
    fn start_with(n: u32, early: usize) -> Cluster {
        let pki = certs::Pki::new();
        let started = Log::default();
        let stop = Arc::new(AtomicBool::new(false));
        let (tx, rx) = std::sync::mpsc::channel();
        let threads = Core::group(n)
            .map(|routed| {
                let core = routed.id().get();
                let (stop, tx, started) = (stop.clone(), tx.clone(), started.clone());
                let server_tls = pki.server();
                std::thread::Builder::new()
                    .name(format!("core-{core}"))
                    .spawn(move || {
                        rt::block_on(async move {
                            let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
                            let sender = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
                            for i in 0..early {
                                let to = socket.local_addr().unwrap();
                                sender.send_to(&[i as u8; 1200], to).unwrap();
                            }
                            tx.send((core, socket.local_addr().unwrap())).unwrap();
                            let mut server = Server::builder()
                                .tls_config(server_tls)
                                .unwrap()
                                .observer(Starts { core, log: started })
                                .core(&routed)
                                .route_by(HashPlacement::new(n), shard_router);
                            let stopped = async {
                                while !stop.load(Ordering::Relaxed) {
                                    rt::sleep(Duration::from_millis(5)).await;
                                }
                            };
                            server
                                .add_service(Shard { core })
                                .serve_http3_with_socket(socket, stopped)
                                .await
                                .unwrap();
                        });
                    })
                    .unwrap()
            })
            .collect();
        let mut addrs = vec![None; n as usize];
        for _ in 0..n {
            let (core, addr) = rx.recv().unwrap();
            addrs[core as usize] = Some(addr);
        }
        Cluster {
            addrs: addrs.into_iter().map(Option::unwrap).collect(),
            client_tls: pki.client(),
            started,
            stop,
            threads,
        }
    }

    fn client(&self, core: u32) -> Client<Channel> {
        let endpoint = Endpoint::from_shared(format!("https://{}", self.addrs[core as usize]))
            .unwrap()
            .http3(true)
            .tls_config(self.client_tls.clone())
            .unwrap();
        Client::new(endpoint.connect_lazy())
    }

    fn stop(self) {
        self.stop.store(true, Ordering::Relaxed);
        for thread in self.threads {
            thread.join().unwrap();
        }
    }
}

fn keyed<T>(message: T, key: u64) -> Request<T> {
    let mut req = Request::new(message);
    req.metadata_mut()
        .insert("shard-id", key.to_string().parse().unwrap());
    req
}

fn assert_from(text: &str, core: u32) {
    assert_eq!(text, format!("{core}/core-{core}"), "answered by {text}");
}

#[test]
fn http3_calls_run_on_their_owner_core() {
    let n = 3;
    let cluster = Cluster::start(n);
    let placement = HashPlacement::new(n);
    rt::block_on(async {
        for accepting in 0..n {
            let c = cluster.client(accepting);
            for owner in 0..n {
                let key = placement.key_on(owner);
                let reply = c
                    .unary(
                        keyed(Msg::default(), key),
                        "/test.Shard/Where",
                        Codec::default(),
                    )
                    .await
                    .unwrap();
                // The response names the owner core, over HTTP/3 too.
                let hint = reply.metadata().get("compio-owner-core").unwrap();
                assert_eq!(hint.to_str().unwrap(), owner.to_string());
                assert_from(&reply.into_inner().text, owner);
            }
            c.inner().close();
        }
    });
    cluster.stop();
}

#[test]
fn http3_streams_cross_the_hop_both_ways() {
    let n = 2;
    let cluster = Cluster::start(n);
    let placement = HashPlacement::new(n);
    let key = placement.key_on(1);
    rt::block_on(async {
        let c = cluster.client(0);
        // Bidirectional: each message comes back from the owner.
        let input = futures_util::stream::iter((0..5).map(|value| Msg {
            value,
            ..Msg::default()
        }));
        let replies = c
            .streaming(keyed(input, key), "/test.Shard/Echo", Codec::default())
            .await
            .unwrap()
            .into_inner();
        let replies: Vec<Msg> = replies.map(Result::unwrap).collect().await;
        assert_eq!(replies.len(), 5);
        for (i, reply) in replies.iter().enumerate() {
            assert_eq!(reply.value, i as i64);
            assert_from(&reply.text, 1);
        }
        // Client streaming, well past the stream windows both ways: flow
        // control holds through the relay.
        let input = futures_util::stream::iter((1..=64).map(|value| Msg {
            value,
            pad: vec![7; 32 * 1024],
            ..Msg::default()
        }));
        let reply = c
            .client_streaming(keyed(input, key), "/test.Shard/Sum", Codec::default())
            .await
            .unwrap()
            .into_inner();
        assert_from(&reply.text, 1);
        assert_eq!(reply.value, 64 * 65 / 2);
        assert_eq!(reply.pad.len(), 1 << 20);
        c.inner().close();
    });
    cluster.stop();
}

/// Datagrams that reach a core's socket before it serves (a client retrying
/// a restarting server) don't take the core down. On macOS and FreeBSD such
/// datagrams carry no control messages, and compio-io panics reading them
/// unless the server drops them first. Linux attaches control messages on
/// read, so this passes there either way.
#[test]
fn http3_serves_after_datagrams_queued_before_start() {
    let n = 2;
    let cluster = Cluster::start_with(n, 4);
    let placement = HashPlacement::new(n);
    rt::block_on(async {
        for accepting in 0..n {
            let c = cluster.client(accepting);
            let key = placement.key_on(accepting);
            let reply = c
                .unary(
                    keyed(Msg::default(), key),
                    "/test.Shard/Where",
                    Codec::default(),
                )
                .await
                .unwrap();
            assert_from(&reply.into_inner().text, accepting);
            c.inner().close();
        }
    });
    cluster.stop();
}

/// The owner core's observer reports a call another core accepted over
/// HTTP/3 as handed off, and a call served where it arrived as not.
#[test]
fn http3_handed_off_calls_are_reported_on_their_owner_core() {
    let n = 2;
    let cluster = Cluster::start(n);
    let placement = HashPlacement::new(n);
    rt::block_on(async {
        let c = cluster.client(0);
        for (owner, handed_off) in [(0, false), (1, true)] {
            cluster.started.lock().unwrap().clear();
            let key = placement.key_on(owner);
            c.unary(
                keyed(Msg::default(), key),
                "/test.Shard/Where",
                Codec::default(),
            )
            .await
            .unwrap();
            let started = cluster.started.lock().unwrap().clone();
            assert_eq!(started, [(owner, handed_off)], "owner {owner}");
        }
        c.inner().close();
    });
    cluster.stop();
}
