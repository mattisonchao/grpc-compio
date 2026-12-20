//! Core routing over HTTP/3: a call that arrives on a core that doesn't own
//! its route key runs on the owner core. Its QUIC connection stays on the
//! accepting core, which relays the stream, and the response names the owner
//! core. Each core is a thread on compio, and a core of one simulated
//! process on compio-sim.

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
use grpc_compio::transport::{ClientTlsConfig, ServerTlsConfig};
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

/// Answers name the core and the thread (or simulated core) that ran them.
struct Shard {
    core: u32,
}

impl NamedService for Shard {
    const NAME: &'static str = "test.Shard";
}

fn who(core: u32) -> String {
    #[cfg(not(compio_sim))]
    let ran_on = std::thread::current().name().unwrap_or("?").to_owned();
    // The cores of a simulated process share one thread: name the core.
    #[cfg(compio_sim)]
    let ran_on = match compio_sim::process::core_index() {
        Some(index) => format!("core-{index}"),
        None => "?".to_owned(),
    };
    format!("{core}/{ran_on}")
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

/// `n` cores, each serving HTTP/3 on its own UDP port: threads on compio,
/// the cores of one process on compio-sim.
struct Cluster {
    addrs: Vec<SocketAddr>,
    client_tls: ClientTlsConfig,
    /// Each call the observers saw start: its core, and whether it was
    /// handed off.
    started: Log,
    stop: Arc<AtomicBool>,
    #[cfg(not(compio_sim))]
    threads: Vec<std::thread::JoinHandle<()>>,
    #[cfg(compio_sim)]
    process: crate::common::Host<()>,
}

/// Core `routed` of a cluster of `n`: binds its socket, queues `early`
/// datagrams on it, reports its address to `bound`, then serves until
/// `stop`.
async fn serve_core(
    routed: Core,
    n: u32,
    early: usize,
    server_tls: ServerTlsConfig,
    started: Log,
    stop: Arc<AtomicBool>,
    bound: std::sync::mpsc::Sender<(u32, SocketAddr)>,
) {
    let core = routed.id().get();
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
    let server = server.add_service(Shard { core });
    #[cfg(not(compio_sim))]
    {
        let socket = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let sender = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        let to = socket.local_addr().unwrap();
        for i in 0..early {
            sender.send_to(&[i as u8; 1200], to).unwrap();
        }
        bound.send((core, to)).unwrap();
        server
            .serve_http3_with_socket(socket, stopped)
            .await
            .unwrap();
    }
    // Bound to every address of the process's machine: the test's client
    // reaches it at the machine's address.
    #[cfg(compio_sim)]
    {
        let socket = compio::net::UdpSocket::bind("0.0.0.0:0").await.unwrap();
        let sender = compio::net::UdpSocket::bind("0.0.0.0:0").await.unwrap();
        let port = socket.local_addr().unwrap().port();
        for i in 0..early {
            let to = SocketAddr::from(([127, 0, 0, 1], port));
            sender.send_to(vec![i as u8; 1200], to).await.0.unwrap();
        }
        let machine = compio_sim::process::current().unwrap().machine();
        bound
            .send((core, SocketAddr::new(machine.ip(), port)))
            .unwrap();
        server
            .serve_http3_with_compio_socket(socket, stopped)
            .await
            .unwrap();
    }
}

impl Cluster {
    async fn start(n: u32) -> Cluster {
        Cluster::start_with(n, 0).await
    }

    /// Starts `n` cores, each with `early` datagrams already queued on its
    /// socket when it starts serving.
    async fn start_with(n: u32, early: usize) -> Cluster {
        let pki = certs::Pki::new();
        let started = Log::default();
        let stop = Arc::new(AtomicBool::new(false));
        let (tx, rx) = std::sync::mpsc::channel();
        #[cfg(not(compio_sim))]
        let threads = Core::group(n)
            .map(|routed| {
                let (server_tls, started, stop, tx) =
                    (pki.server(), started.clone(), stop.clone(), tx.clone());
                std::thread::Builder::new()
                    .name(format!("core-{}", routed.id().get()))
                    .spawn(move || {
                        rt::block_on(serve_core(routed, n, early, server_tls, started, stop, tx));
                    })
                    .unwrap()
            })
            .collect();
        #[cfg(compio_sim)]
        let process = crate::common::on_cores(
            "cluster",
            Core::group(n)
                .map(|routed| {
                    let (server_tls, started, stop, tx) =
                        (pki.server(), started.clone(), stop.clone(), tx.clone());
                    serve_core(routed, n, early, server_tls, started, stop, tx)
                })
                .collect(),
        );
        let mut addrs = vec![None; n as usize];
        let mut reported = 0;
        while reported < n {
            match rx.try_recv() {
                Ok((core, addr)) => {
                    addrs[core as usize] = Some(addr);
                    reported += 1;
                }
                Err(_) => rt::sleep(Duration::from_millis(1)).await,
            }
        }
        Cluster {
            addrs: addrs.into_iter().map(Option::unwrap).collect(),
            // On compio-sim the client dials the machine's address, which
            // the certificate doesn't name.
            client_tls: pki.client().domain_name("localhost"),
            started,
            stop,
            #[cfg(not(compio_sim))]
            threads,
            #[cfg(compio_sim)]
            process,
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

    async fn stop(self) {
        self.stop.store(true, Ordering::Relaxed);
        #[cfg(not(compio_sim))]
        for thread in self.threads {
            // Join off the test's runtime, which the client may still use.
            while !thread.is_finished() {
                rt::sleep(Duration::from_millis(1)).await;
            }
            thread.join().unwrap();
        }
        #[cfg(compio_sim)]
        self.process.join().await;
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
    rt::test(|| async {
        let n = 3;
        let cluster = Cluster::start(n).await;
        let placement = HashPlacement::new(n);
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
        cluster.stop().await;
    });
}

#[test]
fn http3_streams_cross_the_hop_both_ways() {
    rt::test(|| async {
        let n = 2;
        let cluster = Cluster::start(n).await;
        let placement = HashPlacement::new(n);
        let key = placement.key_on(1);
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
        cluster.stop().await;
    });
}

/// Datagrams that reach a core's socket before it serves (a client retrying
/// a restarting server) don't take the core down. On macOS and FreeBSD such
/// datagrams carry no control messages, and compio-io panics reading them
/// unless the server drops them first. Linux (and compio-sim, which follows
/// it) attaches control messages on read, so this passes there either way.
#[test]
fn http3_serves_after_datagrams_queued_before_start() {
    rt::test(|| async {
        let n = 2;
        let cluster = Cluster::start_with(n, 4).await;
        let placement = HashPlacement::new(n);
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
        cluster.stop().await;
    });
}

/// The owner core's observer reports a call another core accepted over
/// HTTP/3 as handed off, and a call served where it arrived as not.
#[test]
fn http3_handed_off_calls_are_reported_on_their_owner_core() {
    rt::test(|| async {
        let n = 2;
        let cluster = Cluster::start(n).await;
        let placement = HashPlacement::new(n);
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
        cluster.stop().await;
    });
}
