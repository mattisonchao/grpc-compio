//! Slot routing over HTTP/3: a call that arrives on a slot that doesn't own its
//! route key runs on the owner slot. Its QUIC connection stays on the accepting
//! slot, which relays the stream, and the response names the owner slot. Each
//! slot is a thread.

use crate::certs;
use crate::common::placements::{HashPlacement, shard_router};

use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use futures_util::StreamExt;
use grpc_compio::BoxError;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::{ProstCodec, Streaming};
use grpc_compio::routing::{Placement, Route, RouteRequest, SlotId};
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service, Slots, SlotsHandle};
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::transport::ClientTlsConfig;
use grpc_compio::{Request, Response, Status};

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// Who answered: `slot/thread`.
    #[prost(string, tag = "1")]
    text: String,
    #[prost(int64, tag = "2")]
    value: i64,
    #[prost(bytes = "vec", tag = "3")]
    pad: Vec<u8>,
}

type Codec = ProstCodec<Msg, Msg>;

/// Answers name the slot and the thread that ran them.
struct Shard {
    slot: u32,
}

impl NamedService for Shard {
    const NAME: &'static str = "test.Shard";
}

fn who(slot: u32) -> String {
    let ran_on = std::thread::current().name().unwrap_or("?").to_owned();
    format!("{slot}/{ran_on}")
}

impl Service for Shard {
    async fn call(&self, call: Call) -> Status {
        let slot = self.slot;
        let mut grpc = Grpc::new(Codec::default());
        match call.path() {
            "/test.Shard/Where" => {
                grpc.unary(call, move |req| async move {
                    Ok(Response::new(Msg {
                        text: who(slot),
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
                            text: who(slot),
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
                        text: who(slot),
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

/// The calls every slot's observer saw start: the slot, and whether the
/// call was handed off to it.
type Log = Arc<Mutex<Vec<(u32, bool)>>>;

/// Logs each call it sees start.
struct Starts {
    slot: u32,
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
            .push((self.slot, call.is_handed_off()));
        NoSpan
    }
}

/// `n` slots, each serving HTTP/3 on its own UDP port.
struct Cluster {
    addrs: Vec<SocketAddr>,
    client_tls: ClientTlsConfig,
    /// Each call the observers saw start: its slot, and whether it was
    /// handed off.
    started: Log,
    slots: SlotsHandle,
}

/// A socket with `early` datagrams queued on it.
fn socket_with(early: usize) -> std::io::Result<std::net::UdpSocket> {
    let socket = std::net::UdpSocket::bind("127.0.0.1:0")?;
    let sender = std::net::UdpSocket::bind("127.0.0.1:0")?;
    for i in 0..early {
        sender.send_to(&[i as u8; 1200], socket.local_addr()?)?;
    }
    Ok(socket)
}

impl Cluster {
    async fn start(n: u32) -> Cluster {
        Cluster::start_with(n, 0).await
    }

    /// Starts `n` slots, each with `early` datagrams already queued on its
    /// socket when it starts serving.
    async fn start_with(n: u32, early: usize) -> Cluster {
        Cluster::start_routed(n, early, shard_router).await
    }

    /// As [`start_with`](Self::start_with), routing by `router`.
    async fn start_routed(n: u32, early: usize, router: fn(&RouteRequest<'_>) -> Route) -> Cluster {
        Cluster::start_configured(n, early, router, |server| server).await
    }

    /// As [`start_routed`](Self::start_routed), with `configure` applied
    /// to each slot's server first.
    async fn start_configured(
        n: u32,
        early: usize,
        router: fn(&RouteRequest<'_>) -> Route,
        configure: fn(Server) -> Server,
    ) -> Cluster {
        Cluster::start_placed(n, early, router, configure, move |_| HashPlacement::new(n)).await
    }

    /// As [`start_configured`](Self::start_configured), with each slot's
    /// placement made by `place`.
    async fn start_placed<P: Placement>(
        n: u32,
        early: usize,
        router: fn(&RouteRequest<'_>) -> Route,
        configure: fn(Server) -> Server,
        place: impl Fn(SlotId) -> P + Send + Sync + 'static,
    ) -> Cluster {
        let pki = certs::Pki::new();
        let started = Log::default();
        let (tx, rx) = std::sync::mpsc::channel();
        let (server_tls, log) = (pki.server(), started.clone());
        let slots = Slots::new("slot", n as usize)
            .add_server(move |routed| {
                let slot = routed.id().get();
                let socket = socket_with(early)?;
                tx.send((slot, socket.local_addr()?))?;
                let server = configure(Server::builder())
                    .http3_socket(socket)
                    .tls_config(server_tls.clone())?
                    .observer(Starts {
                        slot,
                        log: log.clone(),
                    })
                    .route_by(place(routed.id()), router)
                    .add_service(Shard { slot });
                Ok::<_, BoxError>(server)
            })
            .serve();
        slots.ready().await.unwrap();
        let mut addrs: Vec<(u32, SocketAddr)> = rx.try_iter().collect();
        addrs.sort_unstable();
        Cluster {
            addrs: addrs.into_iter().map(|(_, addr)| addr).collect(),
            client_tls: pki.client().domain_name("localhost"),
            started,
            slots,
        }
    }

    fn client(&self, slot: u32) -> Client<Channel> {
        let endpoint = Endpoint::from_shared(format!("https://{}", self.addrs[slot as usize]))
            .unwrap()
            .http3(true)
            .tls_config(self.client_tls.clone())
            .unwrap();
        Client::new(endpoint.connect_lazy())
    }

    async fn stop(self) {
        self.slots.shutdown();
        self.slots.await.unwrap();
    }
}

fn keyed<T>(message: T, key: u64) -> Request<T> {
    let mut req = Request::new(message);
    req.metadata_mut()
        .insert("shard-id", key.to_string().parse().unwrap());
    req
}

fn assert_from(text: &str, slot: u32) {
    assert_eq!(text, format!("{slot}/slot-{slot}"), "answered by {text}");
}

#[test]
fn http3_calls_run_on_their_owner_slot() {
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
                // The response names the owner slot, over HTTP/3 too.
                let hint = reply.metadata().get("compio-owner-slot").unwrap();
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

/// Datagrams that reach a slot's socket before it serves (a client retrying
/// a restarting server) don't take the slot down. On macOS and FreeBSD such
/// datagrams carry no control messages, and compio-io panics reading them
/// unless the server drops them first. Linux attaches control messages on
/// read, so this passes there either way.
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

/// The owner slot's observer reports a call another slot accepted over
/// HTTP/3 as handed off, and a call served where it arrived as not.
#[test]
fn http3_handed_off_calls_are_reported_on_their_owner_slot() {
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

mod by_message;
mod remote;
