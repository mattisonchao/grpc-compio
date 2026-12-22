//! HTTP/3 steering on a per-slot server (#27): `PerSlot` with `Server::http3(true)` gives
//! every slot its own UDP socket on one port, and the reuseport program
//! sends each datagram to the slot named in its connection ID. When the
//! client's NAT rebinds, its datagrams come from a new address, which the
//! kernel alone would hash to any slot; steering keeps the connection on
//! the slot that owns it, so it carries on.

use std::cell::Cell;
use std::collections::HashSet;
use std::fmt;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use compio_sim::machine;
use compio_sim::net::{Group, Rebinding, rebind_nat};
use compio_sim::process;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client, SlotAwareChannel};
use grpc_compio::codec::ProstCodec;
use grpc_compio::routing::Slot;
use grpc_compio::rt::sim::stress::{self, Kind, Stress};
use grpc_compio::rt::{self};
use grpc_compio::server::{Call, Grpc, NamedService, PerSlot, Server, Service};
use grpc_compio::transport::{ClientTlsConfig, ServerTlsConfig};
use grpc_compio::{Code, Request, Response, Status};

use crate::certs::Pki;
use crate::placements::{HashPlacement, shard_router};

/// The server's slots.
const SLOTS: usize = 4;

/// The server's port.
const PORT: u16 = 443;

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// The slot that answered.
    #[prost(uint32, tag = "1")]
    slot: u32,
    /// The client's address, as the handler saw it.
    #[prost(string, tag = "2")]
    peer: String,
}

type Codec = ProstCodec<Msg, Msg>;

/// Answers with the slot it runs on and the client's address.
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
            .unary(call, move |req: Request<Msg>| async move {
                let peer = req.remote_addr().map(|a| a.to_string()).unwrap_or_default();
                Ok(Response::new(Msg { slot, peer }))
            })
            .await
    }
}

/// The server's TLS handshakes, told apart by their client random: one per
/// QUIC connection, so a client that redials shows up as a new one.
#[derive(Default)]
struct Handshakes(Mutex<HashSet<Vec<u8>>>);

impl Handshakes {
    fn count(&self) -> usize {
        self.0.lock().unwrap().len()
    }
}

impl fmt::Debug for Handshakes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Handshakes({})", self.count())
    }
}

impl rustls::KeyLog for Handshakes {
    fn log(&self, _label: &str, client_random: &[u8], _secret: &[u8]) {
        self.0.lock().unwrap().insert(client_random.to_vec());
    }
}

/// The server's TLS: `pki`'s certificate, with every handshake counted in
/// `handshakes`.
fn counted_tls(pki: &Pki, handshakes: Arc<Handshakes>) -> ServerTlsConfig {
    // ring: grpc-compio's provider under the features this crate turns on
    // (`tls`, not `tls-aws-lc`), which installs no process default to
    // follow. rustls deprecated it for its lack of post-quantum keys.
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let mut config = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(pki.chain(), pki.key())
        .unwrap();
    config.key_log = handshakes;
    ServerTlsConfig::from_rustls(Arc::new(config))
}

/// A per-slot HTTP/3 server on its own machine, `SLOTS` slots, serving
/// [`Where`] and the stress service, steering as `steering` says, with
/// owners placed by [`HashPlacement`]. Returns its address.
fn start_server(pki: &Pki, handshakes: &Arc<Handshakes>, steering: bool) -> SocketAddr {
    let dc = machine::add_datacenter();
    let host = machine::add("h3", dc);
    let tls = counted_tls(pki, handshakes.clone());
    process::Builder::new("h3")
        .machine(host)
        .cores(SLOTS)
        .spawn(move || {
            let tls = tls.clone();
            async move {
                let addr = SocketAddr::from(([0, 0, 0, 0], PORT));
                let server = PerSlot::new(SLOTS)
                    .start(move |slot: Slot| {
                        [Server::builder()
                            .listen(addr)
                            .http3(true)
                            .tls_config(tls.clone())
                            .unwrap()
                            .http3_steering(steering)
                            .route_by(HashPlacement::new(slot.count()), shard_router)
                            .add_service(Where {
                                slot: slot.id().get(),
                            })
                            .add_service(stress::service())]
                    })
                    .await
                    .unwrap();
                server.wait().await.unwrap();
            }
        });
    SocketAddr::new(host.ip(), PORT)
}

/// An HTTP/3 endpoint for the server at `addr`.
fn endpoint(pki: &Pki, addr: SocketAddr) -> Endpoint {
    let tls: ClientTlsConfig = pki.client().domain_name("localhost");
    Endpoint::from_shared(format!("https://{addr}"))
        .unwrap()
        .http3(true)
        .tls_config(tls)
        .unwrap()
}

/// Which slot answers a call on `client`, and the client address it saw.
async fn where_(client: &Client<Channel>) -> Result<Msg, Status> {
    let reply = client
        .unary(
            Request::new(Msg::default()),
            "/test.Where/Where",
            Codec::default(),
        )
        .await?;
    Ok(reply.into_inner())
}

/// The first answer from the server, once it is up.
async fn first_answer(client: &Client<Channel>) -> Msg {
    let up = rt::timeout(Duration::from_secs(30), async {
        loop {
            if let Ok(answer) = where_(client).await {
                return answer;
            }
            rt::sleep(Duration::from_millis(50)).await;
        }
    });
    up.await.expect("the server answers")
}

/// A rebinding of the client's NAT, drawn from the seed: a new port, or a
/// new address (IPv4 either way: a change of family is a new path to QUIC,
/// not a rebinding). It first lets the last path settle: a path validation
/// that times out trips a debug assertion in quinn-proto 0.11
/// (`pto_time_and_space`, quinn#2658, fixed upstream but not released), as
/// in tests/transport/http3_rebinding.rs.
async fn rebind() {
    rt::sleep(Duration::from_millis(100)).await;
    let how = if compio_sim::rand::chance(0.5) {
        Rebinding::Port
    } else {
        Rebinding::Address
    };
    rebind_nat(Group::outside(), how);
}

/// One connection, owned by whichever slot the kernel hashed its first
/// Initial to, across NAT rebindings: every call succeeds, the client never
/// redials, the owner slot answers every call, and after each rebinding
/// the handler sees the client's new address, the same for the whole round.
#[test]
fn a_connection_stays_on_its_accepting_slot_across_nat_rebindings() {
    rt::test(|| async {
        let pki = Pki::new();
        let handshakes = Arc::new(Handshakes::default());
        let addr = start_server(&pki, &handshakes, true);
        let client = Client::new(endpoint(&pki, addr).connect_lazy());
        let first = first_answer(&client).await;
        let (owner, mut peer) = (first.slot, first.peer);
        let connections = handshakes.count();
        assert!(connections >= 1, "the server saw the handshake");
        for round in 0..8 {
            rebind().await;
            let mut seen = None;
            for call in 0..4 {
                let answer = where_(&client)
                    .await
                    .unwrap_or_else(|status| panic!("round {round}, call {call}: {status:?}"));
                assert_eq!(answer.slot, owner, "round {round}: the owner slot answers");
                match &seen {
                    None => {
                        assert_ne!(answer.peer, peer, "round {round}: a new client address");
                        seen = Some(answer.peer);
                    }
                    Some(now) => assert_eq!(&answer.peer, now, "round {round}: it stays"),
                }
            }
            peer = seen.unwrap();
        }
        assert_eq!(
            handshakes.count(),
            connections,
            "one connection carries every call"
        );
    });
}

/// Without steering, connection IDs are random and the kernel's hash spreads
/// datagrams over the slots (`Server::http3_steering(false)`): after a NAT
/// rebinding a connection's datagrams can land on a slot that doesn't own
/// it, and the connection is lost. The client recovers: a call that fails
/// does so as `Unavailable`, and calls succeed again on a new connection.
#[test]
fn without_steering_the_client_recovers_from_nat_rebindings() {
    rt::test(|| async {
        let pki = Pki::new();
        let handshakes = Arc::new(Handshakes::default());
        let addr = start_server(&pki, &handshakes, false);
        let client = Client::new(endpoint(&pki, addr).connect_lazy());
        first_answer(&client).await;
        for round in 0..8 {
            let connections = handshakes.count();
            let mut lost = 0;
            rebind().await;
            let recovered = rt::timeout(Duration::from_secs(120), async {
                loop {
                    match where_(&client).await {
                        Ok(_) => return,
                        Err(status) => {
                            assert_eq!(status.code(), Code::Unavailable, "round {round}");
                            lost += 1;
                            // A channel in transient failure fails calls
                            // at once until it reconnects: back off.
                            rt::sleep(Duration::from_millis(50)).await;
                        }
                    }
                }
            });
            recovered
                .await
                .unwrap_or_else(|_| panic!("round {round}: never recovered"));
            // A new handshake if and only if a call was lost: a rebinding
            // that lands on the owner slot's socket (1 in `SLOTS`) loses
            // nothing.
            if lost == 0 {
                assert_eq!(handshakes.count(), connections, "round {round}: no redial");
            } else {
                assert!(
                    handshakes.count() > connections,
                    "round {round}: a lost connection is redialed"
                );
            }
            compio_sim::sometimes!(lost > 0, "steering off: a rebinding loses the connection");
            compio_sim::sometimes!(lost == 0, "steering off: a rebinding lands on the owner");
        }
    });
}

/// Streams in flight while the NAT rebinds carry every message, in order.
/// The receiving side reads slowly (10 ms before each of 50 reads), so
/// every stream lasts at least 500 ms, and the NAT rebinds three times in
/// that span, each checked to land while the streams are still open.
///
/// Release builds only for now: a rebinding while the sender is blocked on
/// flow control migrates to a path with nothing in flight, which trips a
/// debug assertion in quinn-proto 0.11.19 (`pto_time_and_space`). This is
/// not quinn-rs/quinn#2658, whose fix (#2660) only re-arms the loss timer
/// when a failed validation restores the old path: `Connection::migrate()`
/// itself swaps in a new path without re-arming it, so a PTO armed for the
/// old path's packets fires with nothing in flight; still so on quinn's
/// main. The nightly sweep (`sim-shard --release`) runs it.
#[test]
#[cfg_attr(
    debug_assertions,
    ignore = "quinn-proto: Connection::migrate() does not re-arm the loss-detection timer \
              (not quinn-rs/quinn#2658, which #2660 fixes); debug assertion in pto_time_and_space: #183"
)]
fn streams_in_flight_carry_on_across_nat_rebindings() {
    rt::test(|| async {
        let pki = Pki::new();
        let handshakes = Arc::new(Handshakes::default());
        let addr = start_server(&pki, &handshakes, true);
        let channel = endpoint(&pki, addr).connect_lazy();
        first_answer(&Client::new(channel.clone())).await;
        let connections = handshakes.count();
        for kind in [Kind::Bidi, Kind::ClientStream, Kind::ServerStream] {
            let done = Rc::new(Cell::new(false));
            let rebinder = rt::spawn({
                let done = done.clone();
                async move {
                    let mut mid_stream = 0;
                    for _ in 0..3 {
                        // `rebind` waits 100 ms first.
                        rebind().await;
                        if !done.get() {
                            mid_stream += 1;
                        }
                    }
                    mid_stream
                }
            });
            let report = Stress::new(kind)
                .streams(2)
                .messages(50)
                .size(1024)
                .slow_reader(Duration::from_millis(10))
                .run(&channel)
                .await;
            done.set(true);
            let mid_stream = rebinder.await.unwrap();
            report.check().unwrap();
            assert_eq!(report.failed(), 0, "{kind:?}: {report:?}");
            assert_eq!(report.ok(), 2, "{kind:?}: {report:?}");
            compio_sim::sometimes!(mid_stream > 0, "a rebinding lands while streams are open");
            assert_eq!(mid_stream, 3, "{kind:?}: every rebinding lands mid-stream");
        }
        assert_eq!(handshakes.count(), connections, "no redial");
    });
}

/// A call through a slot-aware channel, for `key`: the slot that answered,
/// and the owner the server hinted, if it did.
async fn routed(client: &Client<SlotAwareChannel>, key: u64) -> (u32, Option<u32>) {
    let mut req = Request::new(Msg::default());
    req.metadata_mut()
        .insert("shard-id", key.to_string().parse().unwrap());
    let reply = client
        .unary(req, "/test.Where/Where", Codec::default())
        .await
        .unwrap();
    let hint = reply
        .metadata()
        .get("compio-owner-slot")
        .map(|v| v.to_str().unwrap().parse().unwrap());
    (reply.into_inner().slot, hint)
}

/// A key that `placement` places on `slot`.
fn key_on(placement: &HashPlacement, slot: u32) -> u64 {
    (0..)
        .find(|&key| placement.owner(key).get() == slot)
        .unwrap()
}

/// A slot-aware client steers each key's calls to a connection on its
/// owner slot, and they stay there across NAT rebindings.
#[test]
fn steered_calls_stay_on_their_owner_across_nat_rebindings() {
    rt::test(|| async {
        let pki = Pki::new();
        let handshakes = Arc::new(Handshakes::default());
        let addr = start_server(&pki, &handshakes, true);
        first_answer(&Client::new(endpoint(&pki, addr).connect_lazy())).await;
        let channel = SlotAwareChannel::new(endpoint(&pki, addr)).route_by(shard_router);
        let client = Client::new(channel.clone());
        let placement = HashPlacement::new(SLOTS as u32);
        for owner in 0..SLOTS as u32 {
            let key = key_on(&placement, owner);
            let (slot, _) = routed(&client, key).await;
            assert_eq!(slot, owner, "the owner answers, by a hop if need be");
            let steered = rt::timeout(Duration::from_secs(30), async {
                loop {
                    if routed(&client, key).await == (owner, None) {
                        return;
                    }
                    rt::sleep(Duration::from_millis(20)).await;
                }
            });
            steered.await.expect("calls move to a steered connection");
            let connections = handshakes.count();
            for round in 0..4 {
                rebind().await;
                for _ in 0..3 {
                    assert_eq!(
                        routed(&client, key).await,
                        (owner, None),
                        "round {round}: stays steered to slot {owner}"
                    );
                }
            }
            assert_eq!(handshakes.count(), connections, "no redial");
        }
        channel.shutdown();
    });
}
