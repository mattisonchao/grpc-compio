//! Bridges: a call one server's router sends to `Route::Bridge` crosses,
//! unread, to the server at the bridge's other end, which routes it as its
//! own. Here the data end is two slots on one port and the control end one
//! slot on another.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use grpc_compio::routing::{KeyRange, Lookup, Placement, Route, RouteKey, RouteRequest, SlotId};
use grpc_compio::server::{
    Call, Cpus, Router, Server, ServerBridge, Service, Slot, Slots, SlotsHandle,
};
use grpc_compio::service::InterceptedService;
use grpc_compio::{Code, Request, Status, rt};

use super::slot_lanes::{h2_on, steer};
use super::slots::{any, expect_config};
use crate::common::placements::{HashPlacement, RemotePlacement, shard_router};
use crate::common::{Answer, call, on_slots, request, stop_slots};

/// The control service's name: the data port's router sends it across.
const CONTROL: &str = "test.Control";

/// Answers OK with its label in the status message; `/<svc>/Hold` waits
/// for an hour first.
pub(super) struct Labeled(pub(super) String);

impl Service for Labeled {
    async fn call(&self, call: Call) -> Status {
        if call.path().ends_with("/Hold") {
            rt::sleep(Duration::from_secs(3600)).await;
        }
        Status::ok(self.0.clone())
    }
}

/// What the control server's interceptor saw of each call: the address it
/// arrived on, and the client's.
type Seen = Arc<Mutex<Vec<(Option<SocketAddr>, Option<SocketAddr>)>>>;

/// The data port's router: control calls cross, the rest go by shard.
fn data_router(req: &RouteRequest<'_>) -> Route {
    if req.service() == CONTROL {
        return Route::Bridge;
    }
    shard_router(req)
}

/// The data end (two slots, one port) and the control end (one slot,
/// another port) of one bridge.
struct Ends {
    data_port: SocketAddr,
    control_port: SocketAddr,
    data: SlotsHandle,
    control: Option<SlotsHandle>,
    seen: Seen,
}

impl Ends {
    async fn start(link: &ServerBridge) -> Ends {
        let mut ends = Ends::data_only(link).await;
        ends.start_control(link).await;
        ends
    }

    async fn data_only(link: &ServerBridge) -> Ends {
        let link = link.clone();
        let (data, data_port) = on_slots(2, move |slot, server| {
            server
                .route_by(HashPlacement::new(slot.count()), data_router)
                .bridge(&link)
                .fallback(Labeled(format!("{}/data", slot.id())))
        })
        .await;
        Ends {
            data_port,
            control_port: data_port,
            data,
            control: None,
            seen: Seen::default(),
        }
    }

    async fn start_control(&mut self, link: &ServerBridge) {
        let (link, seen) = (link.clone(), self.seen.clone());
        self.start_control_with(move |server| {
            // Records each call's addresses, as an authorization check reads
            // them.
            let seen = seen.clone();
            let record = move |req: Request<()>| {
                let addrs = (req.local_addr(), req.remote_addr());
                seen.lock().unwrap().push(addrs);
                Ok(req)
            };
            let control = Labeled("0/control".to_owned());
            server
                .shutdown_grace(Duration::from_millis(50))
                .bridge(&link)
                .fallback(InterceptedService::new(control, record))
        })
        .await;
    }

    /// Starts the control end with the server `make` makes.
    async fn start_control_with(
        &mut self,
        make: impl Fn(Server) -> Router + Send + Sync + 'static,
    ) {
        let (control, port) = on_slots(1, move |_slot, server| make(server)).await;
        self.control_port = port;
        self.control = Some(control);
    }

    /// Stops the data end, then the control end, as the docs advise.
    async fn stop(self) {
        stop_slots(self.data).await;
        if let Some(control) = self.control {
            stop_slots(control).await;
        }
    }
}

/// A call to `path` on a connection to `port` steered to slot `at`.
async fn ask(port: SocketAddr, at: u32, path: &str, key: Option<u64>) -> Answer {
    ask_from(port, at, path, key).await.0
}

/// As [`ask`], with the client's address on its connection.
async fn ask_from(port: SocketAddr, at: u32, path: &str, key: Option<u64>) -> (Answer, SocketAddr) {
    let (stream, _) = steer(port, at).await.expect("steered");
    let client = stream.local_addr();
    let mut send = h2_on(stream).await;
    let key = key.map(|key| key.to_string());
    let extra: Vec<(&str, &str)> = key.iter().map(|key| ("shard-id", key.as_str())).collect();
    let answer = call(&mut send, request(path, &extra), Bytes::new()).await;
    (answer, client)
}

#[test]
fn control_calls_on_the_data_port_run_at_the_control_end() {
    rt::test(|| async {
        let link = ServerBridge::new().label("data-to-control");
        let ends = Ends::start(&link).await;
        let key = HashPlacement::new(2).key_on(1);
        let mut expected = Vec::new();
        for at in [0, 1] {
            // A control call crosses from either data slot, and names no
            // owner slot. It keeps its connection: on the control server it
            // arrived on the data port, from the client that called it.
            let (answer, client) =
                ask_from(ends.data_port, at, "/test.Control/Do", Some(key)).await;
            expected.push((Some(ends.data_port), Some(client)));
            assert_eq!(answer.code(), Code::Ok, "{:?}", answer.status());
            assert_eq!(answer.status().message(), "0/control");
            assert!(!answer.headers.contains_key("compio-owner-slot"));
            // A data call stays on the data end, on its key's owner.
            let answer = ask(ends.data_port, at, "/test.Data/Get", Some(key)).await;
            assert_eq!(answer.status().message(), "1/data");
        }
        // A call on the control port itself arrived there.
        let stream = rt::TcpStream::connect(ends.control_port).await.unwrap();
        let client = stream.local_addr();
        let mut send = h2_on(stream).await;
        let answer = call(&mut send, request("/test.Control/Do", &[]), Bytes::new()).await;
        assert_eq!(answer.status().message(), "0/control");
        expected.push((Some(ends.control_port), Some(client)));
        assert_eq!(*ends.seen.lock().unwrap(), expected);
        ends.stop().await;
    });
}

#[test]
fn route_bridge_without_a_bridge_is_unavailable() {
    rt::test(|| async {
        let (handle, port) = on_slots(1, |_slot, server| {
            server
                .route_by(HashPlacement::new(1), data_router)
                .fallback(Labeled("data".to_owned()))
        })
        .await;
        for _ in 0..2 {
            let answer = ask(port, 0, "/test.Control/Do", None).await;
            assert_eq!(answer.code(), Code::Unavailable, "{:?}", answer.status());
        }
        stop_slots(handle).await;
    });
}

#[test]
fn a_call_that_crossed_cannot_cross_again() {
    rt::test(|| async {
        let link = ServerBridge::new();
        let mut ends = Ends::data_only(&link).await;
        // The control end's router sends everything across too: a mistake.
        let far = link.clone();
        ends.start_control_with(move |server| {
            server
                .route(|_: &RouteRequest| Route::Bridge)
                .bridge(&far)
                .fallback(Labeled("control".to_owned()))
        })
        .await;
        let answer = ask(ends.data_port, 0, "/test.Control/Do", None).await;
        assert_eq!(answer.code(), Code::Unavailable, "{:?}", answer.status());
        assert!(answer.status().message().contains("cross it again"));
        // Warned once, answered every time.
        let again = ask(ends.data_port, 1, "/test.Control/Do", None).await;
        assert_eq!(again.code(), Code::Unavailable, "{:?}", again.status());
        ends.stop().await;
    });
}

#[test]
fn a_call_that_crossed_is_redirected_by_the_far_ends_placement() {
    rt::test(|| async {
        let link = ServerBridge::new();
        let mut ends = Ends::data_only(&link).await;
        // The control end sends keys 1000..2000 to another server.
        let far = link.clone();
        ends.start_control_with(move |server| {
            let range = KeyRange::new(RouteKey::from(1000), RouteKey::from(2000));
            let placement = RemotePlacement::new(1, "owner.example:7000", 0, range);
            server
                .route_by(placement, shard_router)
                .bridge(&far)
                .fallback(Labeled("control".to_owned()))
        })
        .await;
        let answer = ask(ends.data_port, 0, "/test.Control/Do", Some(1500)).await;
        assert_eq!(answer.code(), Code::Unavailable, "{:?}", answer.status());
        let trailer = |name| answer.headers.get(name).map(|v| v.to_str().unwrap());
        assert_eq!(
            trailer("grpc-compio-redirect-to"),
            Some("owner.example:7000")
        );
        assert_eq!(trailer("grpc-compio-redirect-slot"), Some("0"));
        assert_eq!(trailer("grpc-compio-redirect-range"), Some("3e8..7d0"));
        // A key it keeps runs there.
        let answer = ask(ends.data_port, 1, "/test.Control/Do", Some(5)).await;
        assert_eq!(answer.status().message(), "control");
        ends.stop().await;
    });
}

#[test]
fn a_call_waits_at_most_a_second_for_the_far_end() {
    rt::test(|| async {
        let link = ServerBridge::new();
        let mut ends = Ends::data_only(&link).await;
        // No control end yet: the call waits, then fails.
        let started = rt::now();
        let answer = ask(ends.data_port, 0, "/test.Control/Do", None).await;
        let waited = rt::now() - started;
        assert_eq!(answer.code(), Code::Unavailable, "{:?}", answer.status());
        assert!(
            (Duration::from_millis(900)..Duration::from_secs(5)).contains(&waited),
            "{waited:?}"
        );
        // A call whose control end starts while it waits crosses.
        let (send, _) = steer(ends.data_port, 1).await.expect("steered");
        let mut send = h2_on(send).await;
        let waiting = rt::spawn(async move {
            call(&mut send, request("/test.Control/Do", &[]), Bytes::new()).await
        });
        rt::sleep(Duration::from_millis(100)).await;
        ends.start_control(&link).await;
        let answer = waiting.await.unwrap();
        assert_eq!(answer.status().message(), "0/control");
        // Once the control end has stopped, calls fail at once.
        stop_slots(ends.control.take().unwrap()).await;
        let started = rt::now();
        let answer = ask(ends.data_port, 0, "/test.Control/Do", None).await;
        assert_eq!(answer.code(), Code::Unavailable, "{:?}", answer.status());
        assert!(rt::now() - started < Duration::from_millis(500));
        ends.stop().await;
    });
}

#[test]
fn a_short_deadline_ends_the_wait_for_the_far_end() {
    rt::test(|| async {
        let link = ServerBridge::new();
        let ends = Ends::data_only(&link).await;
        let started = rt::now();
        let answer = ask_with_timeout(ends.data_port, "100m").await;
        // The call never ran: answered when its deadline ended the wait.
        assert_ne!(answer.code(), Code::Ok, "{:?}", answer.status());
        assert!(rt::now() - started < Duration::from_millis(800));
        ends.stop().await;
    });
}

async fn ask_with_timeout(port: SocketAddr, timeout: &str) -> Answer {
    let (stream, _) = steer(port, 0).await.expect("steered");
    let mut send = h2_on(stream).await;
    let req = request("/test.Control/Do", &[("grpc-timeout", timeout)]);
    call(&mut send, req, Bytes::new()).await
}

#[test]
fn the_control_end_stopping_mid_call_ends_the_call() {
    rt::test(|| async {
        let link = ServerBridge::new();
        let mut ends = Ends::start(&link).await;
        let (send, _) = steer(ends.data_port, 0).await.expect("steered");
        let send = h2_on(send).await;
        let held = rt::spawn(async move {
            let mut send = send.ready().await.unwrap();
            let req = request("/test.Control/Hold", &[]);
            let (response, mut stream) = send.send_request(req, false).unwrap();
            stream.send_data(Bytes::new(), true).unwrap();
            // Its end: a status in the response head (Trailers-Only), or a
            // reset.
            match response.await {
                Ok(head) => Some(
                    head.headers()
                        .get("grpc-status")
                        .map(|code| code.to_str().unwrap().to_owned()),
                ),
                Err(_) => None,
            }
        });
        rt::sleep(Duration::from_millis(50)).await;
        // The control end stops first here: its grace ends the held call.
        stop_slots(ends.control.take().unwrap()).await;
        let ended = rt::timeout(Duration::from_secs(5), held).await;
        let ended = ended.expect("the call ended").unwrap();
        assert_ne!(ended, Some(Some("0".to_owned())), "the held call isn't OK");
        // The data end isn't stuck: it answers, and stops.
        let answer = ask(ends.data_port, 1, "/test.Data/Get", None).await;
        assert_eq!(answer.status().message(), "1/data");
        rt::timeout(Duration::from_secs(5), ends.stop())
            .await
            .expect("the data end stops");
    });
}

/// Each control slot says the other owns every key: a call bounces until
/// its hand-offs run out. Counts the lookups.
#[derive(Clone)]
struct PingPong {
    me: u32,
    lookups: Arc<AtomicU32>,
}

impl Placement for PingPong {
    fn lookup(&self, _key: RouteKey) -> Lookup {
        self.lookups.fetch_add(1, Ordering::SeqCst);
        Lookup::Slot(SlotId::new(1 - self.me))
    }
}

#[test]
fn the_bridge_counts_as_a_hand_off() {
    rt::test(|| async {
        let link = ServerBridge::new();
        let ends = Ends::data_only(&link).await;
        let lookups = Arc::new(AtomicU32::new(0));
        let (counted, far) = (lookups.clone(), link.clone());
        let (control, control_port) = on_slots(2, move |slot, server| {
            let placement = PingPong {
                me: slot.id().get(),
                lookups: counted.clone(),
            };
            server
                .route_by(placement, |_: &RouteRequest| Route::Key(RouteKey::from(7)))
                .bridge(&far)
                .fallback(Labeled("control".to_owned()))
        })
        .await;
        let direct = ask(control_port, 0, "/test.Control/Do", None).await; // steered: it routes
        assert_eq!(direct.code(), Code::Unavailable, "{:?}", direct.status());
        let direct_lookups = lookups.swap(0, Ordering::SeqCst);
        let bridged = ask(ends.data_port, 0, "/test.Control/Do", None).await;
        assert_eq!(bridged.code(), Code::Unavailable, "{:?}", bridged.status());
        assert!(bridged.status().message().contains("kept moving"));
        // One hand-off fewer, so one lookup fewer on each of the two slots.
        assert_eq!(lookups.load(Ordering::SeqCst) + 2, direct_lookups);
        ends.stop().await;
        stop_slots(control).await;
    });
}

#[test]
fn bridge_misuse_is_a_config_error() {
    rt::test(|| async {
        // Serves on one slot the server `make` makes, which must fail.
        async fn fails(make: impl FnOnce(Server) -> Router + Send + 'static, says: &str) {
            let handle = Slot::new("wrong")
                .add_server(move |_slot| make(Server::builder().listen(any())))
                .serve();
            expect_config(handle.await, says);
        }
        let (a, b) = (ServerBridge::new(), ServerBridge::new());
        let first = a.clone();
        let twice = move |server: Server| server.bridge(&first).bridge(&b).fallback(nobody());
        fails(twice, "called twice").await;
        let no_slots = Server::builder()
            .listen(any())
            .bridge(&a)
            .fallback(nobody());
        expect_config(no_slots.serve().await, "Slots");
        // Two ends serve; a third set joining fails.
        let ends = Ends::start(&a).await;
        let third = move |server: Server| server.bridge(&a).fallback(nobody());
        fails(third, "two ends already").await;
        ends.stop().await;
    });
}

fn nobody() -> Labeled {
    Labeled(String::new())
}

/// The recommended shape: two data slots and a control one on CPUs of their
/// own (on Linux, when the test may use three), joined by a bridge. A
/// control call on the data port runs on the control slot; a data call stays
/// on the data slots; both stop cleanly, data end first.
#[test]
fn two_sets_on_their_own_cpus_joined_by_a_bridge() {
    rt::test(|| async {
        #[cfg(target_os = "linux")]
        let allowed = super::slots_serving::allowed_cpus();
        #[cfg(not(target_os = "linux"))]
        let allowed: Vec<usize> = Vec::new();
        let (data_cpus, control_cpus) = match allowed[..] {
            [a, b, c, ..] => (Cpus::List(vec![a, b]), Cpus::List(vec![c])),
            _ => (Cpus::Any, Cpus::Any),
        };
        let link = ServerBridge::new().label("data-to-control");
        let control_link = link.clone();
        let control = Slots::new("control", 1)
            .cpus(control_cpus)
            .add_server(move |slot| {
                Server::builder()
                    .bridge(&control_link)
                    .fallback(Labeled(format!("{}/control", slot.id())))
            })
            .serve();
        let data = Slots::new("data", 2)
            .cpus(data_cpus)
            .add_server(move |slot| {
                Server::builder()
                    .listen(any())
                    .route_by(HashPlacement::new(slot.count()), data_router)
                    .bridge(&link)
                    .fallback(Labeled(format!("{}/data", slot.id())))
            })
            .serve();
        control.ready().await.unwrap();
        data.ready().await.unwrap();
        let data_port = data.local_addrs()[0];
        let key = HashPlacement::new(2).key_on(1);
        for at in [0, 1] {
            let answer = ask(data_port, at, "/test.Control/Do", Some(key)).await;
            assert_eq!(answer.status().message(), "0/control");
            let answer = ask(data_port, at, "/test.Data/Get", Some(key)).await;
            assert_eq!(answer.status().message(), "1/data");
        }
        stop_slots(data).await;
        stop_slots(control).await;
    });
}

/// The control slot's placement: key 1 is here, key 2 needs resolving
/// (to slot 0), any other key is on slot 0.
#[derive(Clone)]
struct ControlPlacement;

impl Placement for ControlPlacement {
    fn lookup(&self, key: RouteKey) -> Lookup {
        match key.get() {
            1 => Lookup::Here,
            2 => Lookup::Miss,
            _ => Lookup::Slot(SlotId::new(0)),
        }
    }

    fn resolve(
        &self,
        _key: RouteKey,
        req: &RouteRequest<'_>,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<SlotId>>>> {
        // It resolves the call that crossed, not just its key.
        let placed = req.path().ends_with("/Resolved");
        Box::pin(async move { placed.then_some(SlotId::new(0)) })
    }
}

/// The control end routes a call that crossed as its own: its router may
/// run it here, reject it, or name a key its placement knows, or must
/// resolve.
#[test]
fn the_far_end_routes_a_call_that_crossed() {
    rt::test(|| async {
        let link = ServerBridge::new();
        let mut ends = Ends::data_only(&link).await;
        let far = link.clone();
        ends.start_control_with(move |server| {
            server
                .route_by(ControlPlacement, |req: &RouteRequest| {
                    match req.path().rsplit('/').next() {
                        Some("Here") => Route::Here,
                        Some("Reject") => Route::Reject(Status::permission_denied("no")),
                        Some("Known") => Route::Key(RouteKey::from(1)),
                        Some("Resolved") => Route::Key(RouteKey::from(2)),
                        _ => Route::Key(RouteKey::from(3)),
                    }
                })
                .bridge(&far)
                .fallback(Labeled("0/control".to_owned()))
        })
        .await;
        for method in ["Here", "Known", "Resolved", "Other"] {
            let answer = ask(ends.data_port, 0, &format!("/test.Control/{method}"), None).await;
            assert_eq!(answer.status().message(), "0/control", "{method}");
            assert!(
                !answer.headers.contains_key("compio-owner-slot"),
                "{method}"
            );
        }
        let answer = ask(ends.data_port, 0, "/test.Control/Reject", None).await;
        assert_eq!(
            answer.code(),
            Code::PermissionDenied,
            "{:?}",
            answer.status()
        );
        ends.stop().await;
    });
}
