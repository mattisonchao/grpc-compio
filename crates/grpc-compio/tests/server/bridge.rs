//! Bridges: a call one server's router sends to `Route::Bridge` crosses,
//! unread, to the server at the bridge's other end, which routes it as its
//! own. Here the data end is a group of two slots on one port and the
//! control end a group of one slot on another, all on the test's thread.

use std::cell::{Cell, RefCell};
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use grpc_compio::routing::{Lookup, Placement, Route, RouteKey, RouteRequest, Slot, SlotId};
use grpc_compio::server::{Call, Listener, ListenerOptions, Router, Server, ServerBridge, Service};
use grpc_compio::service::InterceptedService;
use grpc_compio::transport::Error;
use grpc_compio::{Code, Request, Status, rt};

use super::slot_lanes::{h2_on, steer};
use crate::common::placements::{HashPlacement, shard_router};
use crate::common::{Answer, Trigger, call, request};

/// The control service's name: the data port's router sends it across.
const CONTROL: &str = "test.Control";

/// Answers OK with its label in the status message; `/<svc>/Hold` waits
/// for an hour first.
struct Labeled(String);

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
type Seen = Rc<RefCell<Vec<(Option<SocketAddr>, Option<SocketAddr>)>>>;

/// The data port's router: control calls cross, the rest go by shard.
fn data_router(req: &RouteRequest<'_>) -> Route {
    if req.service() == CONTROL {
        return Route::Bridge;
    }
    shard_router(req)
}

fn data_server(slot: &Slot) -> Server {
    Server::builder()
        .slot(slot)
        .route_by(HashPlacement::new(slot.count()), data_router)
}

fn control_server(slot: &Slot) -> Server {
    Server::builder().slot(slot)
}

/// A listener on `addr` (port 0: a new port) that shares its port.
async fn shared(addr: SocketAddr) -> Listener {
    Listener::bind(addr, ListenerOptions::new().reuse_port(true))
        .await
        .unwrap()
}

fn any() -> SocketAddr {
    "127.0.0.1:0".parse().unwrap()
}

/// A server running on this thread until stopped.
struct Running(Trigger, rt::JoinHandle<Result<(), Error>>);

impl Running {
    async fn start(router: Router, listener: Listener) -> Running {
        let stop = Trigger::default();
        let task = rt::spawn(
            router
                .listener(listener)
                .serve_with_shutdown(stop.clone().wait()),
        );
        // Let it start serving, and so attach to its bridge.
        rt::sleep(Duration::from_millis(10)).await;
        Running(stop, task)
    }

    async fn stop(self) {
        self.0.fire();
        self.1.await.unwrap().unwrap();
    }
}

/// The data end (two slots, one port) and the control end (one slot,
/// another port) of one bridge.
struct Ends {
    data_port: SocketAddr,
    control_port: SocketAddr,
    data: Vec<Running>,
    control: Option<Running>,
    seen: Seen,
}

impl Ends {
    async fn start(link: &ServerBridge) -> Ends {
        let mut ends = Ends::data_only(link).await;
        ends.start_control(link).await;
        ends
    }

    async fn data_only(link: &ServerBridge) -> Ends {
        let first = shared(any()).await;
        let data_port = first.local_addr().unwrap();
        let mut data = Vec::new();
        for (slot, listener) in Slot::group(2).zip([first, shared(data_port).await]) {
            let label = format!("{}/data", slot.id());
            let router = data_server(&slot).bridge(link).fallback(Labeled(label));
            data.push(Running::start(router, listener).await);
        }
        Ends {
            data_port,
            control_port: any(),
            data,
            control: None,
            seen: Seen::default(),
        }
    }

    async fn start_control(&mut self, link: &ServerBridge) {
        let slot = Slot::group(1).next().unwrap();
        let listener = shared(any()).await;
        self.control_port = listener.local_addr().unwrap();
        let mut server = control_server(&slot)
            .shutdown_grace(Duration::from_millis(50))
            .bridge(link);
        // Records each call's addresses, as an authorization check reads them.
        let seen = self.seen.clone();
        let record = move |req: Request<()>| {
            seen.borrow_mut()
                .push((req.local_addr(), req.remote_addr()));
            Ok(req)
        };
        let control = Labeled("0/control".to_owned());
        let router = server.fallback(InterceptedService::new(control, record));
        self.control = Some(Running::start(router, listener).await);
    }

    /// Stops the data end, then the control end, as the docs advise.
    async fn stop(self) {
        for server in self.data {
            server.stop().await;
        }
        if let Some(control) = self.control {
            control.stop().await;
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
        assert_eq!(*ends.seen.borrow(), expected);
        ends.stop().await;
    });
}

#[test]
fn route_bridge_without_a_bridge_is_unavailable() {
    rt::test(|| async {
        let slot = Slot::group(1).next().unwrap();
        let listener = shared(any()).await;
        let port = listener.local_addr().unwrap();
        let server = Running::start(
            data_server(&slot).fallback(Labeled("data".to_owned())),
            listener,
        );
        let server = server.await;
        for _ in 0..2 {
            let answer = ask(port, 0, "/test.Control/Do", None).await;
            assert_eq!(answer.code(), Code::Unavailable, "{:?}", answer.status());
        }
        server.stop().await;
    });
}

#[test]
fn a_call_that_crossed_cannot_cross_again() {
    rt::test(|| async {
        let link = ServerBridge::new();
        let mut ends = Ends::data_only(&link).await;
        // The control end's router sends everything across too: a mistake.
        let slot = Slot::group(1).next().unwrap();
        let listener = shared(any()).await;
        let router = control_server(&slot)
            .route_by(HashPlacement::new(1), |_: &RouteRequest| Route::Bridge)
            .bridge(&link)
            .fallback(Labeled("control".to_owned()));
        ends.control = Some(Running::start(router, listener).await);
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
        ends.control.take().unwrap().stop().await;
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
        ends.control.take().unwrap().stop().await;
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
    lookups: Rc<Cell<u32>>,
}

impl Placement for PingPong {
    fn lookup(&self, _key: RouteKey) -> Lookup {
        self.lookups.set(self.lookups.get() + 1);
        Lookup::Slot(SlotId::new(1 - self.me))
    }
}

#[test]
fn the_bridge_counts_as_a_hand_off() {
    rt::test(|| async {
        let link = ServerBridge::new();
        let ends = Ends::data_only(&link).await;
        let lookups = Rc::new(Cell::new(0));
        let first = shared(any()).await;
        let control_port = first.local_addr().unwrap();
        let mut control = Vec::new();
        for (slot, listener) in Slot::group(2).zip([first, shared(control_port).await]) {
            let placement = PingPong {
                me: slot.id().get(),
                lookups: lookups.clone(),
            };
            let router = control_server(&slot)
                .route_by(placement, |_: &RouteRequest| Route::Key(RouteKey::from(7)))
                .bridge(&link)
                .fallback(Labeled("control".to_owned()));
            control.push(Running::start(router, listener).await);
        }
        let direct = ask(control_port, 0, "/test.Control/Do", None).await; // steered: it routes
        assert_eq!(direct.code(), Code::Unavailable, "{:?}", direct.status());
        let direct_lookups = lookups.replace(0);
        let bridged = ask(ends.data_port, 0, "/test.Control/Do", None).await;
        assert_eq!(bridged.code(), Code::Unavailable, "{:?}", bridged.status());
        assert!(bridged.status().message().contains("kept moving"));
        // One hand-off fewer, so one lookup fewer on each of the two slots.
        assert_eq!(lookups.get() + 2, direct_lookups);
        ends.stop().await;
        for server in control {
            server.stop().await;
        }
    });
}

#[test]
fn bridge_misuse_is_a_config_error() {
    rt::test(|| async {
        let config_error = |result: Result<(), Error>, says: &str| match result {
            Err(Error::Config(message)) => assert!(message.contains(says), "{message}"),
            other => panic!("expected Error::Config, got {other:?}"),
        };
        let (a, b) = (ServerBridge::new(), ServerBridge::new());
        let slot = Slot::group(1).next().unwrap();
        let twice = control_server(&slot)
            .bridge(&a)
            .bridge(&b)
            .fallback(Labeled(String::new()));
        let served = twice
            .listener(shared(any()).await)
            .serve_with_shutdown(std::future::ready(()));
        config_error(served.await, "called twice");
        let no_slot = Server::builder()
            .bridge(&a)
            .fallback(Labeled(String::new()));
        let served = no_slot
            .listener(shared(any()).await)
            .serve_with_shutdown(std::future::ready(()));
        config_error(served.await, "needs Server::slot");
        // Two ends serve; a third group joining fails.
        let ends = Ends::start(&a).await;
        let third = Slot::group(1).next().unwrap();
        let third = control_server(&third)
            .bridge(&a)
            .fallback(Labeled(String::new()));
        let served = third
            .listener(shared(any()).await)
            .serve_with_shutdown(std::future::ready(()));
        config_error(served.await, "two ends already");
        ends.stop().await;
    });
}

/// The recommended shape: a data `PerSlot` group and a control one, on
/// disjoint CPUs (on Linux, when the test may use three), joined by a
/// bridge. A control call on the data port runs on the control slot; a data
/// call stays on the data group; both stop cleanly, data end first.
#[test]
fn two_per_slot_groups_joined_by_a_bridge() {
    use grpc_compio::server::{PerSlot, SlotPlacement};

    #[cfg(target_os = "linux")]
    let cpus = {
        let allowed = super::per_slot::allowed_cpus();
        (allowed.len() >= 3).then(|| (vec![allowed[0], allowed[1]], vec![allowed[2]]))
    };
    #[cfg(not(target_os = "linux"))]
    let cpus: Option<(Vec<usize>, Vec<usize>)> = None;
    let (data_group, control_group) = match cpus {
        Some((data, control)) => (
            PerSlot::new(2).slot_placement(SlotPlacement::Explicit(data)),
            PerSlot::new(1).slot_placement(SlotPlacement::Explicit(control)),
        ),
        None => (PerSlot::new(2), PerSlot::new(1)),
    };
    let link = ServerBridge::new().label("data-to-control");
    let control_link = link.clone();
    let control = control_group
        .serve(move |slot| {
            [Server::builder()
                .listen(any())
                .bridge(&control_link)
                .fallback(Labeled(format!("{}/control", slot.id())))]
        })
        .unwrap();
    let data = data_group
        .serve(move |slot| {
            [Server::builder()
                .listen(any())
                .route_by(HashPlacement::new(slot.count()), data_router)
                .bridge(&link)
                .fallback(Labeled(format!("{}/data", slot.id())))]
        })
        .unwrap();
    let data_port = data.local_addrs()[0];
    rt::block_on(async {
        let key = HashPlacement::new(2).key_on(1);
        for at in [0, 1] {
            let answer = ask(data_port, at, "/test.Control/Do", Some(key)).await;
            assert_eq!(
                answer.status().message(),
                "0/control",
                "{:?}",
                answer.status()
            );
            let answer = ask(data_port, at, "/test.Data/Get", Some(key)).await;
            assert_eq!(answer.status().message(), "1/data", "{:?}", answer.status());
        }
    });
    data.shutdown();
    data.join().unwrap();
    control.shutdown();
    control.join().unwrap();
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
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<SlotId>>>> {
        Box::pin(async { Some(SlotId::new(0)) })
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
        let slot = Slot::group(1).next().unwrap();
        let router = control_server(&slot)
            .route_by(ControlPlacement, |req: &RouteRequest| {
                match req.path().rsplit('/').next() {
                    Some("Here") => Route::Here,
                    Some("Reject") => Route::Reject(Status::permission_denied("no")),
                    Some("Known") => Route::Key(RouteKey::from(1)),
                    Some("Resolved") => Route::Key(RouteKey::from(2)),
                    _ => Route::Key(RouteKey::from(3)),
                }
            })
            .bridge(&link)
            .fallback(Labeled("0/control".to_owned()));
        ends.control = Some(Running::start(router, shared(any()).await).await);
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
