//! Slots on compio-sim. The slots of a process get ready after delays drawn
//! from the seed: nothing answers before every slot is, and from the first
//! answer on, every call runs on its owner slot. When one slot fails
//! instead, all stop with its error; when one is slow, the log says so, for
//! as long as it takes. Two sets joined by a bridge start and stop at any
//! time, and no message is lost while both run.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::fmt;
use std::net::{IpAddr, SocketAddr};
use std::rc::Rc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use compio_sim::{machine, process, rand};
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::{
    Bridged, Call, Grpc, Mailbox, NamedService, Router, Server, Service, Slot, SlotBridge,
    SlotContext, Slots,
};
use grpc_compio::{Code, Request, Response, Status};
use tracing::field::{Field, Visit};
use tracing::span::{Attributes, Id, Record};
use tracing::{Event, Level, Metadata, Subscriber};

use crate::placements::{HashPlacement, shard_router};

const SLOTS: u32 = 4;
const PORTS: [u16; 2] = [7300, 7301];

#[derive(Clone, PartialEq, prost::Message)]
struct Msg {
    /// The answer: the slot and port that ran the call.
    #[prost(string, tag = "1")]
    ran_on: String,
}

type Codec = ProstCodec<Msg, Msg>;

struct Where(String);

impl NamedService for Where {
    const NAME: &'static str = "test.Where";
}

impl Service for Where {
    async fn call(&self, call: Call) -> Status {
        let ran_on = self.0.clone();
        Grpc::new(Codec::default())
            .unary(call, move |_req: Request<Msg>| async move {
                Ok(Response::new(Msg { ran_on }))
            })
            .await
    }
}

/// How the slots ended, as text, once they did.
type Ended = Rc<RefCell<Option<Result<(), String>>>>;

/// How each slot starts.
#[derive(Clone, Copy)]
enum Start {
    /// After up to 300 ms.
    Delayed,
    /// As `Delayed`, but this slot fails then.
    Failing(u32),
    /// This slot takes 10 minutes.
    Slow(u32),
    /// As `Delayed`, but a task this slot spawns fails up to 300 ms later.
    TaskFails(u32),
}

/// Starts the slots on a machine of their own. `arrived` counts the slots
/// that are ready to serve.
fn start(how: Start, arrived: &Arc<AtomicU32>, ended: &Ended) -> IpAddr {
    let host = machine::add("slots", machine::add_datacenter());
    let (arrived, ended) = (arrived.clone(), ended.clone());
    process::Builder::new("slots")
        .machine(host)
        .cores(SLOTS as usize)
        .spawn(move || {
            let (arrived, ended) = (arrived.clone(), ended.clone());
            async move {
                let on = |slot: &SlotContext, port: u16| -> Router {
                    Server::builder()
                        .listen(SocketAddr::from(([0, 0, 0, 0], port)))
                        .route_by(HashPlacement::new(slot.count()), shard_router)
                        .add_service(Where(format!("{}/{port}", slot.id())))
                };
                let handle = Slots::new("api", SLOTS as usize)
                    .add_server(move |slot| on(&slot, PORTS[0]))
                    .add_server(move |slot| {
                        let arrived = arrived.clone();
                        async move {
                            let id = slot.id().get();
                            rt::sleep(Duration::from_millis(rand::range(0..300u64))).await;
                            match how {
                                Start::Failing(failing) if failing == id => {
                                    Err("the shard is lost")?;
                                }
                                Start::Slow(slow) if slow == id => {
                                    rt::sleep(Duration::from_secs(600)).await;
                                }
                                Start::TaskFails(failing) if failing == id => {
                                    let after = Duration::from_millis(rand::range(0..300u64));
                                    slot.spawn(async move {
                                        rt::sleep(after).await;
                                        Err::<(), _>("the lease is lost")
                                    });
                                }
                                _ => {}
                            }
                            arrived.fetch_add(1, Ordering::AcqRel);
                            Ok(on(&slot, PORTS[1]))
                        }
                    })
                    .serve();
                let result = handle.await.map_err(|error| error.to_string());
                *ended.borrow_mut() = Some(result);
            }
        });
    host.ip()
}

#[test]
fn slots_ready_at_any_time_start_together() {
    rt::test(|| async {
        let arrived = Arc::new(AtomicU32::new(0));
        let ip = start(Start::Delayed, &arrived, &Ended::default());
        let clients = PORTS.map(|port| {
            let arrived = arrived.clone();
            rt::spawn(async move {
                let addr = SocketAddr::new(ip, port);
                let mut serving = false;
                let mut answered = 0;
                while answered < 16 {
                    let key = answered;
                    // A connection each, so any slot may accept it.
                    let endpoint = Endpoint::from_shared(format!("http://{addr}")).unwrap();
                    let client = Client::new(endpoint.connect_lazy());
                    let mut req = Request::new(Msg::default());
                    req.metadata_mut()
                        .insert("shard-id", key.to_string().parse().unwrap());
                    req.set_timeout(Duration::from_secs(5));
                    match client.unary(req, "/test.Where/Ask", Codec::default()).await {
                        Ok(reply) => {
                            serving = true;
                            answered += 1;
                            assert_eq!(arrived.load(Ordering::Acquire), SLOTS);
                            let owner = HashPlacement::new(SLOTS).owner(key);
                            assert_eq!(reply.into_inner().ran_on, format!("{owner}/{port}"));
                        }
                        Err(status) => {
                            assert!(!serving, "once it serves, every call runs: {status:?}");
                            assert_eq!(status.code(), Code::Unavailable);
                            rt::sleep(Duration::from_millis(5)).await;
                        }
                    }
                }
            })
        });
        for client in clients {
            rt::timeout(Duration::from_secs(60), client)
                .await
                .expect("the slots start")
                .unwrap();
        }
    });
}

#[test]
fn a_slot_that_fails_while_others_wait_stops_all() {
    rt::test(|| async {
        let ended = Ended::default();
        let failing = u32::try_from(rand::range(0..u64::from(SLOTS))).unwrap();
        start(Start::Failing(failing), &Arc::default(), &ended);
        // The delays are 300 ms at most.
        rt::sleep(Duration::from_secs(1)).await;
        let ended = ended.borrow_mut().take().expect("the slots stopped");
        assert!(ended.unwrap_err().contains("the shard is lost"));
    });
}

/// A task spawned on a slot (`SlotContext::spawn`) that fails, before or
/// after the slots serve, stops them all with its error.
#[test]
fn a_slot_task_that_fails_stops_all() {
    rt::test(|| async {
        let ended = Ended::default();
        let failing = u32::try_from(rand::range(0..u64::from(SLOTS))).unwrap();
        start(Start::TaskFails(failing), &Arc::default(), &ended);
        // The delays are 300 ms at most, twice.
        rt::sleep(Duration::from_secs(1)).await;
        let ended = ended.borrow_mut().take().expect("the slots stopped");
        assert!(ended.unwrap_err().contains("the lease is lost"));
    });
}

/// The warnings logged.
#[derive(Clone, Default)]
struct Warnings(Arc<Mutex<Vec<String>>>);

struct Message<'a>(&'a mut String);

impl Visit for Message<'_> {
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        if field.name() == "message" {
            *self.0 = format!("{value:?}");
        }
    }
}

impl Subscriber for Warnings {
    fn enabled(&self, metadata: &Metadata<'_>) -> bool {
        *metadata.level() <= Level::WARN
    }
    fn new_span(&self, _: &Attributes<'_>) -> Id {
        Id::from_u64(1)
    }
    fn record(&self, _: &Id, _: &Record<'_>) {}
    fn record_follows_from(&self, _: &Id, _: &Id) {}
    fn event(&self, event: &Event<'_>) {
        let mut message = String::new();
        event.record(&mut Message(&mut message));
        self.0.lock().unwrap().push(message);
    }
    fn enter(&self, _: &Id) {}
    fn exit(&self, _: &Id) {}
}

/// A slot that takes 10 minutes to start is waited for, and named in the log
/// every 10 seconds, once each time.
#[test]
fn a_slow_slot_is_waited_for_and_named() {
    rt::test(|| async {
        let warnings = Warnings::default();
        let _logs = tracing::subscriber::set_default(warnings.clone());
        let ended = Ended::default();
        let slow = u32::try_from(rand::range(0..u64::from(SLOTS))).unwrap();
        let arrived = Arc::new(AtomicU32::new(0));
        start(Start::Slow(slow), &arrived, &ended);
        rt::sleep(Duration::from_secs(95)).await;
        let lines = warnings.0.lock().unwrap().clone();
        assert_eq!(lines.len(), 9, "{lines:?}");
        for line in &lines {
            assert!(
                line.starts_with(&format!("slot api-{slow} still starting")),
                "{line}"
            );
        }
        rt::sleep(Duration::from_secs(600)).await;
        assert_eq!(arrived.load(Ordering::Acquire), SLOTS);
        assert!(ended.borrow().is_none(), "they serve");
    });
}

/// The shards the control slot heard were opened, and where.
type Opened = Arc<Mutex<BTreeMap<u64, u32>>>;

struct Control(Opened);

enum Told {
    Assign(u64, u32),
    Opened(u64, u32),
}

impl Mailbox for Control {
    type Message = Told;

    async fn on_message(&self, slot: &SlotContext<Self>, told: Told) {
        match told {
            Told::Assign(shard, to) => {
                let _ = slot.bridge().mailbox(to).mail(shard).await;
            }
            Told::Opened(shard, by) => {
                self.0.lock().unwrap().insert(shard, by);
            }
        }
    }
}

impl Bridged for Control {
    type Peer = Shards;
}

struct Shards;

impl Mailbox for Shards {
    type Message = u64;

    async fn on_message(&self, slot: &SlotContext<Self>, shard: u64) {
        // Opening takes a while.
        rt::sleep(Duration::from_millis(rand::range(0..5u64))).await;
        let opened = Told::Opened(shard, slot.id().get());
        let _ = slot.bridge().mailbox(0).mail(opened).await;
    }
}

impl Bridged for Shards {
    type Peer = Control;
}

#[test]
fn a_bridge_loses_nothing_whichever_side_starts_first() {
    rt::test(|| async {
        let (log, done) = (Opened::default(), Rc::new(RefCell::new(false)));
        let of_process = (log.clone(), done.clone());
        process::Builder::new("bridged")
            .machine(machine::add("bridged", machine::add_datacenter()))
            .cores(SLOTS as usize)
            .spawn(move || {
                let (log, done) = of_process.clone();
                async move {
                    let delay = || rt::sleep(Duration::from_millis(rand::range(0..100u64)));
                    let link = SlotBridge::<Control, Shards>::new();
                    let to = link.clone();
                    let control = async {
                        delay().await;
                        let control = Slot::new("control")
                            .mailbox(move |_slot| Control(log))
                            .bridge(&link)
                            .serve();
                        for shard in 0..200 {
                            let to = (shard % u64::from(SLOTS)) as u32;
                            let assign = Told::Assign(shard, to);
                            control.mailbox().mail(assign).await.unwrap();
                        }
                        [control]
                    };
                    let data = async {
                        delay().await;
                        [Slots::new("data", SLOTS as usize)
                            .mailbox(|_slot| Shards)
                            .bridge(&to)
                            .serve()]
                    };
                    let ([control], [data]) = futures_util::join!(control, data);
                    rt::sleep(Duration::from_secs(5)).await;
                    // Either may stop first, or both at once.
                    futures_util::join!(
                        async {
                            delay().await;
                            control.shutdown();
                            control.await.unwrap();
                        },
                        async {
                            delay().await;
                            data.shutdown();
                            data.await.unwrap();
                        }
                    );
                    *done.borrow_mut() = true;
                }
            });
        rt::sleep(Duration::from_secs(30)).await;
        assert!(*done.borrow(), "both sides stop");
        let expected: BTreeMap<u64, u32> = (0..200)
            .map(|shard| (shard, (shard % u64::from(SLOTS)) as u32))
            .collect();
        assert_eq!(*log.lock().unwrap(), expected);
    });
}

/// Counts the slots whose `on_shutdown` is done, which takes a while.
struct Counted(Arc<AtomicU32>);

impl Mailbox for Counted {
    type Message = ();

    async fn on_message(&self, _slot: &SlotContext<Self>, (): ()) {}

    async fn on_shutdown(&self, _slot: &SlotContext<Self>) {
        rt::sleep(Duration::from_millis(rand::range(0..300u64))).await;
        self.0.fetch_add(1, Ordering::AcqRel);
    }
}

/// Every slot is told of a shutdown, and takes its time, before any server
/// of any slot stops accepting.
#[test]
fn no_server_stops_before_every_slot_was_told() {
    rt::test(|| async {
        let host = machine::add("told", machine::add_datacenter());
        let told = Arc::new(AtomicU32::new(0));
        let done = Rc::new(RefCell::new(false));
        let of_process = (told.clone(), done.clone());
        process::Builder::new("told")
            .machine(host)
            .cores(SLOTS as usize)
            .spawn(move || {
                let (told, done) = of_process.clone();
                async move {
                    let handle = Slots::new("api", SLOTS as usize)
                        .mailbox(move |_slot| Counted(told.clone()))
                        .add_server(|slot| {
                            Server::builder()
                                .listen(SocketAddr::from(([0, 0, 0, 0], PORTS[0])))
                                .add_service(Where(format!("{}", slot.id())))
                        })
                        .serve();
                    handle.ready().await.unwrap();
                    rt::sleep(Duration::from_secs(1)).await;
                    handle.shutdown();
                    handle.await.unwrap();
                    *done.borrow_mut() = true;
                }
            });
        rt::sleep(Duration::from_millis(900)).await;
        let addr = SocketAddr::new(host.ip(), PORTS[0]);
        while rt::TcpStream::connect(addr).await.is_ok() {
            rt::sleep(Duration::from_millis(1)).await;
        }
        assert_eq!(told.load(Ordering::Acquire), SLOTS);
        rt::sleep(Duration::from_secs(5)).await;
        assert!(*done.borrow(), "the slots stop");
    });
}

/// Told to start (`true`), floods the other slot of two.
struct Floods;

impl Mailbox for Floods {
    type Message = bool;

    async fn on_message(&self, slot: &SlotContext<Self>, start: bool) {
        if start {
            let other = slot.mailbox(1 - slot.id().get());
            while other.mail(false).await.is_ok() {}
        }
    }
}

/// Two slots that mail each other from `on_message` until both mailboxes
/// are full wait for ever: the log names both, and a shutdown ends it.
#[test]
fn two_slots_flooding_each_other_are_named_and_still_stop() {
    rt::test(|| async {
        let warnings = Warnings::default();
        let _logs = tracing::subscriber::set_default(warnings.clone());
        let done = Rc::new(RefCell::new(false));
        let of_process = done.clone();
        process::Builder::new("floods")
            .machine(machine::add("floods", machine::add_datacenter()))
            .cores(2)
            .spawn(move || {
                let done = of_process.clone();
                async move {
                    let handle = Slots::new("mail", 2).mailbox(|_slot| Floods).serve();
                    for slot in 0..2 {
                        handle.mailbox(slot).mail(true).await.unwrap();
                    }
                    rt::sleep(Duration::from_secs(25)).await;
                    handle.shutdown();
                    handle.await.unwrap();
                    *done.borrow_mut() = true;
                }
            });
        rt::sleep(Duration::from_secs(30)).await;
        assert!(*done.borrow(), "the slots stop");
        let lines = warnings.0.lock().unwrap().clone();
        assert_eq!(lines.len(), 4, "each twice: {lines:?}");
        for (at, from) in [("mail-0", "mail-1"), ("mail-1", "mail-0")] {
            let named = |line: &&String| {
                line.starts_with(&format!("slot {at}'s mailbox is full"))
                    && line.ends_with(&format!("the first from {from}"))
            };
            assert_eq!(lines.iter().filter(named).count(), 2, "{lines:?}");
        }
    });
}
