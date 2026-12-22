//! `Mailbox::on_shutdown`: every slot hears of a graceful shutdown before
//! the first server stops, to end the calls that don't end by themselves.

use std::cell::Cell;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use futures_channel::oneshot;
use grpc_compio::server::{
    Bridged, Call, Mailbox, Router, Server, Service, Slot, SlotBridge, SlotContext, Slots,
    SlotsHandle,
};
use grpc_compio::{Status, rt};

use super::slot_lanes::ask_at;
use super::slots::{any, end_within};
use super::slots_mailbox::Log;

const SLOTS: u32 = 2;
const SOON: Duration = Duration::from_secs(5);
/// Longer than any test may take.
const LONG: Duration = Duration::from_secs(120);
const SHORT: Duration = Duration::from_millis(200);

#[derive(Clone, Copy, PartialEq)]
enum Hook {
    /// Ends the slot's calls.
    EndsCalls,
    /// Never returns.
    Hangs,
    Panics,
}

struct Streams {
    hook: Hook,
    log: Log,
    calls: Cell<u32>,
    stopping: Cell<bool>,
}

impl Mailbox for Streams {
    type Message = oneshot::Sender<()>;

    async fn on_message(&self, _slot: &SlotContext<Self>, answer: oneshot::Sender<()>) {
        let _ = answer.send(());
    }

    async fn on_shutdown(&self, slot: &SlotContext<Self>) {
        self.log.add("told");
        match self.hook {
            Hook::EndsCalls => {
                // The mailbox goes on beside this.
                let (answer, answered) = oneshot::channel();
                slot.mailbox(slot.id()).mail(answer).await.unwrap();
                answered.await.expect("answered");
                self.stopping.set(true);
            }
            Hook::Hangs => std::future::pending().await,
            Hook::Panics if slot.id().get() == 0 => panic!("the hook fails"),
            Hook::Panics => {}
        }
    }

    async fn stop(&self, _slot: &SlotContext<Self>) {
        self.log.add("stopped");
    }
}

/// A call that ends only when `on_shutdown` ends it.
struct Endless(SlotContext<Streams>);

impl Service for Endless {
    async fn call(&self, _call: Call) -> Status {
        let streams = self.0.local();
        streams.calls.set(streams.calls.get() + 1);
        while !streams.stopping.get() {
            rt::sleep(Duration::from_millis(1)).await;
        }
        Status::ok("ended")
    }
}

/// Slots whose one server has the grace `grace`.
async fn serve(hook: Hook, grace: Duration, log: &Log) -> (SlotsHandle<Streams>, SocketAddr) {
    let log = log.clone();
    let slots = Slots::new("api", SLOTS as usize)
        .mailbox(move |_slot| Streams {
            hook,
            log: log.clone(),
            calls: Cell::new(0),
            stopping: Cell::new(false),
        })
        .add_server(move |slot| -> Router {
            Server::builder()
                .listen(any())
                .shutdown_grace(grace)
                .route_by(
                    crate::common::placements::HashPlacement::new(slot.count()),
                    crate::common::placements::shard_router,
                )
                .fallback(Endless(slot))
        })
        .serve();
    slots.ready().await.unwrap();
    let addr = slots.local_addrs()[0];
    (slots, addr)
}

/// Each slot's calls end through `on_shutdown`, by themselves, long before
/// the grace: with `shutdown`, and with a dropped handle.
#[test]
fn on_shutdown_ends_calls_that_would_wait_out_the_grace() {
    rt::block_on(async {
        for dropped in [false, true] {
            let log = Log::default();
            let (slots, addr) = serve(Hook::EndsCalls, LONG, &log).await;
            let calls: Vec<_> = (0..SLOTS)
                .map(|slot| rt::spawn(async move { ask_at(addr, slot, None).await }))
                .collect();
            let stats = slots.stats();
            let open = async {
                while stats.slots().map(|slot| slot.calls_in_flight).sum::<u64>() < u64::from(SLOTS)
                {
                    rt::sleep(Duration::from_millis(1)).await;
                }
            };
            rt::timeout(SOON, open).await.expect("the calls run");
            let slots = if dropped {
                drop(slots);
                None
            } else {
                slots.shutdown();
                Some(slots)
            };
            for call in calls {
                let status = rt::timeout(SOON, call).await.expect("it ends").unwrap();
                assert_eq!(status.message(), "ended", "{status:?}");
            }
            if let Some(slots) = slots {
                end_within(slots, SOON).await.unwrap();
            }
            log.reach(2 * SLOTS as usize).await;
            assert_eq!(log.lines(), ["told", "told", "stopped", "stopped"]);
        }
    });
}

/// A hook that never returns is dropped once the shutdown's grace, or the
/// first server's, is over; then the servers and the mailboxes stop.
#[test]
fn an_on_shutdown_that_hangs_is_cut_off() {
    rt::block_on(async {
        for (own, asked) in [(SHORT, None), (LONG, Some(SHORT))] {
            let log = Log::default();
            let (slots, _) = serve(Hook::Hangs, own, &log).await;
            let since = Instant::now();
            match asked {
                Some(grace) => slots.shutdown_with_grace(grace),
                None => slots.shutdown(),
            }
            end_within(slots, SOON).await.unwrap();
            assert!(since.elapsed() >= SHORT, "{:?}", since.elapsed());
            assert_eq!(log.lines(), ["told", "told", "stopped", "stopped"]);
        }
    });
}

/// A panic in the hook is a slot's failure: every slot stops at once,
/// however long the grace.
#[test]
fn a_panic_in_on_shutdown_stops_all() {
    rt::block_on(async {
        let log = Log::default();
        let (slots, _) = serve(Hook::Panics, LONG, &log).await;
        slots.shutdown();
        let error = end_within(slots, SOON).await.unwrap_err().to_string();
        assert!(error.contains("slot api-0 panicked"), "{error}");
    });
}

/// It runs only for a graceful shutdown of slots that served: not when a
/// slot fails, nor when they are still starting.
#[test]
fn on_shutdown_is_for_a_graceful_shutdown_of_serving_slots() {
    rt::block_on(async {
        for failing in [true, false] {
            let log = Log::default();
            let of_slots = log.clone();
            let slots = Slots::new("api", SLOTS as usize)
                .mailbox(move |_slot| Streams {
                    hook: Hook::EndsCalls,
                    log: of_slots.clone(),
                    calls: Cell::new(0),
                    stopping: Cell::new(false),
                })
                .add_server(move |slot| async move {
                    // Every mailbox is made by the time one slot goes on.
                    let (answer, answered) = oneshot::channel();
                    slot.mailbox(1 - slot.id().get()).mail(answer).await?;
                    answered.await?;
                    if failing {
                        Err("no shard")?;
                    }
                    std::future::pending::<()>().await;
                    Ok(Server::builder().listen(any()).fallback(Endless(slot)))
                })
                .serve();
            if failing {
                assert!(end_within(slots, SOON).await.is_err());
            } else {
                rt::sleep(Duration::from_millis(50)).await;
                slots.shutdown();
                end_within(slots, SOON).await.unwrap();
            }
            assert!(
                !log.lines().contains(&"told".to_owned()),
                "{:?}",
                log.lines()
            );
        }
    });
}

/// The data side of two sets: tells control, across the bridge, that it
/// stops.
struct Data(Log);

impl Mailbox for Data {
    type Message = ();

    async fn on_message(&self, _slot: &SlotContext<Self>, (): ()) {}

    async fn on_shutdown(&self, slot: &SlotContext<Self>) {
        let (heard, was_heard) = oneshot::channel();
        slot.bridge().mailbox(0).mail(heard).await.unwrap();
        was_heard.await.unwrap();
        self.0.add("data told");
    }

    async fn stop(&self, _slot: &SlotContext<Self>) {
        self.0.add("data stopped");
    }
}

impl Bridged for Data {
    type Peer = Control;
}

struct Control(Log);

impl Mailbox for Control {
    type Message = oneshot::Sender<()>;

    async fn on_message(&self, _slot: &SlotContext<Self>, heard: oneshot::Sender<()>) {
        self.0.add("control heard");
        heard.send(()).unwrap();
    }

    async fn on_shutdown(&self, _slot: &SlotContext<Self>) {
        self.0.add("control told");
    }

    async fn stop(&self, _slot: &SlotContext<Self>) {
        self.0.add("control stopped");
    }
}

impl Bridged for Control {
    type Peer = Data;
}

/// Two sets stop one after the other, each telling its slots first: the
/// data slots' hook still reaches the control slot.
#[test]
fn two_sets_stop_in_the_order_they_are_told() {
    rt::block_on(async {
        let log = Log::default();
        let link = SlotBridge::<Control, Data>::new();
        let (of_control, of_data) = (log.clone(), log.clone());
        let control = Slot::new("control")
            .mailbox(move |_slot| Control(of_control))
            .bridge(&link)
            .serve();
        let data = Slots::new("data", 1)
            .mailbox(move |_slot| Data(of_data.clone()))
            .bridge(&link)
            .serve();
        control.ready().await.unwrap();
        data.ready().await.unwrap();
        data.shutdown();
        end_within(data, SOON).await.unwrap();
        control.shutdown();
        end_within(control, SOON).await.unwrap();
        assert_eq!(
            log.lines(),
            [
                "control heard",
                "data told",
                "data stopped",
                "control told",
                "control stopped"
            ]
        );
    });
}
