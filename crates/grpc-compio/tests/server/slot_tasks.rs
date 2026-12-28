//! `SlotContext::spawn`: a task the slot stands or falls with. A panic or an
//! error stops the slots and the handle returns it; a task still running
//! when the slots stop is cancelled.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use grpc_compio::server::{Call, Mailbox, Server, Service, SlotContext, Slots};
use grpc_compio::{Code, Status, rt};

use super::slot_lanes::ask_at;
use super::slots::{any, end_within, labeled, set, stop};
use crate::common::placements::{HashPlacement, shard_router};

const SOON: Duration = Duration::from_secs(5);
const SHORT: Duration = Duration::from_millis(20);

#[derive(Clone, Copy)]
enum Ends {
    Ok,
    Err,
    Panic,
}

/// Ends as `ends` says once `go` is set; sets `ended` first.
async fn when_told(
    ends: Ends,
    go: Arc<AtomicBool>,
    ended: Arc<AtomicBool>,
) -> Result<(), &'static str> {
    set(&go).await;
    ended.store(true, Ordering::Release);
    match ends {
        Ends::Ok => Ok(()),
        Ends::Err => Err("the task failed"),
        Ends::Panic => panic!("the task panics, as the test asks"),
    }
}

/// Two slots; slot 1 spawns a task that ends as `ends` says once the slots
/// serve. How the slots end, once told to stop if they are still serving
/// after the task ended.
async fn slot_1_task(ends: Ends) -> Result<(), grpc_compio::transport::Error> {
    let flags = <(Arc<AtomicBool>, Arc<AtomicBool>)>::default();
    let (go, ended) = flags.clone();
    let handle = Slots::new("api", 2)
        .add_server(move |slot| {
            if slot.id().get() == 1 {
                let (go, ended) = flags.clone();
                slot.spawn(when_told(ends, go, ended));
            }
            labeled(&slot, "A", any())
        })
        .serve();
    handle.ready().await.unwrap();
    let addr = handle.local_addrs()[0];
    go.store(true, Ordering::Release);
    set(&ended).await;
    if let Ends::Ok = ends {
        // The slot serves on.
        rt::sleep(SHORT).await;
        let answer = ask_at(addr, 1, None).await;
        assert_eq!(answer.code(), Code::Ok, "{answer:?}");
        assert_eq!(answer.message(), "1/A");
        handle.shutdown();
    }
    end_within(handle, SOON).await
}

#[test]
fn a_task_that_panics_stops_the_slots() {
    let ended = rt::block_on(slot_1_task(Ends::Panic)).unwrap_err();
    assert_eq!(ended.to_string(), "slot api-1 panicked");
}

#[test]
fn a_task_that_fails_stops_the_slots() {
    let ended = rt::block_on(slot_1_task(Ends::Err)).unwrap_err();
    assert_eq!(ended.to_string(), "the task failed");
}

#[test]
fn a_task_that_ends_ok_leaves_the_slots_serving() {
    rt::block_on(slot_1_task(Ends::Ok)).unwrap();
}

/// Answers once `finish` is set; sets `called` first.
struct Held {
    called: Arc<AtomicBool>,
    finish: Arc<AtomicBool>,
}

impl Service for Held {
    async fn call(&self, _call: Call) -> Status {
        self.called.store(true, Ordering::Release);
        set(&self.finish).await;
        Status::ok("held")
    }
}

/// Unlike a panic, a task's error stops the slot as a server's error does:
/// the call in flight on it gets its grace.
#[test]
fn a_task_error_leaves_calls_in_flight_their_grace() {
    rt::block_on(async {
        let flags = <(Arc<AtomicBool>, Arc<AtomicBool>, Arc<AtomicBool>)>::default();
        let (called, finish, fail) = flags.clone();
        let handle = Slots::new("api", 1)
            .add_server(move |slot| {
                let (called, finish, fail) = flags.clone();
                slot.spawn(async move {
                    set(&fail).await;
                    Err::<(), _>("the task failed")
                });
                Server::builder()
                    .listen(any())
                    .shutdown_grace(Some(SOON))
                    .route_by(HashPlacement::new(slot.count()), shard_router)
                    .fallback(Held { called, finish })
            })
            .serve();
        handle.ready().await.unwrap();
        let addr = handle.local_addrs()[0];
        let call = rt::spawn(async move { ask_at(addr, 0, None).await });
        set(&called).await;
        fail.store(true, Ordering::Release);
        // The slot stops, but lets the call end.
        rt::sleep(SHORT).await;
        finish.store(true, Ordering::Release);
        let answer = call.await.unwrap();
        assert_eq!(answer.code(), Code::Ok, "{answer:?}");
        let ended = end_within(handle, SOON).await.unwrap_err();
        assert_eq!(ended.to_string(), "the task failed");
    });
}

/// A closure that panics after a task was spawned on its slot: the slots
/// stop with the panic, as without the task.
#[test]
fn a_closure_that_panics_beside_a_task_stops_the_slots() {
    rt::block_on(async {
        let handle = Slots::new("api", 2)
            .add_server(|slot| {
                slot.spawn(std::future::pending::<Result<(), &'static str>>());
                if slot.id().get() == 1 {
                    panic!("the closure panics, as the test asks");
                }
                labeled(&slot, "A", any())
            })
            .serve();
        let ended = end_within(handle, SOON).await.unwrap_err();
        assert_eq!(ended.to_string(), "slot api-1 panicked");
    });
}

/// A mailbox that only takes its messages.
struct Idle;

impl Mailbox for Idle {
    type Message = ();

    async fn on_message(&self, _slot: &SlotContext<Self>, _message: ()) {}
}

/// A task the mailbox's closure spawns, before the slot watches its tasks,
/// is watched all the same: its error stops the slots.
#[test]
fn a_task_spawned_by_the_mailbox_closure_stops_the_slots() {
    rt::block_on(async {
        let handle = Slots::new("api", 2)
            .mailbox(|slot| {
                if slot.id().get() == 1 {
                    slot.spawn(async { Err::<(), _>("the mailbox's task failed") });
                }
                Idle
            })
            .add_server(|slot| labeled(&slot, "A", any()))
            .serve();
        let ended = end_within(handle, SOON).await.unwrap_err();
        assert_eq!(ended.to_string(), "the mailbox's task failed");
    });
}

/// Two tasks spawned in a row: the second is watched as the first is, and
/// its error stops the slots.
#[test]
fn the_second_of_two_tasks_spawned_in_a_row_stops_the_slots() {
    rt::block_on(async {
        let handle = Slots::new("api", 2)
            .add_server(|slot| {
                if slot.id().get() == 1 {
                    slot.spawn(std::future::pending::<Result<(), &'static str>>());
                    slot.spawn(async { Err::<(), _>("the second task failed") });
                }
                labeled(&slot, "A", any())
            })
            .serve();
        let ended = end_within(handle, SOON).await.unwrap_err();
        assert_eq!(ended.to_string(), "the second task failed");
    });
}

/// Sets its flag when dropped, after a while: whoever goes on before the
/// drop is done finds the flag unset.
struct Dropped(Arc<AtomicBool>);

impl Drop for Dropped {
    fn drop(&mut self) {
        std::thread::sleep(SHORT);
        self.0.store(true, Ordering::Release);
    }
}

/// The task is gone, what it held dropped, by the time the handle says the
/// slots ended.
#[test]
fn a_shutdown_cancels_a_running_task() {
    rt::block_on(async {
        let (started, dropped) = <(Arc<AtomicBool>, Arc<AtomicBool>)>::default();
        let flags = (started.clone(), dropped.clone());
        let handle = Slots::new("api", 2)
            .add_server(move |slot| {
                let (started, dropped) = flags.clone();
                slot.spawn(async move {
                    let _dropped = Dropped(dropped);
                    started.store(true, Ordering::Release);
                    std::future::pending::<Result<(), &'static str>>().await
                });
                labeled(&slot, "A", any())
            })
            .serve();
        handle.ready().await.unwrap();
        set(&started).await;
        assert!(!dropped.load(Ordering::Acquire), "the task runs on");
        stop(handle).await;
        assert!(dropped.load(Ordering::Acquire), "the task was cancelled");
    });
}

/// A mailbox whose `stop` notes whether the slot's task is gone.
struct AfterTheTask {
    dropped: Arc<AtomicBool>,
    gone: Arc<AtomicBool>,
}

impl Mailbox for AfterTheTask {
    type Message = ();

    async fn on_message(&self, _slot: &SlotContext<Self>, _message: ()) {}

    async fn stop(&self, _slot: &SlotContext<Self>) {
        let gone = self.dropped.load(Ordering::Acquire);
        self.gone.store(gone, Ordering::Release);
    }
}

/// A cancelled task is dropped before the mailbox's `stop` runs, so `stop`
/// may put away what the task used.
#[test]
fn a_cancelled_task_is_gone_before_the_mailbox_stops() {
    rt::block_on(async {
        let (dropped, gone) = <(Arc<AtomicBool>, Arc<AtomicBool>)>::default();
        let (held, noted) = (dropped.clone(), gone.clone());
        let handle = Slots::new("api", 1)
            .mailbox(move |slot| {
                let held = Dropped(held.clone());
                slot.spawn(async move {
                    let _held = held;
                    std::future::pending::<Result<(), &'static str>>().await
                });
                AfterTheTask {
                    dropped: dropped.clone(),
                    gone: noted.clone(),
                }
            })
            .add_server(|slot| labeled(&slot, "A", any()))
            .serve();
        handle.ready().await.unwrap();
        stop(handle).await;
        assert!(gone.load(Ordering::Acquire), "the task was gone by then");
    });
}

/// A mailbox whose `stop` spawns a task, too late to run.
struct Late(Arc<AtomicBool>);

impl Mailbox for Late {
    type Message = ();

    async fn on_message(&self, _slot: &SlotContext<Self>, _message: ()) {}

    async fn stop(&self, slot: &SlotContext<Self>) {
        let ran = self.0.clone();
        slot.spawn(async move {
            ran.store(true, Ordering::Release);
            Ok::<(), &'static str>(())
        });
        // It would have run by now.
        rt::sleep(SHORT).await;
    }
}

#[test]
fn a_task_spawned_once_the_slot_stopped_never_runs() {
    rt::block_on(async {
        let ran = Arc::new(AtomicBool::new(false));
        let late = ran.clone();
        let handle = Slots::new("api", 1)
            .mailbox(move |_slot| Late(late.clone()))
            .add_server(|slot| labeled(&slot, "A", any()))
            .serve();
        handle.ready().await.unwrap();
        stop(handle).await;
        assert!(!ran.load(Ordering::Acquire), "the late task never ran");
    });
}
