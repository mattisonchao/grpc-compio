//! Two sets that depend on each other to start. The data slots start first,
//! and their servers' closures wait for what only the control slot, started
//! second, can mail them; its own closure waits for their answers. The
//! mailboxes run while the closures wait, so this ends, and no port opens
//! before.

use std::cell::RefCell;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use futures_channel::oneshot;
use grpc_compio::rt;
use grpc_compio::server::{
    Bridged, Mailbox, Slot, SlotBridge, SlotContext, SlotHandle, Slots, SlotsHandle,
};

use super::slot_lanes::ask_at;
use super::slots::{end_within, labeled, stop};
use crate::common::HeldPort;

const DATA: u32 = 3;

struct Control;

impl Mailbox for Control {
    type Message = ();

    async fn on_message(&self, _slot: &SlotContext<Self>, (): ()) {}
}

impl Bridged for Control {
    type Peer = Shards;
}

/// The epoch the slot's shards are to serve in.
struct Epoch {
    epoch: u64,
    taken: oneshot::Sender<u32>,
}

/// A data slot's state: its server's closure waits for the epoch.
struct Shards {
    given: RefCell<Option<oneshot::Sender<u64>>>,
    epoch: RefCell<Option<oneshot::Receiver<u64>>>,
    counts: Arc<Counts>,
}

/// How many data slots have a closure that waits, or waited; and how many
/// of their mailboxes are gone.
#[derive(Default)]
struct Counts {
    waiting: AtomicU32,
    ended: AtomicU32,
}

/// Waits until `count` counts every data slot.
async fn all(count: &AtomicU32, what: &str) {
    let all = async {
        while count.load(Ordering::Acquire) < DATA {
            rt::sleep(Duration::from_millis(1)).await;
        }
    };
    rt::timeout(Duration::from_secs(10), all).await.expect(what);
}

impl Shards {
    fn new(counts: &Arc<Counts>) -> Self {
        let (given, epoch) = oneshot::channel();
        Shards {
            given: RefCell::new(Some(given)),
            epoch: RefCell::new(Some(epoch)),
            counts: counts.clone(),
        }
    }
}

impl Mailbox for Shards {
    type Message = Epoch;

    async fn on_message(&self, slot: &SlotContext<Self>, told: Epoch) {
        let given = self.given.take().expect("told once");
        given.send(told.epoch).expect("the closure waits");
        told.taken.send(slot.id().get()).expect("control waits");
    }
}

impl Bridged for Shards {
    type Peer = Control;
}

impl Drop for Shards {
    fn drop(&mut self) {
        self.counts.ended.fetch_add(1, Ordering::AcqRel);
    }
}

type Link = SlotBridge<Control, Shards>;

fn data(link: &Link, addr: SocketAddr, counts: &Arc<Counts>) -> SlotsHandle<Shards> {
    let counts = counts.clone();
    Slots::new("data", DATA as usize)
        .mailbox(move |_slot| Shards::new(&counts))
        .bridge(link)
        .add_server(move |slot| async move {
            let given = slot.local().epoch.take().expect("one server");
            slot.local().counts.waiting.fetch_add(1, Ordering::AcqRel);
            let epoch = given.await?;
            Ok(labeled(&slot, &format!("epoch {epoch}"), addr))
        })
        .serve()
}

/// Gives data slot `to` its epoch, and waits until it has it.
async fn give(slot: &SlotContext<Control>, to: u32) -> Result<(), grpc_compio::BoxError> {
    let (taken, took) = oneshot::channel();
    let message = Epoch { epoch: 7, taken };
    slot.bridge().mailbox(to).mail(message).await?;
    assert_eq!(took.await?, to);
    Ok(())
}

async fn refused(addr: SocketAddr) -> bool {
    rt::TcpStream::connect(addr).await.is_err()
}

/// `failing`: control fails once it told the first data slot.
fn control(link: &Link, addrs: [SocketAddr; 2], failing: bool) -> SlotHandle<Control> {
    Slot::new("control")
        .mailbox(|_slot| Control)
        .bridge(link)
        .add_server(move |slot| async move {
            for to in 0..DATA {
                // The last data slot still waits, and so does this one.
                for addr in addrs {
                    assert!(refused(addr).await, "{addr} is open before slot {to}");
                }
                give(&slot, to).await?;
                if failing {
                    return Err("control lost its lease".into());
                }
            }
            assert!(refused(addrs[1]).await, "control's port is open");
            Ok(labeled(&slot, "control", addrs[1]))
        })
        .serve()
}

#[test]
fn closures_may_wait_for_mail_from_a_set_started_later() {
    rt::block_on(async {
        let (link, counts) = (Link::new(), Arc::default());
        let held = [HeldPort::new().await, HeldPort::new().await];
        let addrs = held.each_ref().map(|port| port.addr);
        let data = data(&link, addrs[0], &counts);
        // The data slots run, and wait: there is no control slot yet.
        let early = rt::timeout(Duration::from_millis(50), data.ready()).await;
        assert!(early.is_err(), "nothing told them the epoch: {early:?}");
        assert!(refused(addrs[0]).await);

        let control = control(&link, addrs, false);
        let both = async { futures_util::try_join!(control.ready(), data.ready()) };
        let started = rt::timeout(Duration::from_secs(10), both).await;
        started.expect("both sets start").unwrap();
        for slot in 0..DATA {
            let answer = ask_at(addrs[0], slot, None).await;
            assert_eq!(answer.message(), format!("{slot}/epoch 7"));
        }
        assert_eq!(ask_at(addrs[1], 0, None).await.message(), "0/control");
        stop(control).await;
        stop(data).await;
    });
}

/// Control fails instead: whoever started both drops the data slots'
/// handle, and they end, though their closures still wait.
#[test]
fn dropping_the_handle_ends_closures_that_wait_for_mail() {
    rt::block_on(async {
        let (link, counts) = (Link::new(), Arc::<Counts>::default());
        let held = [HeldPort::new().await, HeldPort::new().await];
        let addrs = held.each_ref().map(|port| port.addr);
        let data = data(&link, addrs[0], &counts);
        let control = control(&link, addrs, true);
        let failed = control.ready().await.unwrap_err();
        assert!(failed.to_string().contains("lost its lease"), "{failed}");
        assert!(end_within(control, Duration::from_secs(5)).await.is_err());
        all(&counts.waiting, "every closure waits").await;
        assert_eq!(counts.ended.load(Ordering::Acquire), 0);
        drop(data);
        all(&counts.ended, "every data slot ends").await;
        assert!(refused(addrs[0]).await);
    });
}
