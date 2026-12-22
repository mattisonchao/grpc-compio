use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Waker};

use super::*;

fn set(count: usize) -> Vec<Slot> {
    Slot::set(&vec![None; count])
}

#[test]
fn a_set_numbers_its_slots() {
    let slots = Slot::set(&[None, Some(7), None]);
    let ids: Vec<u32> = slots.iter().map(|slot| slot.id().get()).collect();
    assert_eq!(ids, [0, 1, 2]);
    assert!(slots.iter().all(|slot| slot.count() == 3));
    assert_eq!(slots[1].cpu(), Some(7));
    assert_eq!(
        format!("{:?}", slots[1]),
        "Slot { id: SlotId(1), count: 3, cpu: Some(7) }"
    );
    let sibling = slots[0].sibling(SlotId::new(1)).expect("slot 1");
    assert_eq!((sibling.id(), sibling.cpu()), (SlotId::new(1), Some(7)));
    assert!(slots[0].sibling(SlotId::new(3)).is_none());
    assert_eq!(slots[0].set_id(), slots[2].set_id());
    assert_ne!(set(3)[0].set_id(), slots[0].set_id());
}

#[test]
fn send_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    assert_send_sync::<Slot>();
}

#[test]
fn jobs_run_in_order_on_the_thread_draining_the_inbox() {
    let slots = set(2);
    let (tx, rx) = std::sync::mpsc::channel();
    let send = |slot: usize, job: u32| {
        let tx = tx.clone();
        let sent = slots[slot].send(move || {
            let thread = std::thread::current().name().map(str::to_owned);
            tx.send((slot, job, thread)).unwrap();
        });
        assert!(sent.is_ok(), "the inbox is open");
    };
    // Before the slots start, jobs wait.
    send(1, 0);
    let threads: Vec<_> = slots
        .iter()
        .map(|slot| {
            let slot = slot.clone();
            std::thread::Builder::new()
                .name(format!("inbox-{}", slot.id()))
                .spawn(move || crate::rt::block_on(slot.run_inbox()))
                .unwrap()
        })
        .collect();
    for job in 1..4 {
        send(1, job);
        send(0, job);
    }
    let mut last = [None, None];
    for _ in 0..7 {
        let (slot, job, thread) = rx.recv().unwrap();
        assert_eq!(thread.as_deref(), Some(format!("inbox-{slot}").as_str()));
        assert!(last[slot] < Some(job), "in order");
        last[slot] = Some(job);
    }
    for (slot, thread) in slots.iter().zip(threads) {
        slot.close_inbox();
        thread.join().unwrap();
    }
}

#[test]
fn a_closed_inbox_rejects_and_drops_jobs() {
    let slot = set(1).remove(0);
    let token = Arc::new(());
    let held = token.clone();
    assert!(slot.send(move || drop(held)).is_ok());
    assert_eq!(Arc::strong_count(&token), 2);
    slot.close_inbox();
    assert_eq!(Arc::strong_count(&token), 1, "queued job dropped");
    let job = slot.send(|| {}).unwrap_err();
    job();
}

/// An inbox waited on twice keeps the latest waker, and wakes it on a send.
#[test]
fn a_waiting_inbox_keeps_the_latest_waker() {
    struct Flag(AtomicBool);
    impl std::task::Wake for Flag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    let slot = set(1).remove(0);
    let ran = Arc::new(AtomicBool::new(false));
    let mut draining = std::pin::pin!(slot.clone().run_inbox());
    let first = Arc::new(Flag(AtomicBool::new(false)));
    let second = Arc::new(Flag(AtomicBool::new(false)));
    for flag in [&first, &second] {
        let waker = Waker::from(flag.clone());
        let polled = draining.as_mut().poll(&mut Context::from_waker(&waker));
        assert!(polled.is_pending());
    }
    let runs = ran.clone();
    assert!(
        slot.send(move || runs.store(true, Ordering::SeqCst))
            .is_ok()
    );
    assert!(second.0.load(Ordering::SeqCst));
    assert!(!first.0.load(Ordering::SeqCst));
    let polled = draining.poll(&mut Context::from_waker(Waker::noop()));
    assert!(polled.is_pending());
    assert!(ran.load(Ordering::SeqCst));
}
