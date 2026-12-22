use super::*;
use std::task::Waker;

#[test]
fn send_sync() {
    fn assert_send_sync<T: Send + Sync>() {}
    fn assert_send<T: Send>() {}
    assert_send_sync::<CoreGroup>();
    assert_send_sync::<CoreHandle>();
    assert_send::<Inbox>();
}

#[test]
fn inbox_taken_once() {
    let group = CoreGroup::new(2);
    assert!(group.take_inbox(CoreId::new(1)).is_some());
    assert!(group.take_inbox(CoreId::new(1)).is_none());
    assert!(group.take_inbox(CoreId::new(0)).is_some());
}

#[test]
fn a_core_is_claimed_once_until_released() {
    let group = CoreGroup::new(2);
    let (zero, one) = (CoreId::new(0), CoreId::new(1));
    assert!(!group.is_claimed(one));
    let claim = group.claim(one).expect("a free core");
    assert!(group.is_claimed(one));
    assert!(group.claim(one).is_none(), "held by the first claim");
    assert!(!group.is_claimed(zero), "other cores stay free");
    assert!(group.clone().claim(zero).is_some());
    drop(claim);
    assert!(!group.is_claimed(one));
    assert!(group.claim(one).is_some(), "free again once released");
}

#[test]
fn queued_in_order_and_closed() {
    let group = CoreGroup::new(1);
    let mut inbox = group.take_inbox(CoreId::new(0)).unwrap();
    let (tx, rx) = std::sync::mpsc::channel();
    let handle = group.handle(CoreId::new(0));
    for i in 0..3 {
        let tx = tx.clone();
        assert!(handle.send(move || tx.send(i).unwrap()).is_ok());
    }
    while let Some(job) = inbox.try_recv() {
        job();
    }
    assert_eq!(rx.try_iter().collect::<Vec<_>>(), [0, 1, 2]);
    group.close();
    assert!(handle.send(|| {}).is_err());
}

#[test]
fn dropped_inbox_rejects_and_drops_jobs() {
    let group = CoreGroup::new(1);
    let inbox = group.take_inbox(CoreId::new(0)).unwrap();
    let handle = group.handle(CoreId::new(0));
    let token = Arc::new(());
    let held = token.clone();
    assert!(handle.send(move || drop(held)).is_ok());
    assert_eq!(Arc::strong_count(&token), 2);
    drop(inbox);
    assert_eq!(Arc::strong_count(&token), 1, "queued job dropped");
    let job = handle.send(|| {}).unwrap_err();
    job();
}

#[test]
fn jobs_run_on_the_thread_draining_the_inbox() {
    let group = CoreGroup::new(2);
    let threads: Vec<_> = (0..2)
        .map(|core| {
            let inbox = group.take_inbox(CoreId::new(core)).unwrap();
            std::thread::Builder::new()
                .name(format!("inbox-{core}"))
                .spawn(move || crate::rt::block_on(inbox.run()))
                .unwrap()
        })
        .collect();
    let (tx, rx) = std::sync::mpsc::channel();
    for core in [1, 0, 1] {
        let tx = tx.clone();
        group
            .handle(CoreId::new(core))
            .send(move || {
                let thread = std::thread::current().name().map(str::to_owned);
                tx.send((core, thread)).unwrap();
            })
            .unwrap_or_else(|_| panic!("the inbox is open"));
    }
    for _ in 0..3 {
        let (core, thread) = rx.recv().unwrap();
        assert_eq!(thread.as_deref(), Some(format!("inbox-{core}").as_str()));
    }
    group.close();
    for thread in threads {
        thread.join().unwrap();
    }
}

#[test]
#[should_panic]
fn out_of_range_panics() {
    CoreGroup::new(2).handle(CoreId::new(2));
}

/// The group, a handle and an inbox describe themselves by size and core.
#[test]
fn debug_names_sizes_and_cores() {
    let group = CoreGroup::new(2);
    assert_eq!(format!("{group:?}"), "CoreGroup { cores: 2 }");
    let handle = group.handle(CoreId::new(1));
    let inbox = group.take_inbox(CoreId::new(1)).unwrap();
    assert_eq!(
        format!("{handle:?}"),
        format!("CoreHandle({:?})", CoreId::new(1))
    );
    assert_eq!(format!("{inbox:?}"), format!("Inbox({:?})", CoreId::new(1)));
}

/// An inbox waited on twice keeps the latest waker, and wakes it on a send.
#[test]
fn a_waiting_inbox_keeps_the_latest_waker() {
    use std::task::{Context, Wake};

    struct Flag(AtomicBool);
    impl Wake for Flag {
        fn wake(self: Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    let group = CoreGroup::new(1);
    let mut inbox = group.take_inbox(CoreId::new(0)).unwrap();
    let mut recv = std::pin::pin!(inbox.recv());
    let first = Arc::new(Flag(AtomicBool::new(false)));
    let second = Arc::new(Flag(AtomicBool::new(false)));
    let waker = Waker::from(first.clone());
    assert!(
        recv.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    let waker = Waker::from(second.clone());
    assert!(
        recv.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_pending()
    );
    assert!(group.handle(CoreId::new(0)).send(|| {}).is_ok());
    assert!(second.0.load(Ordering::SeqCst));
    assert!(!first.0.load(Ordering::SeqCst));
    assert!(
        recv.as_mut()
            .poll(&mut Context::from_waker(&waker))
            .is_ready()
    );
}
