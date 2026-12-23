use super::*;

fn slots(count: usize) -> Vec<Slot> {
    Slot::set(&vec![None; count])
}

#[test]
fn a_bridge_has_two_ends() {
    let (data, control, other) = (slots(2), slots(1), slots(1));
    let lane = Lane::new(1);
    let link = ServerBridge::new().label("data-to-control");
    assert_eq!(link.name(), "bridge (data-to-control)");
    let me = (data[0].set_id(), lane);
    assert!(matches!(link.peer(me, 0), Peer::NotYet));
    // Both data slots are one end.
    let _d0 = link.attach(&data[0], lane).unwrap();
    let _d1 = link.attach(&data[1], lane).unwrap();
    assert!(matches!(link.peer(me, 0), Peer::NotYet));
    let c0 = link.attach(&control[0], Lane::new(2)).unwrap();
    let far = |from: EndId, spread| match link.peer(from, spread) {
        Peer::Ready { slot, lane } => (slot.set_id(), slot.id().get(), lane),
        _ => panic!("the far end serves"),
    };
    let control_end = (control[0].set_id(), Lane::new(2));
    assert_eq!(far(me, 5), (control_end.0, 0, control_end.1));
    // From the control end, the data end's slots, spread.
    assert_eq!(far(control_end, 1), (me.0, 1, lane));
    // A third end: another set, or another server of the data slots.
    for (slot, lane) in [(&other[0], lane), (&data[0], Lane::new(3))] {
        let Err(Error::Config(message)) = link.attach(slot, lane) else {
            panic!("a third end is a config error");
        };
        assert!(message.contains("bridge (data-to-control)"), "{message}");
    }
    // Once the control end's server stops, the data end's calls fail.
    drop(c0);
    assert!(matches!(link.peer(me, 0), Peer::Gone));
    assert_eq!(
        format!("{link:?}"),
        r#"ServerBridge { label: Some("data-to-control"), ends: 2 }"#
    );
}

#[test]
fn a_waiting_call_wakes_when_the_far_end_attaches() {
    let (data, control) = (slots(1), slots(1));
    let link = ServerBridge::new();
    assert_eq!(link.name(), "bridge");
    let _data = link.attach(&data[0], Lane::default()).unwrap();
    let me = (data[0].set_id(), Lane::default());
    let mut waiting = std::pin::pin!(link.attached(me));
    let waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    assert!(waiting.as_mut().poll(&mut cx).is_pending());
    let _control = link.attach(&control[0], Lane::default()).unwrap();
    assert!(waiting.as_mut().poll(&mut cx).is_ready());
}

// The far end attaches on its own slot, so it wakes a call waiting for it
// from that slot's thread: through the wake gate, the call's task is woken
// from its own thread, never through compio's bounded queue from the other.
#[test]
fn a_waiting_call_is_woken_through_the_gate() {
    crate::rt::test(|| async {
        let (data, control) = (slots(1), slots(1));
        let link = ServerBridge::new();
        let _data = link.attach(&data[0], Lane::default()).unwrap();
        let me = (data[0].set_id(), Lane::default());
        let mut waiting = std::pin::pin!(link.attached(me));
        let (woken_on, waker) = crate::test_support::WokenOn::waker();
        assert!(
            waiting
                .as_mut()
                .poll(&mut std::task::Context::from_waker(&waker))
                .is_pending()
        );
        let far = link.clone();
        let control = std::thread::spawn(move || far.attach(&control[0], Lane::default()))
            .join()
            .expect("the far end's slot ran")
            .unwrap();
        assert_eq!(
            woken_on.thread().await,
            Some(std::thread::current().id()),
            "woken from the far end's thread, through compio's queue",
        );
        drop(control);
    });
}
