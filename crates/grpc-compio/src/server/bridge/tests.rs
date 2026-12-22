use super::*;

fn slot(n: u32) -> SlotId {
    SlotId::new(n)
}

#[test]
fn a_bridge_has_two_ends() {
    let (data, control, other) = (SlotGroup::new(2), SlotGroup::new(1), SlotGroup::new(1));
    let link = Bridge::new().label("data-to-control");
    let me = (data.id(), Lane::Port(1));
    assert!(matches!(link.peer(me, 0), Peer::NotYet));
    // Both data slots are one end.
    let _d0 = link.attach(&data, Lane::Port(1), slot(0)).unwrap();
    let _d1 = link.attach(&data, Lane::Port(1), slot(1)).unwrap();
    assert!(matches!(link.peer(me, 0), Peer::NotYet));
    let c0 = link.attach(&control, Lane::Port(2), slot(0)).unwrap();
    let Peer::Ready {
        group,
        slot: to,
        lane,
    } = link.peer(me, 5)
    else {
        panic!("the control end serves");
    };
    assert_eq!(
        (group.id(), to, lane),
        (control.id(), slot(0), Lane::Port(2))
    );
    // From the control end, the data end's slots, spread.
    let Peer::Ready { slot: to, .. } = link.peer((control.id(), Lane::Port(2)), 1) else {
        panic!("the data end serves");
    };
    assert_eq!(to, slot(1));
    // A third end: another group, or the data group on another port.
    for (group, lane) in [(&other, Lane::Port(1)), (&data, Lane::Port(3))] {
        let Err(Error::Config(message)) = link.attach(group, lane, slot(0)) else {
            panic!("a third end is a config error");
        };
        assert!(message.contains("(data-to-control)"), "{message}");
    }
    // Once the control end's server stops, the data end's calls fail.
    drop(c0);
    assert!(matches!(link.peer(me, 0), Peer::Gone));
    assert_eq!(
        format!("{link:?}"),
        r#"Bridge { label: Some("data-to-control"), ends: 2 }"#
    );
}

#[test]
fn a_waiting_call_wakes_when_the_far_end_attaches() {
    let (data, control) = (SlotGroup::new(1), SlotGroup::new(1));
    let link = Bridge::new();
    assert!(link.label_value().is_none());
    let _data = link.attach(&data, Lane::Portless, slot(0)).unwrap();
    let me = (data.id(), Lane::Portless);
    let mut waiting = std::pin::pin!(link.attached(me));
    let waker = std::task::Waker::noop();
    let mut cx = std::task::Context::from_waker(waker);
    assert!(waiting.as_mut().poll(&mut cx).is_pending());
    let _control = link.attach(&control, Lane::Portless, slot(0)).unwrap();
    assert!(waiting.as_mut().poll(&mut cx).is_ready());
}

#[test]
fn a_bridge_peer_names_its_bridge() {
    let peer = BridgePeer::new(Some(Arc::from("cp-dp")));
    assert_eq!(peer.label(), Some("cp-dp"));
    assert_eq!(BridgePeer::new(None).label(), None);
}
