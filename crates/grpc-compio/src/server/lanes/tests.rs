use super::*;

fn key(slot: u32) -> Key {
    (1, SlotId::new(slot))
}

#[test]
fn work_goes_to_the_server_on_its_lane() {
    let receivers = Receivers::new();
    receivers.insert(key(1), Lane::Port(10), "A");
    receivers.insert(key(1), Lane::Port(20), "B");
    assert_eq!(
        receivers.pick(key(1), Lane::Port(10), false, "a call"),
        Some("A")
    );
    assert_eq!(
        receivers.pick(key(1), Lane::Port(20), true, "a call"),
        Some("B")
    );
    // Two servers, none on the lane: nothing, even from a lone server.
    assert_eq!(receivers.pick(key(1), Lane::Port(30), true, "a call"), None);
    assert_eq!(receivers.pick(key(2), Lane::Port(10), true, "a call"), None);
}

#[test]
fn a_lone_server_takes_work_from_a_lone_server_on_another_lane() {
    let receivers = Receivers::new();
    receivers.insert(key(1), Lane::Port(10), "only");
    assert_eq!(
        receivers.pick(key(1), Lane::Port(20), true, "a call"),
        Some("only")
    );
    // Not when the slot it came from has several servers.
    assert_eq!(
        receivers.pick(key(1), Lane::Port(20), false, "a call"),
        None
    );
}

#[test]
fn removing_takes_only_the_callers_receiver() {
    let receivers = Receivers::new();
    receivers.insert(key(1), Lane::Port(10), "A");
    receivers.remove(key(1), Lane::Port(10), |r| *r == "someone else");
    assert_eq!(
        receivers.pick(key(1), Lane::Port(10), false, "a call"),
        Some("A")
    );
    receivers.remove(key(1), Lane::Port(10), |r| *r == "A");
    assert_eq!(
        receivers.pick(key(1), Lane::Port(10), false, "a call"),
        None
    );
    assert!(receivers.by_slot.borrow().is_empty());
}
