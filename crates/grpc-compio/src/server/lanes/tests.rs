use super::*;

fn key(slot: u32) -> Key {
    (1, SlotId::new(slot))
}

#[test]
fn work_goes_to_the_server_on_its_lane() {
    let receivers = Receivers::new();
    receivers.insert(key(1), Lane::new(1), "A");
    receivers.insert(key(1), Lane::new(2), "B");
    assert_eq!(receivers.pick(key(1), Lane::new(1), "a call"), Some("A"));
    assert_eq!(receivers.pick(key(1), Lane::new(2), "a call"), Some("B"));
    // None on the lane: nothing.
    assert_eq!(receivers.pick(key(1), Lane::new(3), "a call"), None);
    assert_eq!(receivers.pick(key(2), Lane::new(1), "a call"), None);
}

#[test]
fn removing_takes_only_the_callers_receiver() {
    let receivers = Receivers::new();
    receivers.insert(key(1), Lane::new(1), "A");
    receivers.remove(key(1), Lane::new(1), |r| *r == "someone else");
    assert_eq!(receivers.pick(key(1), Lane::new(1), "a call"), Some("A"));
    receivers.remove(key(1), Lane::new(1), |r| *r == "A");
    assert_eq!(receivers.pick(key(1), Lane::new(1), "a call"), None);
    assert!(receivers.by_slot.borrow().is_empty());
}
