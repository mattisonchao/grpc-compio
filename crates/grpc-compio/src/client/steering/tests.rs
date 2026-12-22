use super::*;

#[test]
fn steering_stops_after_calls_in_a_row_still_name_the_slot() {
    let steer = SteerTo::new(SlotId::new(3), STEERED_IDLE);
    steer.heard(Some(SlotId::new(3)));
    steer.heard(Some(SlotId::new(3)));
    // A call that reached its owner (no hint) resets the count, and so
    // does one whose key moved to another slot.
    steer.heard(None);
    steer.heard(Some(SlotId::new(3)));
    steer.heard(Some(SlotId::new(3)));
    steer.heard(Some(SlotId::new(1)));
    steer.heard(Some(SlotId::new(3)));
    steer.heard(Some(SlotId::new(3)));
    assert!(steer.reaches());
    steer.heard(Some(SlotId::new(3)));
    assert!(!steer.reaches(), "three in a row");
}

#[cfg(feature = "http3")]
#[test]
fn a_new_http3_dial_tries_the_slot_again_with_a_fresh_count() {
    let steer = SteerTo::new(SlotId::new(3), STEERED_IDLE);
    for _ in 0..3 {
        steer.heard(Some(SlotId::new(3)));
    }
    assert!(!steer.reaches());
    steer.redialed();
    assert!(steer.reaches());
    steer.heard(Some(SlotId::new(3)));
    steer.heard(Some(SlotId::new(3)));
    assert!(steer.reaches());
}

/// Its debug form names the slot and whether steering reaches it.
#[test]
fn debug_names_the_slot_and_whether_it_is_reached() {
    let steer = SteerTo::new(SlotId::new(3), STEERED_IDLE);
    let text = format!("{steer:?}");
    assert!(text.starts_with("SteerTo"), "{text}");
    assert!(text.contains("reaches: true"), "{text}");
    steer.served_by(Some(SlotId::new(0)));
    assert!(format!("{steer:?}").contains("reaches: false"));
}

#[test]
fn reaches_until_a_dial_names_another_slot() {
    let steer = SteerTo::new(SlotId::new(3), STEERED_IDLE);
    assert!(steer.reaches());
    let seen = steer.clone();
    steer.served_by(Some(SlotId::new(3)));
    assert!(seen.reaches());
    steer.served_by(Some(SlotId::new(0)));
    assert!(!seen.reaches());
    steer.served_by(None);
    assert!(!seen.reaches());
    steer.served_by(Some(SlotId::new(3)));
    assert!(seen.reaches());
}
