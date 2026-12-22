use super::*;

/// The default slot is a new one: accepting, with nothing to wait for.
#[test]
fn the_default_slot_is_a_new_one() {
    let state = SlotState::default();
    assert_eq!(state.phase(), SlotState::new().phase());
    assert!(state.wants_accept());
    assert_eq!(state.poll_timeout(), None);
}
