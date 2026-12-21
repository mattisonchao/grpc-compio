use super::*;

/// The default core is a new one: accepting, with nothing to wait for.
#[test]
fn the_default_core_is_a_new_one() {
    let state = CoreState::default();
    assert_eq!(state.phase(), CoreState::new().phase());
    assert!(state.wants_accept());
    assert_eq!(state.poll_timeout(), None);
}
