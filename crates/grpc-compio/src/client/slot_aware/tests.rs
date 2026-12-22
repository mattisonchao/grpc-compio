use super::*;
use crate::rt;

#[test]
fn a_slot_past_the_steered_limit_goes_on_the_ordinary_connection() {
    rt::test(|| async {
        // Nothing listens there, and no dial runs anyway: the test never
        // yields, so the steered channels' background connects never start.
        let channel = SlotAwareChannel::new(Endpoint::from_static("http://127.0.0.1:1"));
        let shared = &channel.shared;
        let slots = u32::try_from(MAX_STEERED_SLOTS).unwrap();
        for slot in 0..slots {
            assert!(
                shared.connection(Some(SlotId::new(slot))).is_none(),
                "not connected yet"
            );
        }
        assert_eq!(shared.steered.borrow().len(), MAX_STEERED_SLOTS);
        // One slot more: no steered channel for it; its calls go on the
        // ordinary connection.
        let past = SlotId::new(slots);
        assert!(shared.connection(Some(past)).is_none());
        assert!(!shared.steered.borrow().contains_key(&past));
        assert_eq!(shared.steered.borrow().len(), MAX_STEERED_SLOTS);
        // A slot that has one keeps it.
        assert!(shared.connection(Some(SlotId::new(0))).is_none());
        assert_eq!(shared.steered.borrow().len(), MAX_STEERED_SLOTS);
        channel.shutdown();
    });
}
