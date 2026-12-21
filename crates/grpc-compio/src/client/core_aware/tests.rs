use super::*;
use crate::rt;

#[test]
fn a_core_past_the_steered_limit_goes_on_the_ordinary_connection() {
    rt::test(|| async {
        // Nothing listens there, and no dial runs anyway: the test never
        // yields, so the steered channels' background connects never start.
        let channel = CoreAwareChannel::new(Endpoint::from_static("http://127.0.0.1:1"));
        let shared = &channel.shared;
        let cores = u32::try_from(MAX_STEERED_CORES).unwrap();
        for core in 0..cores {
            assert!(
                shared.connection(Some(CoreId::new(core))).is_none(),
                "not connected yet"
            );
        }
        assert_eq!(shared.steered.borrow().len(), MAX_STEERED_CORES);
        // One core more: no steered channel for it; its calls go on the
        // ordinary connection.
        let past = CoreId::new(cores);
        assert!(shared.connection(Some(past)).is_none());
        assert!(!shared.steered.borrow().contains_key(&past));
        assert_eq!(shared.steered.borrow().len(), MAX_STEERED_CORES);
        // A core that has one keeps it.
        assert!(shared.connection(Some(CoreId::new(0))).is_none());
        assert_eq!(shared.steered.borrow().len(), MAX_STEERED_CORES);
        channel.shutdown();
    });
}
