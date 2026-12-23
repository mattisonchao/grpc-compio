use super::*;
use crate::rt;

fn authority(text: &str) -> Authority {
    text.parse().unwrap()
}

#[test]
fn any_target_address_makes_a_plain_http2_endpoint() {
    rt::test(|| async {
        for addr in [
            "10.0.0.2:7000",
            "[::1]:7000",
            "node-3.kv:7000",
            "user@host:7000",
        ] {
            let target = Target::new(&authority(addr), None);
            assert_eq!(target.scheme, Scheme::HTTP, "{addr}");
            assert_eq!(
                target.endpoint.uri().authority().map(Authority::as_str),
                Some(addr)
            );
            target.base.shutdown();
        }
    });
}

#[test]
fn the_endpoint_maker_makes_each_targets_endpoint_once() {
    rt::test(|| async {
        let made = std::rc::Rc::new(std::cell::Cell::new(0));
        let counted = made.clone();
        let make = move |addr: &Authority| {
            counted.set(counted.get() + 1);
            Endpoint::from_shared(format!("http://{addr}")).unwrap()
        };
        let pool = Pool::default();
        let target = RemoteTarget::new(authority("127.0.0.1:1"));
        for _ in 0..3 {
            let channels = pool.channel(&target, Some(&make));
            assert_eq!(channels.scheme, Scheme::HTTP);
        }
        assert_eq!(made.get(), 1);
    });
}

/// A target's slots past the bound take its ordinary channel, with no
/// steered channel of their own.
#[test]
fn steered_channels_per_target_are_bounded() {
    rt::test(|| async {
        let pool = Pool::default();
        let addr = authority("127.0.0.1:1");
        for slot in 0..=MAX_STEERED_SLOTS as u32 {
            let target = RemoteTarget::new(addr.clone()).with_slot(SlotId::new(slot));
            // Nothing serves there: no steered channel is ever ready.
            let _ = pool.channel(&target, None);
        }
        let targets = pool.targets.borrow();
        assert_eq!(targets[&addr].steered.len(), MAX_STEERED_SLOTS);
    });
}
