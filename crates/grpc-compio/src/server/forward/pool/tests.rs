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

/// Targets that come and go don't pile up: one with no call for the idle
/// period is dropped at the next call to another (#247).
#[test]
fn a_target_idle_past_the_period_is_dropped() {
    rt::test(|| async {
        let idle = std::time::Duration::from_millis(40);
        let pool = Pool::with_idle(idle);
        for port in 1..=10 {
            let target = RemoteTarget::new(authority(&format!("127.0.0.1:{port}")));
            drop(pool.channel(&target, None));
            rt::sleep(idle * 2).await;
        }
        let targets = pool.targets.borrow();
        let kept: Vec<_> = targets.keys().map(Authority::as_str).collect();
        assert_eq!(kept, ["127.0.0.1:10"]);
    });
}

/// A target with a call in flight is never dropped, however long the call
/// runs; it is once the call has ended and the period has passed.
#[test]
fn a_target_with_a_call_in_flight_stays() {
    rt::test(|| async {
        let idle = std::time::Duration::from_millis(40);
        let pool = Pool::with_idle(idle);
        let long = RemoteTarget::new(authority("127.0.0.1:1"));
        let other = RemoteTarget::new(authority("127.0.0.1:2"));
        let call = pool.channel(&long, None);
        rt::sleep(idle * 2).await;
        drop(pool.channel(&other, None));
        assert!(pool.targets.borrow().contains_key(long.addr()));
        drop(call);
        rt::sleep(idle * 2).await;
        drop(pool.channel(&other, None));
        assert!(!pool.targets.borrow().contains_key(long.addr()));
        assert!(pool.targets.borrow().contains_key(other.addr()));
    });
}
