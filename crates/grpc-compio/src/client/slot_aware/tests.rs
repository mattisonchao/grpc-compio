use super::*;
use crate::client::channel::Unsent;
use crate::client::redirect::Follow;
use crate::{Code, rt};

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
                shared.connection(HOME, Some(SlotId::new(slot))).is_none(),
                "not connected yet"
            );
        }
        let steered = || shared.servers.borrow().steered_slots();
        assert_eq!(steered(), MAX_STEERED_SLOTS);
        // One slot more: no steered channel for it; its calls go on the
        // ordinary connection.
        let past = SlotId::new(slots);
        assert!(shared.connection(HOME, Some(past)).is_none());
        assert!(shared.servers.borrow().steered(HOME, past).is_none());
        assert_eq!(steered(), MAX_STEERED_SLOTS);
        // A slot that has one keeps it.
        assert!(shared.connection(HOME, Some(SlotId::new(0))).is_none());
        assert_eq!(steered(), MAX_STEERED_SLOTS);
        channel.shutdown();
    });
}

#[test]
fn only_an_unavailable_answer_with_its_request_goes_on() {
    let request = || Some(Request::new(()));
    let unavailable = Unsent::new(Status::unavailable("down"), request());
    assert!(open::next_server(unavailable).is_ok());
    let lost = Unsent::new(Status::unavailable("lost"), None);
    assert_eq!(
        open::next_server(lost).unwrap_err().code(),
        Code::Unavailable
    );
    let late = Unsent::new(Status::deadline_exceeded("late"), request());
    assert_eq!(
        open::next_server(late).unwrap_err().code(),
        Code::DeadlineExceeded
    );

    assert!(follow::next_connection(Status::unavailable("down")).is_ok());
    let failed = follow::next_connection(Status::cancelled("gone")).unwrap_err();
    assert_eq!(failed.code(), Code::Cancelled);
}

#[test]
fn a_lost_server_takes_its_ranges() {
    rt::test(|| async {
        let channel = SlotAwareChannel::new(Endpoint::from_static("http://127.0.0.1:1"))
            .seeds(["127.0.0.1:2".parse().unwrap()]);
        let shared = &channel.shared;
        let placed = Placed {
            server: 1,
            slot: None,
        };
        shared
            .ranges
            .borrow_mut()
            .insert_key(RouteKey::from(5), placed);
        // The preferred seed moves on when it is lost.
        shared.preferred.set(1);
        Follow::lost(&**shared, 1);
        assert_eq!(shared.ranges.borrow().len(), 0);
        assert_eq!(shared.preferred.get(), HOME);
        // A server that isn't the preferred one leaves it.
        shared.forget_if_unreachable(1, &Status::unavailable("down"));
        shared.forget_if_unreachable(HOME, &Status::cancelled("not a reach"));
        assert_eq!(shared.preferred.get(), HOME);
        channel.shutdown();
    });
}

#[test]
fn seeds_are_counted_once_and_need_tcp() {
    rt::test(|| async {
        let seed = || "127.0.0.1:2".parse().unwrap();
        let channel = SlotAwareChannel::new(Endpoint::from_static("http://127.0.0.1:1")).seeds([
            seed(),
            seed(),
            "127.0.0.1:1".parse().unwrap(),
        ]);
        assert_eq!(channel.shared.servers.borrow().seeds(), 2);
        channel.shutdown();
        #[cfg(unix)]
        {
            let unix =
                SlotAwareChannel::new(Endpoint::from_static("unix:/tmp/none.sock")).seeds([seed()]);
            let servers = unix.shared.servers.borrow();
            assert_eq!((servers.len(), servers.seeds()), (1, 1), "no TCP seed");
            drop(servers);
            unix.shutdown();
        }
    });
}

#[test]
fn redirects_open_at_most_max_servers() {
    rt::test(|| async {
        let channel = SlotAwareChannel::new(Endpoint::from_static("http://127.0.0.1:1"));
        let shared = &channel.shared;
        let follow = shared.follow_handle();
        let mut servers = shared.servers.borrow_mut();
        for port in 2..=u16::try_from(MAX_SERVERS).unwrap() {
            let addr = format!("127.0.0.1:{port}").parse().unwrap();
            assert!(
                servers
                    .at(&shared.endpoint, &addr, follow.clone())
                    .is_some()
            );
        }
        assert_eq!(servers.len(), MAX_SERVERS);
        let past = "127.0.0.1:9999".parse().unwrap();
        assert!(servers.at(&shared.endpoint, &past, follow).is_none());
        drop(servers);
        channel.shutdown();
    });
}
