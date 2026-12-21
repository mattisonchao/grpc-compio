use super::*;

#[test]
fn nothing_happens_before_the_first_call() {
    let mut h = H::new(Policy::RoundRobin);
    assert_eq!(h.view(), "idle");
    assert!(h.resolved(&[1, 2]).is_empty(), "kept for the first call");
    assert_eq!(h.owner.subchannels().count(), 0);
}

#[test]
fn the_first_call_starts_the_resolver_once() {
    let mut h = H::new(Policy::RoundRobin);
    assert_eq!(h.ev(Event::ExitIdle), ["start resolver"]);
    assert!(h.ev(Event::ExitIdle).is_empty(), "no list yet");
    assert_eq!(
        h.resolved(&[1, 2]),
        [
            "create 1 10.0.0.1",
            "create 2 10.0.0.2",
            "connect 1",
            "connect 2",
            "publish"
        ]
    );
    assert_eq!(h.view(), "connecting");
}

#[test]
fn a_list_known_before_the_first_call_is_used_then() {
    let mut h = H::new(Policy::RoundRobin);
    h.resolved(&[1]);
    assert_eq!(
        h.ev(Event::ExitIdle),
        [
            "start resolver",
            "create 1 10.0.0.1",
            "connect 1",
            "publish"
        ]
    );
}

#[test]
fn a_fixed_list_has_no_resolver() {
    let mut h = H {
        owner: ChannelOwner::with_endpoints(Policy::RoundRobin, 2, 1),
        now: Instant::now(),
    };
    assert_eq!(
        h.ev(Event::ExitIdle),
        [
            "create 1 endpoint 0",
            "create 2 endpoint 1",
            "connect 1",
            "connect 2",
            "publish"
        ]
    );
}

#[test]
fn ready_subchannels_are_published() {
    let mut h = H::new(Policy::RoundRobin);
    h.ev(Event::ExitIdle);
    h.resolved(&[1, 2]);
    assert_eq!(h.sub(1, SubchannelState::Connecting), Vec::<String>::new());
    assert_eq!(h.sub(1, SubchannelState::Ready), ["publish"]);
    assert_eq!(h.view(), "ready [1]");
    assert_eq!(h.sub(2, SubchannelState::Ready), ["publish"]);
    assert_eq!(h.view(), "ready [1, 2]");
    assert!(matches!(
        h.owner.subchannels().find(|(id, _)| *id == 2),
        Some((2, SubchannelState::Ready))
    ));
}

#[test]
fn new_connections_of_a_ready_subchannel_republish() {
    let mut h = H::new(Policy::RoundRobin);
    h.ev(Event::ExitIdle);
    h.resolved(&[1, 2]);
    h.sub(1, SubchannelState::Ready);
    assert_eq!(h.ev(Event::SubchannelConns { id: 1 }), ["publish"]);
    assert!(
        h.ev(Event::SubchannelConns { id: 2 }).is_empty(),
        "not in the picker"
    );
    assert!(h.ev(Event::SubchannelConns { id: 9 }).is_empty());
}

#[test]
fn a_failed_subchannel_leaves_the_picker_and_asks_to_resolve() {
    let mut h = H::new(Policy::RoundRobin);
    h.ev(Event::ExitIdle);
    h.resolved(&[1, 2]);
    h.sub(1, SubchannelState::Ready);
    h.sub(2, SubchannelState::Ready);
    let out = h.sub(1, SubchannelState::Idle);
    assert!(out.contains(&"publish".to_owned()), "{out:?}");
    assert!(out.contains(&"resolve now".to_owned()), "{out:?}");
    assert_eq!(h.view(), "ready [2]");
}

#[test]
fn every_subchannel_failing_fails_calls() {
    let mut h = H::new(Policy::RoundRobin);
    h.ev(Event::ExitIdle);
    h.resolved(&[1]);
    h.sub(1, SubchannelState::Connecting);
    h.sub(1, failure("refused"));
    assert!(h.view().starts_with("failed: "), "{}", h.view());
    assert!(h.view().contains("refused"), "{}", h.view());
}

#[test]
fn an_address_that_goes_away_is_removed() {
    let mut h = H::new(Policy::RoundRobin);
    h.ev(Event::ExitIdle);
    h.resolved(&[1, 2]);
    h.sub(1, SubchannelState::Ready);
    h.sub(2, SubchannelState::Ready);
    let out = h.resolved(&[2]);
    assert!(out.contains(&"remove 1".to_owned()), "{out:?}");
    assert_eq!(h.view(), "ready [2]");
    // Its late updates are ignored.
    assert!(h.sub(1, SubchannelState::Idle).is_empty());
    assert_eq!(h.owner.subchannels().count(), 1);
}

#[test]
fn a_resolver_error_with_no_addresses_fails_calls() {
    let mut h = H::new(Policy::PickFirst);
    h.ev(Event::ExitIdle);
    h.ev(Event::Resolved(Err(Status::unavailable("no such host"))));
    assert!(h.view().contains("no such host"), "{}", h.view());
    // Addresses arrive: back to connecting.
    let out = h.resolved(&[1]);
    assert!(out.contains(&"connect 1".to_owned()), "{out:?}");
}

#[test]
fn pick_first_connects_to_one_address_and_idles_after_it_ends() {
    let mut h = H::new(Policy::PickFirst);
    h.ev(Event::ExitIdle);
    let out = h.resolved(&[1, 2]);
    assert_eq!(
        out.iter().filter(|a| a.starts_with("connect")).count(),
        1,
        "{out:?}"
    );
    h.sub(1, SubchannelState::Connecting);
    h.sub(1, SubchannelState::Ready);
    assert_eq!(h.view(), "ready [1]");
    h.sub(1, SubchannelState::Idle);
    assert_eq!(h.view(), "idle");
    // The next call wakes the policy.
    let out = h.ev(Event::ExitIdle);
    assert!(out.iter().any(|a| a.starts_with("connect")), "{out:?}");
}

#[test]
fn close_closes_every_subchannel_and_starts_over_on_the_next_call() {
    let mut h = H::new(Policy::RoundRobin);
    h.ev(Event::ExitIdle);
    h.resolved(&[1, 2]);
    h.sub(1, SubchannelState::Ready);
    assert_eq!(h.ev(Event::Close), ["close 1", "close 2", "publish"]);
    assert_eq!(h.view(), "idle");
    assert_eq!(h.owner.subchannels().count(), 0);
    assert!(h.sub(1, SubchannelState::Idle).is_empty());
    // The resolver is still running; the latest list is used again.
    assert_eq!(
        h.ev(Event::ExitIdle),
        [
            "create 3 10.0.0.1",
            "create 4 10.0.0.2",
            "connect 3",
            "connect 4",
            "publish"
        ]
    );
}

#[test]
fn entering_idle_drains_every_subchannel_and_starts_over_on_the_next_call() {
    let mut h = H::new(Policy::RoundRobin);
    h.ev(Event::ExitIdle);
    h.resolved(&[1, 2]);
    h.sub(1, SubchannelState::Ready);
    assert_eq!(h.ev(Event::EnterIdle), ["remove 1", "remove 2", "publish"]);
    assert_eq!(h.view(), "idle");
    assert_eq!(h.owner.subchannels().count(), 0);
    // A list that comes while idle waits for the next call.
    assert!(h.resolved(&[3]).is_empty());
    assert_eq!(
        h.ev(Event::ExitIdle),
        ["create 3 10.0.0.3", "connect 3", "publish"]
    );
}

#[test]
fn updates_after_close_wait_for_the_next_call() {
    let mut h = H::new(Policy::RoundRobin);
    h.ev(Event::ExitIdle);
    h.resolved(&[1]);
    h.ev(Event::Close);
    assert!(h.resolved(&[2]).is_empty());
    let out = h.ev(Event::ExitIdle);
    assert_eq!(out[0], "create 2 10.0.0.2");
}

#[test]
fn a_configured_policy_runs_over_the_subchannels() {
    let policy = Policy::from_json(r#"[{"ring_hash_experimental": {}}]"#).unwrap();
    let mut h = H::new(policy);
    h.ev(Event::ExitIdle);
    // ring_hash connects lazily: nothing until a pick asks.
    assert_eq!(
        h.resolved(&[1, 2]),
        ["create 1 10.0.0.1", "create 2 10.0.0.2", "publish"]
    );
    assert_eq!(h.view(), "idle");
    assert_eq!(h.ev(Event::Connect { id: 2 }), ["connect 2"]);
    assert!(h.ev(Event::Connect { id: 9 }).is_empty(), "unknown");
    h.sub(2, SubchannelState::Connecting);
    assert_eq!(h.sub(2, SubchannelState::Ready), ["publish"]);
    assert_eq!(h.view(), "ready [2]");
}

#[test]
fn the_policy_timer_and_load_reports_reach_the_policy() {
    let policy = Policy::from_json(
        r#"[{"weighted_round_robin": {"blackoutPeriod": "0s", "weightUpdatePeriod": "1s"}}]"#,
    )
    .unwrap();
    let mut h = H::new(policy);
    assert_eq!(h.owner.poll_timeout(), None, "inactive");
    h.ev(Event::ExitIdle);
    h.resolved(&[1, 2]);
    assert_eq!(h.owner.poll_timeout(), None, "nothing ready");
    h.sub(1, SubchannelState::Ready);
    h.sub(2, SubchannelState::Ready);
    let due = h.owner.poll_timeout().expect("the weight update");
    assert_eq!(due, h.now + Duration::from_secs(1));
    let report = |qps| LoadReport {
        qps,
        cpu_utilization: 1.0,
        ..LoadReport::default()
    };
    assert!(
        h.ev(Event::LoadReport {
            id: 1,
            report: report(100.0)
        })
        .is_empty()
    );
    h.ev(Event::LoadReport {
        id: 2,
        report: report(300.0),
    });
    assert!(h.ev(Event::Timer).is_empty(), "not due yet");
    h.now = due;
    assert_eq!(h.ev(Event::Timer), ["publish"]);
    // Picks follow the weights: 1 in 4 to subchannel 1.
    let (snapshot, _) = {
        let board: Board<u8> = Watch::new(Snapshot::idle());
        let handles = [(1, 1u8), (2, 2u8)].into_iter().collect();
        board.publish(Snapshot::new(
            h.owner.view(),
            handles,
            Box::new([]),
            Box::new([]),
        ));
        board.current()
    };
    let md = MetadataMap::new();
    let mut ones = 0;
    for _ in 0..400 {
        match snapshot.pick(&args(&md), false, None) {
            Pick::Go { handle: 1, .. } => ones += 1,
            Pick::Go { .. } => {}
            other => panic!("{other:?}"),
        }
    }
    assert!((99..=101).contains(&ones), "{ones}");
}
