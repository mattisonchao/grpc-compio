//! Snapshots.

use super::*;

#[test]
fn shutdown_closes_every_subchannel_and_stops_the_resolver_for_good() {
    let mut h = H::new(Policy::RoundRobin);
    h.ev(Event::ExitIdle);
    h.resolved(&[1, 2]);
    h.sub(1, SubchannelState::Ready);
    assert_eq!(
        h.ev(Event::Shutdown),
        ["close 1", "close 2", "publish", "stop resolver"]
    );
    assert_eq!(h.view(), "shutdown");
    assert_eq!(h.owner.subchannels().count(), 0);
    // Nothing starts it again.
    assert!(h.ev(Event::ExitIdle).is_empty());
    assert!(h.resolved(&[3]).is_empty());
    assert!(h.sub(1, SubchannelState::Idle).is_empty());
    assert!(h.ev(Event::Close).is_empty());
    assert!(h.ev(Event::Shutdown).is_empty());
    assert_eq!(h.view(), "shutdown");
}

#[test]
fn shutdown_before_the_first_call_has_no_resolver_to_stop() {
    let mut h = H::new(Policy::PickFirst);
    assert_eq!(h.ev(Event::Shutdown), ["publish"]);
    assert_eq!(h.view(), "shutdown");
    assert!(h.ev(Event::ExitIdle).is_empty());
}

/// A shut-down snapshot fails every call, even one that waits for ready
/// or has a custom picker, and shows SHUTDOWN.
#[test]
fn a_shut_down_snapshot_fails_every_call() {
    let md = MetadataMap::new();
    let mut owner = owner(Policy::RoundRobin);
    let mut out = Vec::new();
    owner.handle(Event::Shutdown, Instant::now(), &mut out);
    let from_view: Snapshot<u8> =
        Snapshot::new(owner.view(), BTreeMap::new(), Box::new([]), Box::new([]));
    for shut in [Snapshot::<u8>::shutdown(), from_view] {
        assert_eq!(shut.connectivity(), ConnectivityState::Shutdown);
        let choose = |_: &[u8]| 0usize;
        for (wait_for_ready, custom) in [(false, None), (true, None), (true, Some(&choose as _))] {
            match shut.pick(&args(&md), wait_for_ready, custom) {
                Pick::Fail(status) => assert_eq!(status.code(), crate::Code::Cancelled),
                other => panic!("{other:?}"),
            }
        }
    }
}

#[test]
fn a_snapshot_tells_calls_what_to_do() {
    let md = MetadataMap::new();
    let idle: Snapshot<u8> = Snapshot::idle();
    assert!(matches!(
        idle.pick(&args(&md), false, None),
        Pick::Queue {
            exit_idle: true,
            connect: None
        }
    ));
    let mut owner = owner(Policy::PickFirst);
    let now = Instant::now();
    let mut out = Vec::new();
    owner.handle(Event::ExitIdle, now, &mut out);
    owner.handle(Event::Resolved(Ok(update(&[1]))), now, &mut out);
    let connecting: Snapshot<u8> =
        Snapshot::new(owner.view(), BTreeMap::new(), Box::new([]), Box::new([]));
    assert!(matches!(
        connecting.pick(&args(&md), false, None),
        Pick::Queue {
            exit_idle: false,
            connect: None
        }
    ));
    let state = SubchannelState::TransientFailure(Status::unavailable("down"));
    owner.handle(Event::Subchannel { id: 1, state }, now, &mut out);
    let failed: Snapshot<u8> =
        Snapshot::new(owner.view(), BTreeMap::new(), Box::new([]), Box::new([]));
    assert!(matches!(
        failed.pick(&args(&md), true, None),
        Pick::Queue {
            exit_idle: false,
            ..
        }
    ));
    match failed.pick(&args(&md), false, None) {
        Pick::Fail(status) => assert_eq!(status.message(), "down"),
        other => panic!("{other:?}"),
    }
    let ready = ready_snapshot(&[10, 20, 30]);
    assert!(ready.is_ready() && !failed.is_ready());
    let picked: BTreeSet<u8> = (0..3)
        .map(|_| match ready.pick(&args(&md), false, None) {
            Pick::Go { handle, .. } => *handle,
            other => panic!("{other:?}"),
        })
        .collect();
    assert_eq!(picked.len(), 3, "in turn");
    // A custom picker chooses among the ready handles; its index wraps.
    let second = |ready: &[u8]| ready.len() + 1;
    assert!(matches!(
        ready.pick(&args(&md), false, Some(&second)),
        Pick::Go {
            handle: 20,
            id: 2,
            ..
        }
    ));
}

struct Count(AtomicUsize);

impl Wake for Count {
    fn wake(self: Arc<Self>) {
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

#[test]
fn publishing_wakes_queued_calls_once() {
    let board: Board<u8> = Watch::new(Snapshot::idle());
    let (first, version) = board.current();
    assert!(!first.is_ready());

    let count = Arc::new(Count(AtomicUsize::new(0)));
    let waker = Waker::from(count.clone());
    let mut cx = Context::from_waker(&waker);
    let mut waiting = std::pin::pin!(board.changed(version));
    assert!(waiting.as_mut().poll(&mut cx).is_pending());
    assert!(
        waiting.as_mut().poll(&mut cx).is_pending(),
        "registered once"
    );

    board.publish(ready_snapshot(&[7]));
    assert_eq!(count.0.load(Ordering::SeqCst), 1);
    assert!(waiting.as_mut().poll(&mut cx).is_ready());

    let (now, newer) = board.current();
    assert_eq!(newer, version + 1);
    assert!(matches!(
        now.pick(&args(&MetadataMap::new()), false, None),
        Pick::Go { handle: 7, .. }
    ));
    // The snapshot a reader holds stays as it was.
    board.publish(Snapshot::idle());
    assert!(now.is_ready());
}

impl H {
    /// The connectivity state a snapshot of the current view shows.
    fn state(&self) -> ConnectivityState {
        match self.owner.view().state {
            SubchannelState::Idle => ConnectivityState::Idle,
            SubchannelState::Connecting => ConnectivityState::Connecting,
            SubchannelState::Ready => ConnectivityState::Ready,
            SubchannelState::TransientFailure(_) => ConnectivityState::TransientFailure,
        }
    }
}

#[test]
fn round_robin_state_adds_up_its_subchannels() {
    use ConnectivityState::*;
    let mut h = H::new(Policy::RoundRobin);
    assert_eq!(h.state(), Idle);
    h.ev(Event::ExitIdle);
    assert_eq!(h.state(), Idle, "no addresses yet");
    h.resolved(&[1, 2]);
    assert_eq!(h.state(), Connecting);
    h.sub(1, SubchannelState::Connecting);
    h.sub(2, failure("refused"));
    assert_eq!(h.state(), Connecting, "one is still connecting");
    h.sub(1, SubchannelState::Ready);
    assert_eq!(h.state(), Ready, "any ready one makes it ready");
    h.sub(1, failure("reset"));
    assert_eq!(h.state(), TransientFailure, "every one failed");
    // Backoffs end and they retry: still failing until one is ready.
    h.sub(1, SubchannelState::Idle);
    h.sub(1, SubchannelState::Connecting);
    h.sub(2, SubchannelState::Connecting);
    assert_eq!(h.state(), TransientFailure, "sticky while retrying");
    h.sub(2, SubchannelState::Ready);
    assert_eq!(h.state(), Ready);
}

#[test]
fn pick_first_state_follows_its_connection() {
    use ConnectivityState::*;
    let mut h = H::new(Policy::PickFirst);
    h.ev(Event::ExitIdle);
    h.resolved(&[1, 2]);
    assert_eq!(h.state(), Connecting);
    h.sub(1, failure("refused"));
    assert_eq!(h.state(), Connecting, "the pass goes on to the next");
    h.sub(2, failure("refused"));
    assert_eq!(h.state(), TransientFailure, "the whole pass failed");
    h.sub(1, SubchannelState::Idle);
    h.sub(1, SubchannelState::Connecting);
    assert_eq!(h.state(), TransientFailure, "sticky while retrying");
    h.sub(1, SubchannelState::Ready);
    assert_eq!(h.state(), Ready);
    // A lost connection idles until something asks to connect.
    h.sub(1, SubchannelState::Idle);
    assert_eq!(h.state(), Idle);
    h.ev(Event::ExitIdle);
    assert_eq!(h.state(), Connecting);
}

#[test]
fn resolver_errors_and_empty_lists_are_transient_failures() {
    use ConnectivityState::*;
    for policy in [Policy::PickFirst, Policy::RoundRobin] {
        let mut h = H::new(policy.clone());
        h.ev(Event::ExitIdle);
        h.ev(Event::Resolved(Err(Status::unavailable("no such host"))));
        assert_eq!(h.state(), TransientFailure, "{policy:?}");
        h.resolved(&[1]);
        // A new list brings fresh subchannels, which connect: round_robin
        // adds up their states, as gRPC's does, and is connecting too.
        assert_eq!(h.state(), Connecting, "{policy:?}");
        h.sub(1, SubchannelState::Ready);
        assert_eq!(h.state(), Ready, "{policy:?}");
        h.ev(Event::Resolved(Err(Status::unavailable("no such host"))));
        assert_eq!(h.state(), Ready, "{policy:?}: keeps its list");
        h.resolved(&[]);
        assert_eq!(h.state(), TransientFailure, "{policy:?}");
        // Close starts over from idle.
        h.resolved(&[1]);
        h.ev(Event::Close);
        assert_eq!(h.state(), Idle, "{policy:?}");
    }
}

#[test]
fn a_call_before_the_first_update_wakes_a_policy_that_stays_idle() {
    use crate::client::balance::policies::{EndpointShardingConfig, Registry as Policies};
    let pick_first = Policies::default()
        .parse_json(r#"[{"pick_first": {}}]"#)
        .unwrap();
    // Lazy children: idle until asked.
    let lazy = Policy::from_config(Rc::new(EndpointShardingConfig::new(pick_first, true)));
    let mut h = H::new(lazy);
    assert_eq!(h.ev(Event::ExitIdle), ["start resolver"]);
    let out = h.resolved(&[1, 2]);
    assert!(out.contains(&"connect 1".to_owned()), "{out:?}");
    assert!(out.contains(&"connect 2".to_owned()), "{out:?}");
    // With no call waiting, a new endpoint's lazy child stays idle.
    let out = h.resolved(&[1, 2, 3]);
    assert!(!out.contains(&"connect 3".to_owned()), "{out:?}");
}

#[test]
fn an_endpoint_whose_addresses_are_reordered_keeps_its_subchannel() {
    let mut h = H::new(Policy::RoundRobin);
    h.ev(Event::ExitIdle);
    let endpoint = |ns: &[u8]| {
        Event::Resolved(Ok(ResolverUpdate::new([ResolvedEndpoint::new(
            ns.iter().map(|n| addr(*n)),
        )])))
    };
    assert_eq!(
        h.ev(endpoint(&[1, 2])),
        ["create 1 10.0.0.1", "connect 1", "publish"]
    );
    // The same set of addresses (gRFC A61): the connection stays, and
    // later dials take the new order.
    let reordered = h.ev(endpoint(&[2, 1]));
    assert!(
        reordered.contains(&"reorder 1 10.0.0.2".to_owned()),
        "{reordered:?}"
    );
    assert!(
        !reordered
            .iter()
            .any(|a| a.starts_with("create") || a.starts_with("remove")),
        "{reordered:?}"
    );
    let again = h.ev(endpoint(&[2, 1]));
    assert!(!again.iter().any(|a| a.starts_with("reorder")), "{again:?}");
    // Another set is another endpoint.
    let grown = h.ev(endpoint(&[2, 1, 3]));
    assert!(grown.contains(&"create 2 10.0.0.2".to_owned()), "{grown:?}");
    assert!(grown.contains(&"remove 1".to_owned()), "{grown:?}");
}

#[test]
fn the_resolver_attributes_reach_the_policy_and_outlive_an_error() {
    use crate::client::balance::policies::testing::recorder::{Recorder, SEEN};

    SEEN.with(|seen| seen.borrow_mut().clear());
    let mut h = H::new(Policy::from_config(Rc::new(Recorder)));
    h.ev(Event::ExitIdle);
    h.ev(Event::Resolved(Ok(update(&[1]).with_attribute(7u32))));
    h.ev(Event::Resolved(Err(Status::unavailable("dns down"))));
    h.ev(Event::Resolved(Ok(update(&[1]))));
    assert_eq!(
        SEEN.with(|seen| seen.borrow().clone()),
        [Some(7), Some(7), None]
    );
}
