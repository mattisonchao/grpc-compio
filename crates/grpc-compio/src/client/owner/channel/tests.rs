//! Exact event sequences for the channel owner, with the real policies.

use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::task::{Context, Wake};
use std::time::Duration;

use std::collections::BTreeSet;

use super::*;
use crate::metadata::MetadataMap;

fn addr(n: u8) -> SocketAddr {
    SocketAddr::new(IpAddr::V4(Ipv4Addr::new(10, 0, 0, n)), 1)
}

/// An update with an endpoint per address `ns`.
fn update(ns: &[u8]) -> ResolverUpdate {
    ResolverUpdate::new(ns.iter().map(|n| ResolvedEndpoint::new([addr(*n)])))
}

fn owner(policy: Policy) -> ChannelOwner {
    ChannelOwner::new(policy, Rc::new(Registry::default()), 1)
}

fn show(action: &Action) -> String {
    match action {
        Action::StartResolver => "start resolver".into(),
        Action::StopResolver => "stop resolver".into(),
        Action::RequestResolution => "resolve now".into(),
        Action::CreateSubchannel { id, target, .. } => match target {
            Target::Addresses(a) => format!("create {id} {}", a[0].ip()),
            Target::Endpoint(i) => format!("create {id} endpoint {i}"),
        },
        Action::ConnectSubchannel { id } => format!("connect {id}"),
        Action::ReorderSubchannel { id, addresses } => {
            format!("reorder {id} {}", addresses[0].ip())
        }
        Action::RemoveSubchannel { id } => format!("remove {id}"),
        Action::CloseSubchannel { id } => format!("close {id}"),
        Action::Publish => "publish".into(),
    }
}

struct H {
    owner: ChannelOwner,
    now: Instant,
}

impl H {
    fn new(policy: Policy) -> Self {
        H {
            owner: owner(policy),
            now: Instant::now(),
        }
    }

    fn ev(&mut self, event: Event) -> Vec<String> {
        let mut out = Vec::new();
        self.owner.handle(event, self.now, &mut out);
        out.iter().map(show).collect()
    }

    fn resolved(&mut self, targets: &[u8]) -> Vec<String> {
        self.ev(Event::Resolved(Ok(update(targets))))
    }

    fn sub(&mut self, id: SubchannelId, state: SubchannelState) -> Vec<String> {
        self.ev(Event::Subchannel { id, state })
    }

    fn view(&self) -> String {
        if self.owner.view().shut {
            return "shutdown".into();
        }
        match self.owner.view().state {
            SubchannelState::Idle => "idle".into(),
            SubchannelState::Connecting => "connecting".into(),
            SubchannelState::Ready => format!("ready {:?}", self.owner.ready_ids()),
            SubchannelState::TransientFailure(status) => format!("failed: {}", status.message()),
        }
    }
}

fn failure(message: &str) -> SubchannelState {
    SubchannelState::TransientFailure(Status::unavailable(message))
}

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

// Snapshots.

fn args<'a>(metadata: &'a MetadataMap) -> PickArgs<'a> {
    static NONE: std::sync::LazyLock<http::Extensions> =
        std::sync::LazyLock::new(http::Extensions::new);
    PickArgs::new("/a/b", metadata, &NONE)
}

/// A ready snapshot over handles `ids`, round_robin-style.
fn ready_snapshot(ids: &[u8]) -> Snapshot<u8> {
    let mut owner = owner(Policy::RoundRobin);
    let now = Instant::now();
    let mut out = Vec::new();
    owner.handle(Event::ExitIdle, now, &mut out);
    owner.handle(Event::Resolved(Ok(update(ids))), now, &mut out);
    for id in 1..=ids.len() as u64 {
        let state = SubchannelState::Ready;
        owner.handle(Event::Subchannel { id, state }, now, &mut out);
    }
    let handles = (1..).zip(ids.iter().copied()).collect();
    let ready: Vec<u8> = owner
        .ready_ids()
        .iter()
        .map(|id| ids[*id as usize - 1])
        .collect();
    Snapshot::new(
        owner.view(),
        handles,
        owner.ready_ids().into(),
        ready.into(),
    )
}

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
    let mut waiting = Box::pin(board.changed(version));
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

/// A policy that asks for its own endpoints at the addresses in
/// `ASK` (by last octet) on each update, and logs what it hears.
mod own {
    use std::any::Any;
    use std::cell::RefCell;

    use super::*;
    use crate::client::balance::policies::LoadBalancer;

    thread_local! {
        pub(super) static ASK: RefCell<Vec<u8>> = const { RefCell::new(Vec::new()) };
        pub(super) static LOG: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    }

    #[derive(Debug)]
    pub(super) struct Own;

    impl LbConfig for Own {
        fn name(&self) -> &'static str {
            "own"
        }

        fn build(&self, _: &BuildContext) -> Box<dyn LoadBalancer> {
            Box::new(Own)
        }

        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    fn log(line: String) {
        LOG.with(|log| log.borrow_mut().push(line));
    }

    impl LoadBalancer for Own {
        fn update(&mut self, update: Update, _: Instant, out: &mut Output) -> Result<(), Status> {
            let ids = |list: &[EndpointState]| list.iter().map(|e| e.id).collect::<Vec<_>>();
            let own = update
                .attributes
                .get::<OwnEndpoints>()
                .map(|o| ids(&o.endpoints));
            let endpoints = match &update.endpoints {
                Ok(list) => format!("{:?}", ids(list)),
                Err(status) => status.message().to_owned(),
            };
            log(format!("update {endpoints} own {own:?}"));
            let ask: Vec<ResolvedEndpoint> = ASK.with(|a| {
                a.borrow()
                    .iter()
                    .map(|n| ResolvedEndpoint::new([addr(*n)]))
                    .collect()
            });
            out.own_endpoints(ask);
            out.publish_fixed(SubchannelState::Connecting);
            Ok(())
        }

        fn endpoint_state(&mut self, id: u64, state: &SubchannelState, _: Instant, _: &mut Output) {
            log(format!(
                "state {id} {}",
                matches!(state, SubchannelState::Ready)
            ));
        }

        fn exit_idle(&mut self, _: Instant, _: &mut Output) {}
    }
}

#[test]
fn a_policy_gets_subchannels_of_its_own() {
    use self::own::{ASK, LOG, Own};

    let take = || LOG.with(|log| std::mem::take(&mut *log.borrow_mut()));
    ASK.with(|a| *a.borrow_mut() = vec![1, 9, 9]);
    let mut h = H::new(Policy::from_config(Rc::new(Own)));
    h.ev(Event::ExitIdle);
    // The own endpoint at the resolver's address shares its subchannel; the
    // same address twice is one subchannel.
    let resolved = h.resolved(&[1, 2]);
    assert_eq!(
        resolved,
        [
            "create 1 10.0.0.1",
            "create 2 10.0.0.2",
            "publish",
            "create 3 10.0.0.9"
        ]
    );
    assert_eq!(
        take(),
        [
            "update [1, 2] own None",
            "update [1, 2] own Some([1, 3, 3])"
        ]
    );
    // Its states reach the policy; the same list again changes nothing.
    h.sub(3, SubchannelState::Ready);
    assert_eq!(take(), ["state 3 true"]);
    // After a resolver error, it keeps both.
    assert!(
        h.ev(Event::Resolved(Err(Status::unavailable("down"))))
            .is_empty()
    );
    assert_eq!(take(), ["update down own Some([1, 3, 3])"]);
    // Letting them go removes the subchannels only it used.
    ASK.with(|a| a.borrow_mut().clear());
    assert_eq!(h.resolved(&[2]), ["remove 1", "remove 3"]);
    assert_eq!(
        take(),
        ["update [2] own Some([1, 3, 3])", "update [2] own None"]
    );
    // A closed channel forgets them.
    ASK.with(|a| *a.borrow_mut() = vec![9]);
    h.ev(Event::Close);
    assert!(h.owner.own.is_empty());
}

#[test]
fn endpoints_with_other_metric_labels_get_their_own_subchannel() {
    use crate::client::lb::{EndpointLabels, Locality};

    let labelled = |cluster: &str| {
        ResolvedEndpoint::new([addr(1)])
            .with_attribute(EndpointLabels::new().with_label(BACKEND_SERVICE, cluster))
    };
    let mut h = H::new(Policy::RoundRobin);
    h.ev(Event::ExitIdle);
    let mut out = Vec::new();
    let update = ResolverUpdate::new([labelled("a"), labelled("b")]);
    h.owner.handle(Event::Resolved(Ok(update)), h.now, &mut out);
    let labels: Vec<SubchannelLabels> = out
        .iter()
        .filter_map(|a| match a {
            Action::CreateSubchannel { labels, .. } => Some(labels.clone()),
            _ => None,
        })
        .collect();
    // One address, two backend services: two subchannels (gRFC A94).
    assert_eq!(labels.len(), 2);
    assert_eq!(&*labels[0].backend_service, "a");
    assert_eq!(&*labels[1].backend_service, "b");
    assert_eq!(&*labels[0].locality, "");

    // The locality: from the labels, else from the Locality attribute.
    let name = r#"{"region":"r","zone":"z","subZone":""}"#;
    let attributes = Attributes::new().with(Locality::new(name, 1));
    assert_eq!(
        &*metric_labels(&attributes).locality,
        "{region=r, zone=z, sub_zone=}"
    );
    let attributes = attributes.with(EndpointLabels::new().with_label(LOCALITY_LABEL, "mine"));
    let labels = metric_labels(&attributes);
    assert_eq!((&*labels.locality, &*labels.backend_service), ("mine", ""));
}

#[test]
fn marked_endpoints_get_their_own_subchannel() {
    use crate::client::lb::AltHandshake;

    let mut h = H::new(Policy::RoundRobin);
    h.ev(Event::ExitIdle);
    let mut out = Vec::new();
    let marked = ResolvedEndpoint::new([addr(1)]).with_attribute(AltHandshake::default());
    let update = ResolverUpdate::new([marked, ResolvedEndpoint::new([addr(1)])]);
    h.owner.handle(Event::Resolved(Ok(update)), h.now, &mut out);
    let created: Vec<bool> = out
        .iter()
        .filter_map(|a| match a {
            Action::CreateSubchannel { marked, .. } => Some(*marked),
            _ => None,
        })
        .collect();
    // One address, marked once and once not: two subchannels.
    assert_eq!(created, [true, false]);
    // Unmarked alone again: the marked one goes, the other stays.
    let mut out = Vec::new();
    let update = ResolverUpdate::new([ResolvedEndpoint::new([addr(1)])]);
    h.owner.handle(Event::Resolved(Ok(update)), h.now, &mut out);
    let removed = out
        .iter()
        .filter(|a| matches!(a, Action::RemoveSubchannel { .. }))
        .count();
    let created = out
        .iter()
        .filter(|a| matches!(a, Action::CreateSubchannel { .. }))
        .count();
    assert_eq!((removed, created), (1, 0));
}

/// Calls select nothing in particular: a stand-in for a resolver's
/// selector.
struct Marker;

impl ConfigSelector for Marker {
    fn select(&self, _path: &str, _md: &MetadataMap) -> Result<crate::client::CallConfig, Status> {
        Ok(crate::client::CallConfig::default())
    }
}

/// gRPC C++ client_channel.cc, `OnResolverResultChangedLocked`: a valid
/// service config is used whole, none falls back to the channel's own, and
/// an invalid one keeps the last valid config and selector.
#[test]
fn the_resolvers_service_config_and_selector_are_kept_as_cpp_keeps_them() {
    const TIMEOUT: &str = r#"{"methodConfig": [{"name": [{"service": "s"}], "timeout": "2s"}]}"#;
    let timeout = |owner: &ChannelOwner| {
        let config = owner.view().service_config.cloned()?;
        let call = config.select("/s/m", &MetadataMap::new()).unwrap();
        call.timeout
    };
    let mut h = H::new(Policy::RoundRobin);
    h.ev(Event::ExitIdle);
    let selector: Rc<dyn ConfigSelector> = Rc::new(Marker);
    let with = |json: Option<&str>, selector: Option<&Rc<dyn ConfigSelector>>| {
        let mut update = update(&[1]);
        update.service_config = json.map(str::to_owned);
        update.config_selector = selector.cloned();
        Event::Resolved(Ok(update))
    };

    // A valid config with a selector: both are taken.
    h.ev(with(Some(TIMEOUT), Some(&selector)));
    assert_eq!(timeout(&h.owner), Some(Duration::from_secs(2)));
    assert!(Rc::ptr_eq(
        h.owner.view().config_selector.unwrap(),
        &selector
    ));

    // An invalid one: the last valid config and its selector stay.
    h.ev(with(Some("{not json"), None));
    assert_eq!(timeout(&h.owner), Some(Duration::from_secs(2)));
    assert!(Rc::ptr_eq(
        h.owner.view().config_selector.unwrap(),
        &selector
    ));

    // None: the channel's own config, and no selector.
    h.ev(with(None, None));
    assert_eq!(timeout(&h.owner), None);
    assert!(h.owner.view().config_selector.is_none());

    // The snapshot carries what the view shows.
    h.ev(with(Some(TIMEOUT), None));
    let snapshot: Snapshot<u8> =
        Snapshot::new(h.owner.view(), BTreeMap::new(), Box::new([]), Box::new([]));
    assert!(snapshot.service_config().is_some());
    assert!(snapshot.config_selector().is_none());
}
/// The owner and its snapshots show their state.
#[test]
fn owners_and_snapshots_debug() {
    let mut h = H::new(Policy::RoundRobin);
    h.ev(Event::ExitIdle);
    h.resolved(&[1, 2]);
    let owner = format!("{:?}", h.owner);
    assert!(owner.starts_with("ChannelOwner { policy: "), "{owner}");
    assert!(owner.contains("subchannels: 2"), "{owner}");
    let snapshot = format!("{:?}", ready_snapshot(&[10, 20]));
    assert_eq!(snapshot, "Snapshot { state: Ready, subchannels: 2, .. }");
}

/// A load report for a subchannel the owner doesn't have changes nothing.
#[test]
fn a_load_report_for_an_unknown_subchannel_is_ignored() {
    let mut h = H::new(Policy::RoundRobin);
    h.ev(Event::ExitIdle);
    h.resolved(&[1]);
    h.sub(1, SubchannelState::Ready);
    let report = LoadReport::default();
    assert!(h.ev(Event::LoadReport { id: 9, report }).is_empty());
}

/// A pick of a subchannel the snapshot has no handle for (gone since)
/// waits for the owner's next snapshot.
#[test]
fn a_pick_of_a_subchannel_gone_since_queues() {
    let md = MetadataMap::new();
    let ready = ready_snapshot(&[10]);
    let mut owner = owner(Policy::RoundRobin);
    let now = Instant::now();
    let mut out = Vec::new();
    owner.handle(Event::ExitIdle, now, &mut out);
    owner.handle(Event::Resolved(Ok(update(&[1]))), now, &mut out);
    let state = SubchannelState::Ready;
    owner.handle(Event::Subchannel { id: 1, state }, now, &mut out);
    let without: Snapshot<u8> =
        Snapshot::new(owner.view(), BTreeMap::new(), Box::new([]), Box::new([]));
    assert!(ready.is_ready() && without.is_ready());
    assert!(matches!(
        without.pick(&args(&md), false, None),
        Pick::Queue {
            exit_idle: false,
            connect: None
        }
    ));
}

/// Endpoints' transport security is the same when it is one build of it.
#[cfg(feature = "tls")]
#[test]
fn dial_security_compares_by_build() {
    use crate::transport::{Certificate, ClientTlsConfig, TransportSecurity};

    let rcgen::CertifiedKey { cert, .. } =
        rcgen::generate_simple_self_signed(vec!["localhost".into()]).unwrap();
    let config = ClientTlsConfig::new().ca_certificate(Certificate::from_pem(cert.pem()));
    let one = TransportSecurity::new(config.clone()).unwrap();
    let other = TransportSecurity::new(config).unwrap();
    let of = |security: &TransportSecurity| {
        let endpoint = ResolvedEndpoint::new([addr(1)]).with_attribute(security.clone());
        dial_security(&endpoint.attributes).unwrap()
    };
    assert_eq!(of(&one), of(&one));
    assert_ne!(of(&one), of(&other));
}
