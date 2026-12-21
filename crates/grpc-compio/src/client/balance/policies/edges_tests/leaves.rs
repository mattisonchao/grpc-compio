use super::*;

// Leaf policies.

/// A policy without load reports or timers of its own ignores both, and
/// exit idle connects nothing while every endpoint is connecting or ready.
#[test]
fn round_robin_ignores_reports_and_timers() {
    let mut h = Harness::new(RR);
    h.update(endpoints([1, 2])).unwrap();
    assert_eq!(h.connects(), [1, 2]);
    h.ready([1]);
    h.report(1, report());
    let mut out = Output::default();
    h.lb.timer(h.now, &mut out);
    assert!(out.state.is_none() && out.connect.is_empty());
    h.exit_idle();
    assert!(h.connects().is_empty());
    assert_eq!(h.state(), S::Ready);
    assert_eq!(h.picked(), 1);
}

/// least_request ignores unknown endpoints, and exit idle connects nothing
/// while every endpoint is connecting or ready.
#[test]
fn least_request_ignores_unknown_endpoints() {
    let mut h = Harness::new(r#"[{"least_request_experimental": {}}]"#);
    h.update(endpoints([1, 2])).unwrap();
    assert_eq!(h.connects(), [1, 2]);
    h.set(9, SubchannelState::Ready);
    assert_eq!(h.state(), S::Connecting);
    h.exit_idle();
    assert!(h.connects().is_empty());
    h.ready([2]);
    assert_eq!(h.picked(), 2);
}

/// weighted_round_robin ignores states and reports of unknown endpoints,
/// and its timer does nothing before the next weight update.
#[test]
fn weighted_round_robin_ignores_unknown_endpoints_and_early_timers() {
    let mut h = Harness::new(r#"[{"weighted_round_robin": {}}]"#);
    h.update(endpoints([1, 2])).unwrap();
    assert_eq!(h.connects(), [1, 2]);
    h.set(9, SubchannelState::Ready);
    h.report(9, report());
    assert_eq!(h.state(), S::Connecting);
    h.exit_idle();
    assert!(h.connects().is_empty());
    h.ready([1]);
    assert_eq!(h.picked(), 1);
    let due = h.lb.poll_timeout().expect("a weight update");
    let mut out = Output::default();
    h.lb.timer(due - Duration::from_millis(1), &mut out);
    assert!(out.state.is_none());
}

/// pick_first: a pass that fails connects the endpoints whose backoff is
/// already over.
#[test]
fn pick_first_reconnects_endpoints_back_from_backoff_when_a_pass_fails() {
    let mut h = Harness::new(PF);
    h.update(endpoints([1, 2])).unwrap();
    assert_eq!(h.connects(), [1]);
    h.set(1, super::super::testing::failure("one"));
    assert_eq!(h.connects(), [2]);
    // Endpoint 1's backoff ends while the pass goes on.
    h.set(1, SubchannelState::Idle);
    assert!(h.connects().is_empty());
    h.set(2, super::super::testing::failure("two"));
    assert_eq!(h.state(), failed("two"));
    assert_eq!(h.connects(), [1]);
}

/// pick_first: a selected endpoint reported ready again changes nothing,
/// and neither exit idle nor a timer does anything while one is selected.
#[test]
fn pick_first_keeps_its_selection() {
    let mut h = Harness::new(PF);
    h.update(endpoints([1, 2])).unwrap();
    assert_eq!(h.connects(), [1]);
    h.set(1, SubchannelState::Ready);
    h.resolutions();
    h.set(1, SubchannelState::Ready);
    assert_eq!(h.resolutions(), 0);
    h.exit_idle();
    let mut out = Output::default();
    h.lb.timer(h.now, &mut out);
    assert!(out.state.is_none() && out.connect.is_empty());
    assert!(h.connects().is_empty());
    assert_eq!(h.state(), S::Ready);
    assert_eq!(h.picked(), 1);
}

/// ring_hash: an empty `requestHashHeader` means none.
#[test]
fn ring_hash_reads_an_empty_hash_header_as_unset() {
    let c = config(r#"[{"ring_hash_experimental": {"requestHashHeader": ""}}]"#);
    let c = c
        .as_any()
        .downcast_ref::<super::super::ring_hash::Config>()
        .unwrap();
    assert!(c.request_hash_header.is_none());
    assert!(super::super::ring_hash::build_ring(&[], 1, 16).is_empty());
}

/// ring_hash: a resolver error before any list fails, unknown endpoints
/// are ignored, and exit idle connects nothing when no endpoint is idle.
#[test]
fn ring_hash_resolver_errors_unknown_endpoints_and_exit_idle() {
    let mut h = Harness::new(r#"[{"ring_hash_experimental": {}}]"#);
    assert_eq!(
        h.update_with(Err(dns_error())).unwrap_err().message(),
        "dns is down"
    );
    assert_eq!(h.state(), failed("dns is down"));
    h.update(endpoints([1, 2])).unwrap();
    h.set(9, SubchannelState::Ready);
    assert_eq!(h.state(), S::Idle);
    // A resolver error keeps the endpoints.
    h.update_with(Err(dns_error())).unwrap();
    assert_eq!(h.state(), S::Idle);
    h.ready([1, 2]);
    h.connects();
    h.exit_idle();
    assert!(h.connects().is_empty());
    assert_eq!(h.state(), S::Ready);
}

/// ring_hash: a call without a hash passes over failing endpoints to an
/// idle one, and fails when every endpoint fails.
#[test]
fn ring_hash_random_picks_pass_over_failing_endpoints() {
    let mut h = Harness::new(r#"[{"ring_hash_experimental": {}}]"#);
    h.update(endpoints([1, 2])).unwrap();
    assert!(h.connects().is_empty());
    h.set(1, super::super::testing::failure("one"));
    // Recovering: the other endpoint connects.
    assert_eq!(h.connects(), [2]);
    h.set(2, SubchannelState::Idle);
    for _ in 0..8 {
        assert_eq!(kind(&h.pick()), "connect 2");
    }
    h.set(2, super::super::testing::failure("two"));
    for _ in 0..8 {
        let k = kind(&h.pick());
        assert!(k == "fail one" || k == "fail two", "{k}");
    }
}

/// ring_hash: when the first two endpoints on the ring from a call's hash
/// both fail, the next ready one takes the call.
#[test]
fn ring_hash_hashed_picks_reach_a_ready_endpoint_past_two_failing() {
    let mut h = Harness::new(r#"[{"ring_hash_experimental": {}}]"#);
    h.update(endpoints([1, 2, 3])).unwrap();
    h.set(1, super::super::testing::failure("one"));
    h.set(2, super::super::testing::failure("two"));
    h.set(3, SubchannelState::Ready);
    let step = u64::MAX / 64;
    for i in 0..64 {
        let result = h.pick_with(Some(i * step), &MetadataMap::new());
        assert_eq!(kind(&result), "ready 3", "hash {}", i * step);
    }
}
