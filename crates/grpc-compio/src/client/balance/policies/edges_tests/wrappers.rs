use super::*;

// Children and graceful switch.

/// A resolver error reaches a child made after it.
#[test]
fn children_made_after_a_resolver_error_get_it() {
    let now = Instant::now();
    let mut out = Output::default();
    let mut m = ChildManager::new(BuildContext::detached(7));
    m.set_endpoints(Err(dns_error()));
    assert!(m.update(&Rc::from("a"), config(PF), false, now, &mut out));
    assert_eq!(
        S::from(&m.state("a").expect("a child").state),
        failed("dns is down")
    );
}

/// Load reports reach the children an endpoint is under, only those that
/// exist; exit idle on no such child changes nothing.
#[test]
fn children_get_load_reports_of_their_endpoints() {
    let now = Instant::now();
    let mut out = Output::default();
    let mut m = ChildManager::new(BuildContext::detached(7));
    m.set_endpoints(Ok(vec![
        endpoint_at(1, &["a"]),
        endpoint_at(1, &["ghost"]),
        endpoint_at(2, &["a"]),
    ]));
    m.update(&Rc::from("a"), parse(PROBE), false, now, &mut out);
    assert_eq!(
        m.load_report(2, &report(), now, &mut out),
        [Rc::<str>::from("a")]
    );
    assert_eq!(picks(m.state("a").unwrap(), 4), BTreeSet::from([2]));
    // Endpoint 1 is under "a" and under "ghost", which was never made.
    assert_eq!(
        m.load_report(1, &report(), now, &mut out),
        [Rc::<str>::from("a")]
    );
    assert!(!m.exit_idle("ghost", now, &mut out));
}

/// A child's timer runs when it is due.
#[test]
fn children_timers_run_when_due() {
    let now = Instant::now();
    let mut out = Output::default();
    let mut m = ChildManager::new(BuildContext::detached(7));
    m.set_endpoints(Ok(vec![endpoint_at(1, &["a"])]));
    m.update(&Rc::from("a"), parse(PROBE), false, now, &mut out);
    assert_eq!(m.poll_timeout(), Some(now + TICK));
    assert!(m.timer(now, &mut out).is_empty());
    assert_eq!(m.timer(now + TICK, &mut out), [Rc::<str>::from("a")]);
    assert_eq!(picks(m.state("a").unwrap(), 2), BTreeSet::from([TICKED]));
    assert_eq!(m.poll_timeout(), None);
}

/// Graceful switch: states before the first policy are kept for it, idle
/// ones dropped.
#[test]
fn graceful_switch_replays_states_from_before_its_first_policy() {
    let now = Instant::now();
    let mut gs = GracefulSwitch::new(BuildContext::detached(1));
    let mut out = Output::default();
    // No policy yet: nothing to publish.
    gs.endpoint_state(2, &SubchannelState::Ready, now, &mut out);
    assert!(out.state.is_none());
    gs.seed_states([(1, SubchannelState::Idle), (3, SubchannelState::Ready)]);
    gs.update(
        Update {
            endpoints: Ok(endpoints([1, 2, 3])),
            config: config(RR),
            attributes: Attributes::new(),
        },
        now,
        &mut out,
    )
    .unwrap();
    // Endpoint 1's idle state isn't replayed: it is connected only once.
    assert_eq!(out.connect, [1, 2, 3]);
    let state = out.state.take().expect("a state");
    assert_eq!(picks(&state, 8), BTreeSet::from([2, 3]));
    // A timer with nothing due does nothing.
    gs.timer(now, &mut out);
    assert!(out.state.is_none());
}

/// Graceful switch: an update for the pending policy goes to it, and one
/// for a third policy replaces it.
#[test]
fn graceful_switch_updates_or_replaces_the_pending_policy() {
    let now = Instant::now();
    let mut gs = GracefulSwitch::new(BuildContext::detached(1));
    let mut out = Output::default();
    let mut update = |gs: &mut GracefulSwitch, json: &str, ids: &[EndpointId]| {
        gs.update(
            Update {
                endpoints: Ok(endpoints(ids.iter().copied())),
                config: config(json),
                attributes: Attributes::new(),
            },
            now,
            &mut out,
        )
        .unwrap();
    };
    update(&mut gs, RR, &[1]);
    gs.endpoint_state(1, &SubchannelState::Ready, now, &mut Output::default());
    // pick_first connects endpoint 2 while round_robin serves.
    update(&mut gs, PF, &[2]);
    assert_eq!(
        (gs.current_name(), gs.pending_name()),
        (Some("round_robin"), Some("pick_first"))
    );
    update(&mut gs, PF, &[2]);
    assert_eq!(gs.pending_name(), Some("pick_first"));
    update(&mut gs, r#"[{"least_request_experimental": {}}]"#, &[2]);
    assert_eq!(
        (gs.current_name(), gs.pending_name()),
        (Some("round_robin"), Some("least_request_experimental"))
    );
}

// Parents, with probe children.

/// Endpoint sharding: a resolver error fails before any endpoint and is
/// ignored after, and an empty list fails and asks to resolve again.
#[test]
fn endpoint_sharding_resolver_errors_and_empty_lists() {
    let mut h = harness_of(Rc::new(EndpointShardingConfig::new(config(PF), false)));
    assert_eq!(
        h.update_with(Err(dns_error())).unwrap_err().message(),
        "dns is down"
    );
    assert_eq!(h.state(), failed("dns is down"));
    h.update(endpoints([1])).unwrap();
    assert_eq!(h.state(), S::Connecting);
    h.update_with(Err(dns_error())).unwrap();
    assert_eq!(h.state(), S::Connecting);
    h.resolutions();
    assert_eq!(h.update(vec![]).unwrap_err().message(), NO_ADDRESSES);
    assert_eq!(h.state(), failed(NO_ADDRESSES));
    assert_eq!(h.resolutions(), 1);
}

/// Endpoint sharding passes load reports and timers to its children, and
/// exit idle only to idle ones.
#[test]
fn endpoint_sharding_passes_reports_and_timers_to_children() {
    let mut h = harness_of(Rc::new(EndpointShardingConfig::new(parse(PROBE), false)));
    h.update(endpoints([1, 2])).unwrap();
    assert_eq!(h.state(), S::Connecting);
    // Its children are connecting, not idle.
    h.exit_idle();
    assert_eq!(h.state(), S::Connecting);
    h.report(2, report());
    // A report of no child's endpoint, and a timer with nothing due,
    // change nothing.
    h.report(9, report());
    let mut out = Output::default();
    h.lb.timer(h.now, &mut out);
    assert!(out.state.is_none());
    assert_eq!(h.picked(), 2);
    h.advance(TICK);
    assert_eq!(h.spread(4).keys().copied().collect::<Vec<_>>(), [TICKED]);
}

/// lazy: a resolver error before the child is built keeps the endpoints;
/// reports and timers wait for the child, then reach it.
#[test]
fn lazy_passes_reports_timers_and_exit_idle_once_built() {
    let mut h = harness_of(Rc::new(LazyConfig::new(parse(PROBE))));
    h.update(endpoints([1])).unwrap();
    h.update_with(Err(dns_error())).unwrap();
    assert_eq!(h.state(), S::Idle);
    h.report(1, report());
    let mut out = Output::default();
    h.lb.timer(h.now, &mut out);
    assert!(out.state.is_none());
    assert_eq!(h.lb.poll_timeout(), None);
    assert_eq!(h.state(), S::Idle);
    // The first call builds the child, with the endpoints from before the
    // error.
    h.exit_idle();
    assert_eq!(h.state(), S::Connecting);
    h.report(1, report());
    assert_eq!(h.picked(), 1);
    h.exit_idle();
    assert_eq!(h.state(), S::Connecting);
    h.advance(TICK);
    assert_eq!(h.picked(), TICKED);
}

/// Outlier detection passes reports, exit idle and its child's timers
/// through, ignores unknown endpoints and keeps its endpoints on a
/// resolver error.
#[test]
fn outlier_detection_passes_reports_exit_idle_and_child_timers() {
    let mut h =
        harness(r#"[{"outlier_detection_experimental": {"childPolicy": [{"probe": {}}]}}]"#);
    h.update(endpoints([1, 2])).unwrap();
    assert_eq!(h.state(), S::Connecting);
    h.set(9, SubchannelState::Ready);
    assert_eq!(h.state(), S::Connecting);
    h.report(2, report());
    assert_eq!(h.picked(), 2);
    h.exit_idle();
    assert_eq!(h.state(), S::Connecting);
    h.update_with(Err(dns_error())).unwrap();
    // No ejection configured: only the child's timer.
    h.advance(TICK);
    assert_eq!(h.picked(), TICKED);
}

/// Outlier detection publishes nothing until its child does.
#[test]
fn outlier_detection_publishes_nothing_before_its_child() {
    let c = parse(
        r#"[{"outlier_detection_experimental": {"childPolicy": [{"probe": {"quietUpdate": true}}]}}]"#,
    );
    let mut lb = c.build(&BuildContext::detached(1));
    let mut out = Output::default();
    lb.update(
        Update {
            endpoints: Ok(endpoints([1])),
            config: c,
            attributes: Attributes::new(),
        },
        Instant::now(),
        &mut out,
    )
    .unwrap();
    assert!(out.state.is_none());
}
