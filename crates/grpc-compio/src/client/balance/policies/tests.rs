use std::rc::Rc;

use super::*;

#[test]
fn tracker_counts_outstanding_and_outcomes() {
    let a = Rc::new(CallCounter::default());
    let b = Rc::new(CallCounter::default());
    let mut t1 = CallTracker::default();
    t1.track(a.clone());
    t1.track(b.clone());
    let mut t2 = CallTracker::default();
    t2.track(a.clone());
    assert_eq!(a.outstanding(), 2);
    assert_eq!(b.outstanding(), 1);
    t1.finish(true);
    assert_eq!(a.outstanding(), 1);
    assert_eq!(b.outstanding(), 0);
    t2.finish(false);
    assert_eq!(a.take_results(), (1, 1));
    assert_eq!(a.take_results(), (0, 0));
    assert_eq!(b.take_results(), (1, 0));
}

#[test]
fn dropped_tracker_closes_the_call_without_an_outcome() {
    let a = Rc::new(CallCounter::default());
    let mut t = CallTracker::default();
    t.track(a.clone());
    drop(t);
    assert_eq!(a.outstanding(), 0);
    assert_eq!(a.take_results(), (0, 0));
}

#[test]
fn rng_is_deterministic_and_in_range() {
    let mut a = Rng::new(7);
    let mut b = Rng::new(7);
    for _ in 0..1000 {
        let x = a.below(10);
        assert_eq!(x, b.below(10));
        assert!(x < 10);
        let u = a.unit();
        b.unit();
        assert!((0.0..1.0).contains(&u));
    }
    assert_eq!(Rng::new(1).below(0), 0);
    let p = PickRng::new(7);
    let mut r = Rng::new(7);
    assert_eq!(p.next_u64(), r.next_u64());
}

#[test]
fn parents_pass_the_resolver_attributes_to_their_children() {
    use std::time::Instant;

    use super::testing::recorder::{Recorder, SEEN};

    let mut registry = Registry::default();
    registry.register(Recorder);
    let child = r#"[{"test_recorder": {}}]"#;
    let at = |path: &[&str]| {
        let mut e = EndpointState::new(1, "10.0.0.1:443");
        e.path = path.iter().map(|p| Rc::from(*p)).collect();
        e.attributes = Attributes::new().with(Locality::new("east", 1));
        e
    };
    let parents: Vec<(Rc<dyn LbConfig>, EndpointState)> = vec![
        (
            parse(
                &registry,
                &format!(r#"[{{"outlier_detection_experimental": {{"childPolicy": {child}}}}}]"#),
            ),
            at(&[]),
        ),
        (
            parse(
                &registry,
                &format!(
                    r#"[{{"random_subsetting_experimental": {{"subsetSize": 2, "childPolicy": {child}}}}}]"#
                ),
            ),
            at(&[]),
        ),
        (
            parse(
                &registry,
                &format!(r#"[{{"wrr_locality_experimental": {{"childPolicy": {child}}}}}]"#),
            ),
            at(&[]),
        ),
        (
            parse(
                &registry,
                &format!(
                    r#"[{{"weighted_target_experimental": {{"targets": {{"a": {{"weight": 1, "childPolicy": {child}}}}}}}}}]"#
                ),
            ),
            at(&["a"]),
        ),
        (
            parse(
                &registry,
                &format!(
                    r#"[{{"priority_experimental": {{"children": {{"p0": {{"config": {child}}}}}, "priorities": ["p0"]}}}}]"#
                ),
            ),
            at(&["p0"]),
        ),
        (
            Rc::new(EndpointShardingConfig::new(parse(&registry, child), false)),
            at(&[]),
        ),
        (
            Rc::new(EndpointShardingConfig::new(parse(&registry, child), true)),
            at(&[]),
        ),
        (Rc::new(LazyConfig::new(parse(&registry, child))), at(&[])),
    ];
    for (i, (config, endpoint)) in parents.into_iter().enumerate() {
        SEEN.with(|seen| seen.borrow_mut().clear());
        let mut lb = GracefulSwitch::new(BuildContext::detached(1));
        let mut out = Output::default();
        let update =
            Update::new(Ok(vec![endpoint]), config).with_attributes(Attributes::new().with(7u32));
        lb.update(update, Instant::now(), &mut out).unwrap();
        lb.exit_idle(Instant::now(), &mut out);
        let seen = SEEN.with(|seen| seen.borrow().clone());
        assert!(!seen.is_empty(), "parent {i} built no child");
        assert!(seen.iter().all(|s| *s == Some(7)), "parent {i}: {seen:?}");
    }
}

fn parse(registry: &Registry, json: &str) -> Rc<dyn LbConfig> {
    registry
        .parse(&serde_json::from_str(json).expect("test JSON"))
        .expect("valid config")
}

/// A policy that asks for its own endpoint at 10.0.0.9 on each update and
/// stays connecting, or ready when `ready`.
#[derive(Debug)]
struct Asker {
    ready: bool,
}

impl LbConfig for Asker {
    fn name(&self) -> &'static str {
        if self.ready {
            "test_asker_ready"
        } else {
            "test_asker"
        }
    }

    fn build(&self, _: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(Asker { ready: self.ready })
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

impl LoadBalancer for Asker {
    fn update(&mut self, _: Update, _: std::time::Instant, out: &mut Output) -> Result<(), Status> {
        let address = "10.0.0.9:443".parse().unwrap();
        out.own_endpoints(vec![crate::client::__internal::ResolvedEndpoint::new([
            address,
        ])]);
        let state = if self.ready {
            SubchannelState::Ready
        } else {
            SubchannelState::Connecting
        };
        out.publish_fixed(state);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        _: EndpointId,
        _: &SubchannelState,
        _: std::time::Instant,
        _: &mut Output,
    ) {
    }

    fn exit_idle(&mut self, _: std::time::Instant, _: &mut Output) {}
}

#[test]
fn a_graceful_switch_passes_on_own_endpoints_and_lets_them_go() {
    let now = std::time::Instant::now();
    let update = |lb: &mut GracefulSwitch, config: Rc<dyn LbConfig>| {
        let mut out = Output::default();
        let _ = lb.update(
            Update::new(Ok(testing::endpoints([1])), config),
            now,
            &mut out,
        );
        out.own_endpoints.map(|own| own.len())
    };
    let asker = || -> Rc<dyn LbConfig> { Rc::new(Asker { ready: false }) };
    let ready = || -> Rc<dyn LbConfig> { Rc::new(Asker { ready: true }) };
    let rr = || testing::config(r#"[{"round_robin": {}}]"#);
    let pf = || testing::config(r#"[{"pick_first": {}}]"#);

    // The policy in use asks; when a new one takes over, they go.
    let mut lb = GracefulSwitch::new(BuildContext::detached(1));
    assert_eq!(update(&mut lb, asker()), Some(1));
    assert_eq!(update(&mut lb, rr()), Some(0));
    assert_eq!(lb.current_name(), Some("round_robin"));

    // A pending policy asks; replaced by another pending one, they go.
    let mut lb = GracefulSwitch::new(BuildContext::detached(1));
    assert_eq!(update(&mut lb, ready()), Some(1));
    assert_eq!(update(&mut lb, asker()), Some(1));
    assert_eq!(lb.pending_name(), Some("test_asker"));
    assert_eq!(update(&mut lb, pf()), Some(0));

    // A pending policy asks; back to the one in use, they go, unless the one
    // in use asks again in the same update.
    let mut lb = GracefulSwitch::new(BuildContext::detached(1));
    assert_eq!(update(&mut lb, rr()), None);
    lb.endpoint_state(1, &SubchannelState::Ready, now, &mut Output::default());
    assert_eq!(update(&mut lb, asker()), Some(1));
    assert_eq!(lb.pending_name(), Some("test_asker"));
    assert_eq!(update(&mut lb, rr()), Some(0));
    let mut lb = GracefulSwitch::new(BuildContext::detached(1));
    assert_eq!(update(&mut lb, ready()), Some(1));
    assert_eq!(update(&mut lb, asker()), Some(1));
    assert_eq!(update(&mut lb, ready()), Some(1));
}
