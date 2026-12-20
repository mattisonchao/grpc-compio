//! Edge cases across the policies: resolver errors, unknown endpoints, and
//! the load reports, timers and exit-idle calls a parent passes through to
//! its children. A probe policy, which publishes on every input, shows
//! what a parent does with each.

use std::collections::BTreeSet;
use std::rc::Rc;
use std::time::{Duration, Instant};

use serde_json::{Map, Value};

use super::testing::{Harness, S, config, config_errors, endpoint, endpoint_at, endpoints, kind};
use super::{
    Attributes, BuildContext, ChildManager, EndpointId, EndpointPicker, EndpointShardingConfig,
    FieldErrors, GracefulSwitch, LazyConfig, LbConfig, LoadBalancer, LoadReport, Locality, Output,
    OverrideHost, PickArgs, PickResult, Picked, PickerUpdate, PolicyBuilder, PolicyWaker, Registry,
    SubchannelState, Update, config_of, earliest, locality_label, publish_fixed,
};
use crate::Status;
use crate::metadata::MetadataMap;

/// What the probe's timer publishes: a ready picker of this endpoint.
const TICKED: EndpointId = 999;
/// How long after an update the probe's timer is due.
const TICK: Duration = Duration::from_secs(1);

const RR: &str = r#"[{"round_robin": {}}]"#;
const PF: &str = r#"[{"pick_first": {}}]"#;
const PROBE: &str = r#"[{"probe": {}}]"#;

/// A test policy that publishes on every input: connecting on an update
/// (unless `quietUpdate`) and on exit idle, a ready pick of the endpoint
/// on a load report or a ready state, and a ready pick of [`TICKED`] when
/// its timer, due [`TICK`] after each update, fires.
#[derive(Debug, Clone)]
struct ProbeConfig {
    quiet_update: bool,
}

struct ProbeBuilder;

impl PolicyBuilder for ProbeBuilder {
    fn name(&self) -> &'static str {
        "probe"
    }

    fn parse_config(
        &self,
        config: &Map<String, Value>,
        _path: &str,
        _registry: &Registry,
        _errors: &mut FieldErrors,
    ) -> Option<Rc<dyn LbConfig>> {
        let quiet_update = config
            .get("quietUpdate")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        Some(Rc::new(ProbeConfig { quiet_update }))
    }
}

impl LbConfig for ProbeConfig {
    fn name(&self) -> &'static str {
        "probe"
    }

    fn build(&self, _ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(Probe {
            quiet_update: self.quiet_update,
            first: None,
            due: None,
        })
    }

    fn as_any(&self) -> &dyn std::any::Any {
        self
    }
}

struct Probe {
    quiet_update: bool,
    /// The first endpoint of the last list.
    first: Option<EndpointId>,
    due: Option<Instant>,
}

/// Picks `0` every time.
struct Only(EndpointId);

impl EndpointPicker for Only {
    fn pick(&self, _call: &PickArgs<'_>) -> PickResult {
        PickResult::Ready(Picked::new(self.0))
    }
}

fn publish_ready(id: EndpointId, out: &mut Output) {
    out.publish(SubchannelState::Ready, Rc::new(Only(id)));
}

impl LoadBalancer for Probe {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        let config: ProbeConfig = config_of(&*update.config, "probe")?;
        self.quiet_update = config.quiet_update;
        match update.endpoints {
            Ok(list) => self.first = list.first().map(|e| e.id),
            Err(status) if self.first.is_none() => {
                publish_fixed(SubchannelState::TransientFailure(status.clone()), out);
                return Err(status);
            }
            Err(_) => {}
        }
        self.due = Some(now + TICK);
        if !self.quiet_update {
            publish_fixed(SubchannelState::Connecting, out);
        }
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        _now: Instant,
        out: &mut Output,
    ) {
        match state {
            SubchannelState::Ready => publish_ready(id, out),
            other => publish_fixed(other.clone(), out),
        }
    }

    fn load_report(
        &mut self,
        id: EndpointId,
        _report: &LoadReport,
        _now: Instant,
        out: &mut Output,
    ) {
        publish_ready(id, out);
    }

    fn exit_idle(&mut self, _now: Instant, out: &mut Output) {
        publish_fixed(SubchannelState::Connecting, out);
    }

    fn timer(&mut self, _now: Instant, out: &mut Output) {
        self.due = None;
        publish_ready(TICKED, out);
    }

    fn poll_timeout(&self) -> Option<Instant> {
        self.due
    }
}

/// The default registry, and the probe.
fn registry() -> Registry {
    let mut registry = Registry::default();
    registry.register(ProbeBuilder);
    registry
}

/// Parses a `loadBalancingConfig` list that may use the probe.
fn parse(json: &str) -> Rc<dyn LbConfig> {
    registry().parse_json(json).expect("valid config")
}

/// A harness running `config`.
fn harness_of(config: Rc<dyn LbConfig>) -> Harness {
    let mut h = Harness::new(RR);
    h.lb = config.build(&BuildContext::detached(42));
    h.config = config;
    h
}

/// A harness running a `loadBalancingConfig` list that may use the probe.
fn harness(json: &str) -> Harness {
    harness_of(parse(json))
}

fn report() -> LoadReport {
    LoadReport {
        qps: 100.0,
        cpu_utilization: 0.5,
        ..LoadReport::default()
    }
}

fn dns_error() -> Status {
    Status::unavailable("dns is down")
}

fn failed(message: &str) -> S {
    S::Failure(message.to_owned())
}

const NO_ADDRESSES: &str = "name resolver returned no addresses";

/// The endpoints `n` picks of `state`'s picker take.
fn picks(state: &PickerUpdate, n: usize) -> BTreeSet<EndpointId> {
    let metadata = MetadataMap::new();
    let extensions = http::Extensions::new();
    (0..n)
        .map(|_| {
            match state
                .picker
                .pick(&PickArgs::new("/s/M", &metadata, &extensions))
            {
                PickResult::Ready(p) => p.endpoint,
                other => panic!("expected a ready pick, got {other:?}"),
            }
        })
        .collect()
}

fn in_locality(n: EndpointId, name: &str, weight: u32) -> super::EndpointState {
    super::EndpointState {
        attributes: Attributes::new().with(Locality::new(name, weight)),
        ..endpoint(n)
    }
}

// The small API.

/// The `Debug` forms name what they hold.
#[test]
fn debug_forms_name_their_parts() {
    let registry = format!("{:?}", Registry::default());
    assert!(
        registry.starts_with("Registry { policies: [") && registry.contains("\"round_robin\""),
        "{registry}"
    );
    let update = PickerUpdate {
        state: SubchannelState::Idle,
        picker: Rc::new(Only(1)),
    };
    assert_eq!(format!("{update:?}"), "PickerUpdate { state: Idle, .. }");
    let waker = PolicyWaker::detached();
    assert_eq!(format!("{waker:?}"), "PolicyWaker { woken: false }");
    waker.wake();
    assert_eq!(format!("{waker:?}"), "PolicyWaker { woken: true }");
}

/// Of two deadlines, the earlier.
#[test]
fn earliest_takes_the_sooner_of_two_deadlines() {
    let now = Instant::now();
    let later = now + TICK;
    assert_eq!(earliest(Some(later), Some(now)), Some(now));
    assert_eq!(earliest(Some(now), Some(later)), Some(now));
}

/// A policy given another policy's config names both.
#[test]
fn a_config_of_another_policy_is_an_internal_error() {
    let err = config_of::<LazyConfig>(&*config(RR), "lazy").unwrap_err();
    assert_eq!(err.code(), crate::Code::Internal);
    assert_eq!(err.message(), "lazy got a config for round_robin");
}

/// A JSON locality name without all of region, zone and sub-zone is its
/// own label.
#[test]
fn a_partial_json_locality_name_is_its_own_label() {
    let name = r#"{"region":"us-east1","zone":"us-east1-b"}"#;
    assert_eq!(locality_label(name), name);
}

/// ORCA reports skip 32-bit fields, and drop a varint over ten bytes.
#[test]
fn orca_reports_skip_fixed32_fields_and_drop_overlong_varints() {
    let mut msg = vec![4 << 3 | 5, 1, 2, 3, 4];
    msg.push(6 << 3 | 1);
    msg.extend_from_slice(&7.0f64.to_le_bytes());
    let report = super::orca::decode(&msg).unwrap();
    assert_eq!(report.qps, 7.0);
    assert!(super::orca::decode(&[0xff; 10]).is_none());
}

/// A pick's override host and its picker-given authority, locality and
/// metadata read back.
#[test]
fn pick_arguments_and_results_read_back() {
    let metadata = MetadataMap::new();
    let mut extensions = http::Extensions::new();
    let args = PickArgs::new("/s/M", &metadata, &extensions);
    assert!(args.override_host().is_none());
    extensions.insert(OverrideHost("10.0.0.1:443".to_owned()));
    let args = PickArgs::new("/s/M", &metadata, &extensions);
    assert_eq!(
        args.override_host().and_then(OverrideHost::address),
        Some("10.0.0.1:443".parse().unwrap())
    );

    let picked = Picked::new(1);
    assert!(picked.authority().is_none());
    assert!(picked.locality().is_none());
    assert!(picked.metadata().is_none());
    let mut added = MetadataMap::new();
    added.insert("x-rls", "data".parse().unwrap());
    let picked = Picked::new(1)
        .with_authority(http::uri::Authority::from_static("svc.example:443"))
        .with_locality(Rc::from("east"))
        .with_metadata(added);
    assert_eq!(picked.authority().unwrap().as_str(), "svc.example:443");
    assert_eq!(picked.locality(), Some("east"));
    assert_eq!(picked.metadata().unwrap().get("x-rls").unwrap(), "data");
}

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
    h.set(1, super::testing::failure("one"));
    assert_eq!(h.connects(), [2]);
    // Endpoint 1's backoff ends while the pass goes on.
    h.set(1, SubchannelState::Idle);
    assert!(h.connects().is_empty());
    h.set(2, super::testing::failure("two"));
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
        .downcast_ref::<super::ring_hash::Config>()
        .unwrap();
    assert!(c.request_hash_header.is_none());
    assert!(super::ring_hash::build_ring(&[], 1, 16).is_empty());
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
    h.set(1, super::testing::failure("one"));
    // Recovering: the other endpoint connects.
    assert_eq!(h.connects(), [2]);
    h.set(2, SubchannelState::Idle);
    for _ in 0..8 {
        assert_eq!(kind(&h.pick()), "connect 2");
    }
    h.set(2, super::testing::failure("two"));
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
    h.set(1, super::testing::failure("one"));
    h.set(2, super::testing::failure("two"));
    h.set(3, SubchannelState::Ready);
    let step = u64::MAX / 64;
    for i in 0..64 {
        let result = h.pick_with(Some(i * step), &MetadataMap::new());
        assert_eq!(kind(&result), "ready 3", "hash {}", i * step);
    }
}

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

/// Runs `n` calls through `h`'s picker; calls to `failing` fail.
fn calls(h: &Harness, n: usize, failing: &[EndpointId]) {
    for _ in 0..n {
        let PickResult::Ready(p) = h.pick() else {
            panic!("no pick")
        };
        let ok = !failing.contains(&p.endpoint);
        p.tracker.finish(ok);
    }
}

/// Success-rate ejection skips an interval without enough calls, and
/// ejects nothing at a maximum ejection percentage of 0.
#[test]
fn success_rate_ejection_needs_calls_and_room_to_eject() {
    let mut h = Harness::new(
        r#"[{"outlier_detection_experimental": {
            "interval": "10s", "maxEjectionPercent": 0,
            "successRateEjection": {"requestVolume": 1, "minimumHosts": 1},
            "childPolicy": [{"round_robin": {}}]}}]"#,
    );
    h.update(endpoints([1, 2, 3])).unwrap();
    h.ready([1, 2, 3]);
    h.advance(Duration::from_secs(10));
    assert_eq!(h.spread(30).len(), 3);
    calls(&h, 300, &[1]);
    h.advance(Duration::from_secs(10));
    assert_eq!(h.spread(30).len(), 3, "endpoint 1 stays");
}

/// priority: a child that is not an object and a priority that is not a
/// string are named.
#[test]
fn priority_config_errors_name_bad_children_and_priorities() {
    let errors =
        config_errors(r#"[{"priority_experimental": {"children": {"a": 5}, "priorities": [7]}}]"#);
    let path = "loadBalancingConfig[0].priority_experimental";
    assert!(
        errors.contains(&(format!("{path}.children.a"), "is not an object".to_owned())),
        "{errors:?}"
    );
    assert!(
        errors.contains(&(
            format!("{path}.priorities[0]"),
            "is not a string".to_owned()
        )),
        "{errors:?}"
    );
}

/// priority: a child dropped from the priorities is kept out of use, and
/// one that was in use is no longer.
#[test]
fn priority_drops_children_no_longer_listed() {
    const AB: &str = r#"[{"priority_experimental": {"priorities": ["a", "b"], "children": {
        "a": {"config": [{"round_robin": {}}]},
        "b": {"config": [{"round_robin": {}}]}}}}]"#;
    const A: &str = r#"[{"priority_experimental": {"priorities": ["a"], "children": {
        "a": {"config": [{"round_robin": {}}]},
        "b": {"config": [{"round_robin": {}}]}}}}]"#;
    let mut h = Harness::new(AB);
    // Child a has no endpoints and fails: b is in use.
    h.update(vec![endpoint_at(1, &["b"])]).unwrap();
    assert_eq!(h.connects(), [1]);
    assert_eq!(h.state(), S::Connecting);
    // An endpoint of no child changes nothing.
    h.set(9, SubchannelState::Ready);
    assert_eq!(h.state(), S::Connecting);
    // Exit idle that changes nothing publishes nothing.
    h.exit_idle();
    h.ready([1]);
    assert_eq!(h.picked(), 1);
    h.reconfigure(A, vec![endpoint_at(1, &["b"])]).unwrap();
    assert_eq!(h.state(), failed(NO_ADDRESSES));
}

/// priority passes load reports and its children's timers through, and
/// an update that changes no child's state changes nothing.
#[test]
fn priority_passes_reports_and_child_timers() {
    let mut h = harness(
        r#"[{"priority_experimental": {"priorities": ["p"], "children": {
            "p": {"config": [{"probe": {"quietUpdate": true}}]}}}}]"#,
    );
    h.update(vec![endpoint_at(1, &["p"])]).unwrap();
    assert_eq!(h.state(), S::Connecting);
    h.update(vec![endpoint_at(1, &["p"])]).unwrap();
    assert_eq!(h.state(), S::Connecting);
    h.report(1, report());
    assert_eq!(h.picked(), 1);
    h.advance(TICK);
    assert_eq!(h.picked(), TICKED);
}

/// weighted_target: a target that is not an object is named, and a config
/// with no targets fails.
#[test]
fn weighted_target_needs_target_objects_and_some_targets() {
    let errors = config_errors(r#"[{"weighted_target_experimental": {"targets": {"a": 5}}}]"#);
    assert_eq!(
        errors,
        [(
            "loadBalancingConfig[0].weighted_target_experimental.targets.a".to_owned(),
            "is not an object".to_owned()
        )]
    );
    let mut h = Harness::new(r#"[{"weighted_target_experimental": {"targets": {}}}]"#);
    let err = h.update(endpoints([1])).unwrap_err();
    assert_eq!(err.message(), "weighted_target has no targets");
    assert_eq!(h.state(), failed("weighted_target has no targets"));
}

/// weighted_target passes load reports and timers to its targets, and
/// exit idle only to idle ones.
#[test]
fn weighted_target_passes_reports_and_timers_to_targets() {
    let mut h = harness(
        r#"[{"weighted_target_experimental": {"targets": {
            "a": {"weight": 1, "childPolicy": [{"probe": {}}]}}}}]"#,
    );
    h.update(vec![endpoint_at(1, &["a"])]).unwrap();
    assert_eq!(h.state(), S::Connecting);
    h.exit_idle();
    assert_eq!(h.state(), S::Connecting);
    h.report(1, report());
    assert_eq!(h.picked(), 1);
    h.advance(TICK);
    assert_eq!(h.picked(), TICKED);
    // A report of no target's endpoint changes nothing.
    h.report(9, report());
    assert_eq!(h.picked(), TICKED);
}

/// wrr_locality: a resolver error before any list fails; then load
/// reports, exit idle and timers reach the localities' children.
#[test]
fn wrr_locality_passes_reports_and_timers_through() {
    let mut h = harness(r#"[{"wrr_locality_experimental": {"childPolicy": [{"probe": {}}]}}]"#);
    assert_eq!(
        h.update_with(Err(dns_error())).unwrap_err().message(),
        "dns is down"
    );
    assert_eq!(h.state(), failed("dns is down"));
    h.update(vec![in_locality(1, "a", 1)]).unwrap();
    assert_eq!(h.state(), S::Connecting);
    h.exit_idle();
    assert_eq!(h.state(), S::Connecting);
    h.report(1, report());
    assert_eq!(h.picked(), 1);
    h.advance(TICK);
    assert_eq!(h.picked(), TICKED);
}

/// random_subsetting passes load reports of its subset only, exit idle and
/// timers to its child.
#[test]
fn random_subsetting_passes_reports_of_its_subset_and_timers() {
    let mut h = harness(
        r#"[{"random_subsetting_experimental": {"subsetSize": 1,
            "childPolicy": [{"probe": {}}]}}]"#,
    );
    h.update(endpoints([1, 2, 3])).unwrap();
    assert_eq!(h.state(), S::Connecting);
    let mut reported = BTreeSet::new();
    for id in 1..=3 {
        h.report(id, report());
        if h.state() == S::Ready {
            reported.insert(h.picked());
        }
    }
    assert_eq!(reported.len(), 1, "only the subset's reports: {reported:?}");
    h.exit_idle();
    assert_eq!(h.state(), S::Connecting);
    h.advance(TICK);
    assert_eq!(h.picked(), TICKED);
}

// The channel's policy choice.

/// Policies show which they are; a service config that names none selects
/// pick_first.
#[test]
fn channel_policies_show_which_they_are() {
    use crate::client::lb::{Backend, PickInfo, Picker, Policy};
    use crate::client::service_config::ServiceConfig;

    struct First;
    impl Picker for First {
        fn pick(&self, _call: &PickInfo<'_>, _ready: &[Backend]) -> usize {
            0
        }
    }

    assert_eq!(format!("{:?}", Policy::PickFirst), "PickFirst");
    assert_eq!(format!("{:?}", Policy::RoundRobin), "RoundRobin");
    assert_eq!(format!("{:?}", Policy::custom(First)), "Custom(..)");
    let configured = Policy::from_json(RR).unwrap();
    assert_eq!(format!("{configured:?}"), "Configured(round_robin)");
    let Policy::Configured(inner) = &configured else {
        panic!("{configured:?}")
    };
    assert_eq!(format!("{inner:?}"), format!("{:?}", config(RR)));
    let none: ServiceConfig = "{}".parse().unwrap();
    assert!(matches!(
        Policy::from_service_config(&none).unwrap(),
        Policy::PickFirst
    ));
}
