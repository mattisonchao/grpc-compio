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

mod leaves;
mod trees;
mod wrappers;
