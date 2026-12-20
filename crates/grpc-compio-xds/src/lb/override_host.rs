//! `xds_override_host_experimental` (gRFC A55): stateful session affinity.
//! A call whose session cookie names an endpoint (the
//! [`OverrideHost`](grpc_compio::client::lb::OverrideHost)
//! request extension, with the endpoint's addresses comma-separated, gRFC
//! A61) goes to that endpoint while it is ready and its
//! health is one the cluster allows (`override_host_status`); other calls,
//! and sessions whose endpoint is gone, are picked by the child policy,
//! which only sees endpoints that are healthy or of unknown health.

use std::any::Any;
use std::collections::HashMap;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Instant;

use grpc_compio::Status;
use grpc_compio::client::lb::{
    BuildContext, EndpointId, EndpointPicker, FieldErrors, GracefulSwitch, LbConfig, LoadBalancer,
    LoadReport, Output, PickArgs, PickResult, Picked, PolicyBuilder, Registry, SubchannelState,
    Update, config_of,
};
use serde_json::{Map, Value};

use super::child_policy;
use crate::resource::endpoint::HealthStatus;
use crate::session::PickedHost;

pub(super) const NAME: &str = "xds_override_host_experimental";

/// The health of an endpoint, as the xDS resolver gives it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EndpointHealth(pub(crate) HealthStatus);

impl EndpointHealth {
    /// An endpoint of health `status`.
    pub fn new(status: HealthStatus) -> Self {
        EndpointHealth(status)
    }

    /// The endpoint's health.
    pub fn status(&self) -> HealthStatus {
        self.0
    }
}

pub(super) struct Builder;

fn status_name(s: &str) -> Option<HealthStatus> {
    Some(match s {
        "UNKNOWN" => HealthStatus::Unknown,
        "HEALTHY" => HealthStatus::Healthy,
        "DRAINING" => HealthStatus::Draining,
        _ => return None,
    })
}

/// The `overrideHostStatus` name of a health status.
pub fn status_json(s: HealthStatus) -> &'static str {
    match s {
        HealthStatus::Healthy => "HEALTHY",
        HealthStatus::Draining => "DRAINING",
        _ => "UNKNOWN",
    }
}

impl PolicyBuilder for Builder {
    fn name(&self) -> &'static str {
        NAME
    }

    fn parse_config(
        &self,
        config: &Map<String, Value>,
        path: &str,
        registry: &Registry,
        errors: &mut FieldErrors,
    ) -> Option<Rc<dyn LbConfig>> {
        let mut allowed = vec![HealthStatus::Unknown, HealthStatus::Healthy];
        if let Some(v) = config.get("overrideHostStatus") {
            let field = FieldErrors::field(path, "overrideHostStatus");
            match v.as_array() {
                Some(list) => {
                    allowed.clear();
                    for s in list {
                        match s.as_str().and_then(status_name) {
                            Some(h) => allowed.push(h),
                            None => errors.add(&field, format!("unknown status {s}")),
                        }
                    }
                }
                None => errors.add(&field, "must be an array"),
            }
        }
        let child = child_policy(config, "childPolicy", path, registry, errors)?;
        Some(Rc::new(Config { allowed, child }))
    }
}

#[derive(Debug, Clone)]
pub(super) struct Config {
    allowed: Vec<HealthStatus>,
    child: Rc<dyn LbConfig>,
}

impl LbConfig for Config {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(OverrideHostLb {
            child: GracefulSwitch::new(ctx.clone()),
            allowed: Vec::new(),
            endpoints: HashMap::new(),
            lists: HashMap::new(),
            ready: HashMap::new(),
            last_child: None,
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct OverrideHostLb {
    child: GracefulSwitch,
    allowed: Vec<HealthStatus>,
    /// Each address's endpoint and health.
    endpoints: HashMap<SocketAddr, (EndpointId, HealthStatus)>,
    /// Each endpoint's addresses, in order, for the session cookie.
    lists: HashMap<EndpointId, Rc<[SocketAddr]>>,
    ready: HashMap<EndpointId, bool>,
    last_child: Option<(SubchannelState, Rc<dyn EndpointPicker>)>,
}

impl OverrideHostLb {
    /// Publishes the child's picker (the last one if it published none
    /// now), wrapped, so session overrides follow endpoint changes too.
    fn publish(&mut self, out: &mut Output) {
        if let Some(u) = out.state.take() {
            self.last_child = Some((u.state, u.picker));
        }
        let Some((state, child)) = self.last_child.clone() else {
            return;
        };
        let targets = self
            .endpoints
            .iter()
            .filter(|(_, (id, h))| {
                self.allowed.contains(h) && self.ready.get(id).copied().unwrap_or(false)
            })
            .map(|(addr, (id, _))| (*addr, *id))
            .collect();
        let addresses = self.lists.clone();
        out.publish(
            state,
            Rc::new(Picker {
                child,
                targets,
                addresses,
            }),
        );
    }
}

impl LoadBalancer for OverrideHostLb {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        let config: Config = config_of(&*update.config, NAME)?;
        self.allowed = config.allowed;
        let endpoints = match update.endpoints {
            Ok(list) => {
                self.endpoints.clear();
                self.lists.clear();
                let mut usable = Vec::with_capacity(list.len());
                for e in list {
                    let health = e
                        .attributes
                        .get::<EndpointHealth>()
                        .map_or(HealthStatus::Unknown, |h| h.0);
                    for a in e.addresses.iter() {
                        self.endpoints.insert(*a, (e.id, health));
                    }
                    self.lists.insert(e.id, e.addresses.clone());
                    if health.is_usable() {
                        usable.push(e);
                    }
                }
                let ids: std::collections::HashSet<_> =
                    self.endpoints.values().map(|(id, _)| *id).collect();
                self.ready.retain(|id, _| ids.contains(id));
                Ok(usable)
            }
            Err(s) => Err(s),
        };
        let r = self.child.update(
            Update {
                endpoints,
                config: config.child,
            },
            now,
            out,
        );
        self.publish(out);
        r
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        now: Instant,
        out: &mut Output,
    ) {
        self.ready.insert(id, state.is_ready());
        self.child.endpoint_state(id, state, now, out);
        self.publish(out);
    }

    fn load_report(&mut self, id: EndpointId, report: &LoadReport, now: Instant, out: &mut Output) {
        self.child.load_report(id, report, now, out);
        self.publish(out);
    }

    fn exit_idle(&mut self, now: Instant, out: &mut Output) {
        self.child.exit_idle(now, out);
        self.publish(out);
    }

    fn timer(&mut self, now: Instant, out: &mut Output) {
        self.child.timer(now, out);
        self.publish(out);
    }

    fn poll_timeout(&self) -> Option<Instant> {
        self.child.poll_timeout()
    }
}

struct Picker {
    child: Rc<dyn EndpointPicker>,
    /// The ready endpoints with an allowed health, by address.
    targets: HashMap<SocketAddr, EndpointId>,
    /// The addresses of each endpoint, for the session filter's cookie.
    addresses: HashMap<EndpointId, Rc<[SocketAddr]>>,
}

impl EndpointPicker for Picker {
    fn pick(&self, call: &PickArgs<'_>) -> PickResult {
        // The session's endpoint at any of its addresses (gRFC A61).
        let target = call.override_host().and_then(|host| {
            host.0
                .split(',')
                .filter_map(|a| a.trim().parse::<SocketAddr>().ok())
                .find_map(|a| self.targets.get(&a))
        });
        let result = match target {
            Some(id) => PickResult::Ready(Picked::new(*id)),
            None => self.child.pick(call),
        };
        // Tell the session filter where the call went (gRFC A55).
        if let (PickResult::Ready(p), Some(slot)) = (&result, call.extensions.get::<PickedHost>())
            && let Some(addresses) = self.addresses.get(&p.endpoint)
        {
            slot.set(addresses);
        }
        result
    }
}

#[cfg(test)]
mod tests {
    use grpc_compio::client::lb::{Attributes, EndpointState, OverrideHost};

    use super::super::testing::{Harness, S};
    use super::*;

    fn ep(id: EndpointId, health: HealthStatus) -> EndpointState {
        let mut e = EndpointState::new(id, format!("10.0.0.{id}:1"));
        e.addresses = Rc::from([format!("10.0.0.{id}:1").parse::<SocketAddr>().unwrap()]);
        e.attributes = Attributes::new().with(EndpointHealth(health));
        e
    }

    fn pick_for_host(h: &Harness, host: Option<&str>) -> Option<EndpointId> {
        let mut ext = http::Extensions::new();
        if let Some(host) = host {
            ext.insert(OverrideHost(host.to_owned()));
        }
        match h.pick_with(&ext) {
            PickResult::Ready(p) => Some(p.endpoint),
            _ => None,
        }
    }

    const CONFIG: &str = r#"[{"xds_override_host_experimental": {
        "overrideHostStatus": ["HEALTHY", "UNKNOWN", "DRAINING"],
        "childPolicy": [{"round_robin": {}}]}}]"#;

    #[test]
    fn sessions_stick_to_their_endpoint() {
        let mut h = Harness::new(CONFIG);
        h.update(vec![
            ep(1, HealthStatus::Healthy),
            ep(2, HealthStatus::Healthy),
            ep(3, HealthStatus::Draining),
        ])
        .unwrap();
        h.ready([1, 2, 3]);
        assert!(matches!(h.state(), S::Ready));
        for _ in 0..4 {
            assert_eq!(pick_for_host(&h, Some("10.0.0.2:1")), Some(2));
        }
        // A draining endpoint keeps its sessions, but gets no new calls.
        assert_eq!(pick_for_host(&h, Some("10.0.0.3:1")), Some(3));
        let fresh: Vec<_> = (0..6).map(|_| pick_for_host(&h, None).unwrap()).collect();
        assert!(!fresh.contains(&3), "{fresh:?}");
        // An unknown or failed host falls back to the child.
        assert!(matches!(pick_for_host(&h, Some("10.9.9.9:1")), Some(1 | 2)));
        h.fail([2]);
        assert_eq!(pick_for_host(&h, Some("10.0.0.2:1")), Some(1));
    }

    #[test]
    fn picks_tell_the_session_filter_where_calls_go() {
        let mut h = Harness::new(CONFIG);
        h.update(vec![
            ep(1, HealthStatus::Healthy),
            ep(2, HealthStatus::Healthy),
        ])
        .unwrap();
        h.ready([1, 2]);
        // An overridden pick and a child's pick both fill the slot.
        for host in [Some("10.0.0.2:1"), None] {
            let slot = PickedHost::default();
            let mut ext = http::Extensions::new();
            ext.insert(slot.clone());
            if let Some(host) = host {
                ext.insert(OverrideHost(host.to_owned()));
            }
            let PickResult::Ready(p) = h.pick_with(&ext) else {
                panic!("a ready pick");
            };
            let want: SocketAddr = format!("10.0.0.{}:1", p.endpoint).parse().unwrap();
            assert_eq!(slot.get(), Some(vec![want]));
        }
    }

    #[test]
    fn an_endpoint_with_several_addresses_is_found_at_any_of_them() {
        let mut h = Harness::new(CONFIG);
        let mut dual = ep(1, HealthStatus::Healthy);
        let both: Vec<SocketAddr> = vec![
            "10.0.0.1:1".parse().unwrap(),
            "[fd00::1]:1".parse().unwrap(),
        ];
        dual.addresses = Rc::from(both.clone());
        h.update(vec![dual, ep(2, HealthStatus::Healthy)]).unwrap();
        h.ready([1, 2]);
        // A cookie lists every address; one that left the endpoint (or
        // an unknown one first) still finds it by the others (gRFC A61).
        for host in [
            "10.0.0.1:1,[fd00::1]:1",
            "[fd00::1]:1",
            "10.9.9.9:1,[fd00::1]:1",
        ] {
            for _ in 0..3 {
                assert_eq!(pick_for_host(&h, Some(host)), Some(1), "{host}");
            }
        }
        // The session filter learns every address, in the endpoint's order.
        let slot = PickedHost::default();
        let mut ext = http::Extensions::new();
        ext.insert(slot.clone());
        ext.insert(OverrideHost("[fd00::1]:1".into()));
        assert!(matches!(h.pick_with(&ext), PickResult::Ready(_)));
        assert_eq!(slot.get(), Some(both));
    }

    #[test]
    fn statuses_outside_the_set_are_not_overridden() {
        let mut h = Harness::new(
            r#"[{"xds_override_host_experimental": {"childPolicy": [{"round_robin": {}}]}}]"#,
        );
        h.update(vec![
            ep(1, HealthStatus::Healthy),
            ep(3, HealthStatus::Draining),
        ])
        .unwrap();
        h.ready([1, 3]);
        assert_eq!(pick_for_host(&h, Some("10.0.0.3:1")), Some(1));
    }

    #[test]
    fn config_errors() {
        let e = Harness::config_errors(
            r#"[{"xds_override_host_experimental": {"overrideHostStatus": ["BAD"],
                "childPolicy": [{"round_robin": {}}]}}]"#,
        );
        assert!(e[0].0.ends_with("overrideHostStatus"), "{e:?}");
    }

    /// An `overrideHostStatus` that is not an array is rejected.
    #[test]
    fn rejects_statuses_that_are_not_an_array() {
        let e = Harness::config_errors(
            r#"[{"xds_override_host_experimental": {"overrideHostStatus": "HEALTHY",
                "childPolicy": [{"round_robin": {}}]}}]"#,
        );
        assert_eq!(e.len(), 1, "{e:?}");
        assert!(e[0].0.ends_with("overrideHostStatus"), "{e:?}");
        assert_eq!(e[0].1, "must be an array");
    }

    /// An endpoint's health, made with its public constructor, reads back.
    #[test]
    fn endpoint_health_reads_back() {
        for s in [
            HealthStatus::Unknown,
            HealthStatus::Healthy,
            HealthStatus::Draining,
        ] {
            assert_eq!(EndpointHealth::new(s).status(), s);
        }
    }

    /// An endpoint state before the first update publishes nothing: there
    /// is no child picker to wrap yet.
    #[test]
    fn nothing_is_published_before_the_child_publishes() {
        let mut h = Harness::new(CONFIG);
        h.ready([1]);
        assert_eq!(h.publishes, 0);
    }

    /// A resolver error keeps the endpoints and their sessions.
    #[test]
    fn a_resolver_error_keeps_sessions() {
        let mut h = Harness::new(CONFIG);
        h.update(vec![
            ep(1, HealthStatus::Healthy),
            ep(2, HealthStatus::Healthy),
        ])
        .unwrap();
        h.ready([1, 2]);
        let _ = h.update_error(Status::unavailable("resolver down"));
        assert!(matches!(h.state(), S::Ready));
        assert_eq!(pick_for_host(&h, Some("10.0.0.2:1")), Some(2));
    }

    /// Load reports, exiting idle and timers republish the wrapped picker,
    /// so sessions follow whatever the child did.
    #[test]
    fn child_events_republish() {
        let mut h = Harness::new(CONFIG);
        h.update(vec![
            ep(1, HealthStatus::Healthy),
            ep(2, HealthStatus::Healthy),
        ])
        .unwrap();
        h.ready([1, 2]);
        let n = h.publishes;
        h.load_report(1, &grpc_compio::client::lb::LoadReport::default());
        assert_eq!(h.publishes, n + 1);
        h.exit_idle();
        assert_eq!(h.publishes, n + 2);
        let now = h.now;
        h.timer_at(now);
        assert_eq!(h.publishes, n + 3);
        assert_eq!(pick_for_host(&h, Some("10.0.0.1:1")), Some(1));
    }
}
