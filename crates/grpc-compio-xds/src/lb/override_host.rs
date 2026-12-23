//! `xds_override_host_experimental` (gRFC A55): stateful session affinity.
//! A call whose session cookie names an endpoint (the
//! [`OverrideHost`](grpc_compio::client::__internal::OverrideHost)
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
use grpc_compio::client::__internal::FieldErrors;
use grpc_compio::client::__internal::{
    BuildContext, EndpointId, EndpointPicker, GracefulSwitch, LbConfig, LoadBalancer, Output,
    PickArgs, PickResult, Picked, PolicyBuilder, Registry, Update, config_of,
};
use grpc_compio::client::lb::{LoadReport, SubchannelState};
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
            Update::new(endpoints, config.child).with_attributes(update.attributes),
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
mod tests;
