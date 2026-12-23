//! `xds_cluster_manager_experimental` (gRFC A28): a child policy per
//! cluster; each call goes to the child its route chose.

use std::any::Any;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Instant;

use grpc_compio::Status;
use grpc_compio::client::__internal::FieldErrors;
use grpc_compio::client::__internal::{
    BuildContext, ChildManager, EndpointId, EndpointPicker, LbConfig, LoadBalancer, Output,
    PickArgs, PickResult, PolicyBuilder, Registry, Update, config_of,
};
use grpc_compio::client::lb::{LoadReport, SubchannelState};
use serde_json::{Map, Value};

use super::{ClusterSelection, child_policy};

pub(super) const NAME: &str = "xds_cluster_manager_experimental";

pub(super) struct Builder;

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
        let children_path = FieldErrors::field(path, "children");
        let Some(Value::Object(children)) = config.get("children") else {
            errors.add(&children_path, "must be an object");
            return None;
        };
        let mut out = BTreeMap::new();
        let mut ok = true;
        for (name, child) in children {
            let child_path = FieldErrors::field(&children_path, name);
            let Value::Object(child) = child else {
                errors.add(&child_path, "must be an object");
                ok = false;
                continue;
            };
            match child_policy(child, "childPolicy", &child_path, registry, errors) {
                Some(c) => {
                    out.insert(Rc::from(name.as_str()), c);
                }
                None => ok = false,
            }
        }
        ok.then(|| Rc::new(Config { children: out }) as Rc<dyn LbConfig>)
    }
}

#[derive(Debug, Clone)]
pub(super) struct Config {
    pub(super) children: BTreeMap<Rc<str>, Rc<dyn LbConfig>>,
}

impl LbConfig for Config {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(ClusterManager {
            children: ChildManager::new(ctx.clone()),
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct ClusterManager {
    children: ChildManager,
}

impl ClusterManager {
    /// Publishes the children's pickers and the overall state: ready if
    /// any child is, else connecting, else idle, else failing.
    fn publish(&self, out: &mut Output) {
        let mut pickers = BTreeMap::new();
        let (mut ready, mut connecting, mut idle) = (false, false, false);
        for name in self.children.names() {
            if !self.children.is_active(name) {
                continue; // coverage: unreachable (the cluster manager removes children, never deactivates them)
            }
            let Some(s) = self.children.state(name) else {
                continue; // coverage: unreachable (every listed child has a state)
            };
            match s.state {
                SubchannelState::Ready => ready = true,
                SubchannelState::Connecting => connecting = true,
                SubchannelState::Idle => idle = true,
                // TransientFailure, and any state added later.
                _ => {}
            }
            pickers.insert(name.clone(), s.picker.clone());
        }
        let state = if ready {
            SubchannelState::Ready
        } else if connecting {
            SubchannelState::Connecting
        } else if idle {
            SubchannelState::Idle
        } else {
            SubchannelState::TransientFailure(Status::unavailable(
                "xds_cluster_manager: no cluster is reachable",
            ))
        };
        out.publish(state, Rc::new(Picker { pickers }));
    }
}

impl LoadBalancer for ClusterManager {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        let config: Config = config_of(&*update.config, NAME)?;
        self.children.set_attributes(update.attributes);
        self.children.set_endpoints(update.endpoints);
        let old: Vec<Rc<str>> = self.children.names().cloned().collect();
        for name in old {
            if !config.children.contains_key(&name) {
                self.children.remove(&name);
            }
        }
        for (name, child) in &config.children {
            self.children.update(name, child.clone(), false, now, out);
        }
        self.publish(out);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        now: Instant,
        out: &mut Output,
    ) {
        if !self.children.endpoint_state(id, state, now, out).is_empty() {
            self.publish(out);
        }
    }

    fn load_report(&mut self, id: EndpointId, report: &LoadReport, now: Instant, out: &mut Output) {
        if !self.children.load_report(id, report, now, out).is_empty() {
            self.publish(out);
        }
    }

    fn exit_idle(&mut self, now: Instant, out: &mut Output) {
        let names: Vec<Rc<str>> = self.children.names().cloned().collect();
        let mut changed = false;
        for name in names {
            changed |= self.children.exit_idle(&name, now, out);
        }
        if changed {
            self.publish(out);
        }
    }

    fn timer(&mut self, now: Instant, out: &mut Output) {
        if !self.children.timer(now, out).is_empty() {
            self.publish(out);
        }
    }

    fn poll_timeout(&self) -> Option<Instant> {
        self.children.poll_timeout()
    }
}

struct Picker {
    pickers: BTreeMap<Rc<str>, Rc<dyn EndpointPicker>>,
}

impl EndpointPicker for Picker {
    fn pick(&self, call: &PickArgs<'_>) -> PickResult {
        let Some(ClusterSelection(child)) = call.extensions.get::<ClusterSelection>() else {
            return PickResult::Fail(Status::internal(
                "xds_cluster_manager: the call has no cluster selection",
            ));
        };
        match self.pickers.get(&**child) {
            Some(p) => p.pick(call),
            None => PickResult::Fail(Status::unavailable(format!(
                "xds_cluster_manager: unknown cluster {child}"
            ))),
        }
    }
}

#[cfg(test)]
mod tests;
