//! `cds_experimental`: one cluster. The xDS resolver gives it the cluster's
//! priority tree as its child policy, or the error that makes the cluster
//! unusable (it does not exist, it was rejected, it has no endpoints), which
//! then fails every call routed to it.

use std::any::Any;
use std::rc::Rc;
use std::time::Instant;

use grpc_compio::Status;
use grpc_compio::client::__internal::FieldErrors;
use grpc_compio::client::__internal::{
    BuildContext, EndpointId, GracefulSwitch, LbConfig, LoadBalancer, Output, PolicyBuilder,
    Registry, Update, config_of,
};
use grpc_compio::client::lb::{LoadReport, SubchannelState};
use grpc_compio::metrics::BACKEND_SERVICE;
use serde_json::{Map, Value};

use super::{child_policy, string_field};

pub(super) const NAME: &str = "cds_experimental";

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
        let cluster = string_field(config, "cluster", path, errors)?;
        // Under RLS the config is a template shared by every target: the
        // trees of the clusters subscribed at call time, by name (gRFC A74).
        let source = match config.get("trees") {
            Some(Value::Object(trees)) => match trees.get(&cluster) {
                Some(Value::Object(tree)) => tree,
                Some(_) => {
                    errors.add(&FieldErrors::field(path, "trees"), "must hold objects");
                    return None;
                }
                None => {
                    return Some(Rc::new(Config {
                        cluster,
                        child: Child::Pending,
                        backend_service: None,
                    }));
                }
            },
            Some(_) => {
                errors.add(&FieldErrors::field(path, "trees"), "must be an object");
                return None;
            }
            None => config,
        };
        let child = if source.contains_key("error") {
            Child::Error(string_field(source, "error", path, errors)?)
        } else {
            Child::Tree(child_policy(source, "childPolicy", path, registry, errors)?)
        };
        let backend_service = source
            .get("backendService")
            .and_then(Value::as_str)
            .map(str::to_owned);
        Some(Rc::new(Config {
            cluster,
            child,
            backend_service,
        }))
    }
}

#[derive(Debug, Clone)]
pub(super) struct Config {
    cluster: String,
    child: Child,
    /// The `grpc.lb.backend_service` its policies label their metrics
    /// with (gRFC A89): the cluster, unless it is an aggregate.
    backend_service: Option<String>,
}

/// What a cds policy runs.
#[derive(Debug, Clone)]
enum Child {
    /// The cluster's priority tree.
    Tree(Rc<dyn LbConfig>),
    /// Why the cluster can't be used.
    Error(String),
    /// A cluster subscribed at call time whose resources have not answered
    /// yet: calls wait.
    Pending,
}

impl LbConfig for Config {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        let ctx = match &self.backend_service {
            Some(name) => ctx.clone().with_label(BACKEND_SERVICE, name.as_str()),
            None => ctx.clone(),
        };
        Box::new(Cds {
            child: GracefulSwitch::new(ctx.clone()),
            ctx,
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct Cds {
    ctx: BuildContext,
    child: GracefulSwitch,
}

impl LoadBalancer for Cds {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        let config: Config = config_of(&*update.config, NAME)?;
        match config.child {
            Child::Tree(child) => self.child.update(
                Update::new(update.endpoints, child).with_attributes(update.attributes),
                now,
                out,
            ),
            Child::Error(e) => {
                self.child = GracefulSwitch::new(self.ctx.clone());
                out.publish_fixed(SubchannelState::TransientFailure(Status::unavailable(
                    format!("cluster {}: {e}", config.cluster),
                )));
                Ok(())
            }
            Child::Pending => {
                self.child = GracefulSwitch::new(self.ctx.clone());
                out.publish_fixed(SubchannelState::Connecting);
                Ok(())
            }
        }
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        now: Instant,
        out: &mut Output,
    ) {
        self.child.endpoint_state(id, state, now, out);
    }

    fn load_report(&mut self, id: EndpointId, report: &LoadReport, now: Instant, out: &mut Output) {
        self.child.load_report(id, report, now, out);
    }

    fn exit_idle(&mut self, now: Instant, out: &mut Output) {
        self.child.exit_idle(now, out);
    }

    fn timer(&mut self, now: Instant, out: &mut Output) {
        self.child.timer(now, out);
    }

    fn poll_timeout(&self) -> Option<Instant> {
        self.child.poll_timeout()
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod tree_template_tests;
