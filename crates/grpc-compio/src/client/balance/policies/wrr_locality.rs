//! wrr_locality (gRFC A52): spreads calls over localities by their weights,
//! and within each locality by the child policy.
//!
//! Every endpoint carries its [`Locality`] as an attribute. The policy
//! groups the endpoints by locality and runs `weighted_target` over them: a
//! target per locality, weighted by the locality's weight, each running the
//! child policy. Localities of weight 0 get no calls.

use std::any::Any;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Instant;

use serde_json::{Map, Value};

use super::BuildContext;
use super::graceful_switch::GracefulSwitch;
use super::weighted_target::{self, Target};
use super::{
    EndpointId, FieldErrors, LbConfig, LoadBalancer, LoadReport, Locality, Output, PolicyBuilder,
    Registry, SubchannelState, Update, config_of, publish_fixed,
};
use crate::Status;
use crate::client::service_config::json;

pub(super) const NAME: &str = "wrr_locality_experimental";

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
        let child = json::required(config, "childPolicy", path, errors).and_then(|list| {
            registry.parse_list(list, &json::field(path, "childPolicy"), errors)
        })?;
        Some(Rc::new(Config { child }))
    }
}

#[derive(Debug, Clone)]
pub(super) struct Config {
    pub(super) child: Rc<dyn LbConfig>,
}

impl LbConfig for Config {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(WrrLocality {
            child: GracefulSwitch::new(ctx.clone()),
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct WrrLocality {
    /// weighted_target over the localities.
    child: GracefulSwitch,
}

impl LoadBalancer for WrrLocality {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        let config: Config = config_of(&*update.config, NAME)?;
        let (endpoints, targets) = match update.endpoints {
            Ok(list) => {
                let mut targets = BTreeMap::new();
                let mut routed = Vec::with_capacity(list.len());
                for mut endpoint in list {
                    let Some(locality) = endpoint.attributes.get::<Locality>().cloned() else {
                        let status =
                            Status::unavailable("wrr_locality: an endpoint has no locality");
                        publish_fixed(SubchannelState::TransientFailure(status.clone()), out);
                        return Err(status);
                    };
                    if locality.weight == 0 {
                        continue;
                    }
                    targets.insert(
                        locality.name.clone(),
                        Target {
                            weight: locality.weight,
                            child: config.child.clone(),
                        },
                    );
                    endpoint.path.insert(0, locality.name);
                    routed.push(endpoint);
                }
                (Ok(routed), Some(targets))
            }
            Err(status) => (Err(status), None),
        };
        let targets = match targets {
            Some(targets) => targets,
            // A resolver error: the localities stay as they were.
            None => {
                return match self.child.current_name() {
                    Some(_) => Ok(()),
                    None => {
                        let status = endpoints.expect_err("an error");
                        publish_fixed(SubchannelState::TransientFailure(status.clone()), out);
                        Err(status)
                    }
                };
            }
        };
        self.child.update(
            Update {
                endpoints,
                config: Rc::new(weighted_target::Config { targets }),
                attributes: update.attributes,
            },
            now,
            out,
        )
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
