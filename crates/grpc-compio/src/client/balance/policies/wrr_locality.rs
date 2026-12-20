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
mod tests {
    use super::super::testing::{Harness, S, config_errors, endpoint};
    use super::super::{Attributes, EndpointState};
    use super::*;

    const WL: &str = r#"[{"wrr_locality_experimental": {"childPolicy": [{"round_robin": {}}]}}]"#;

    fn in_locality(n: EndpointId, name: &str, weight: u32) -> EndpointState {
        EndpointState {
            attributes: Attributes::new().with(Locality::new(name, weight)),
            ..endpoint(n)
        }
    }

    #[test]
    fn config_needs_a_child() {
        let e = config_errors(r#"[{"wrr_locality_experimental": {}}]"#);
        assert_eq!(
            e[0].0,
            "loadBalancingConfig[0].wrr_locality_experimental.childPolicy"
        );
    }

    #[test]
    fn spreads_by_locality_weight_then_by_child() {
        let mut h = Harness::new(WL);
        h.update(vec![
            in_locality(1, "a", 1),
            in_locality(2, "a", 1),
            in_locality(3, "b", 2),
            in_locality(4, "zero", 0),
        ])
        .unwrap();
        assert_eq!(h.connects(), [1, 2, 3]);
        h.ready([1, 2, 3, 4]);
        let s = h.spread(3000);
        assert!(!s.contains_key(&4));
        let a = s[&1] + s[&2];
        assert!((850..1150).contains(&a), "{s:?}");
        assert!((s[&1] as i64 - s[&2] as i64).abs() <= 1, "round_robin in a");
    }

    #[test]
    fn endpoints_need_a_locality() {
        let mut h = Harness::new(WL);
        assert!(h.update(vec![endpoint(1)]).is_err());
        assert!(matches!(h.state(), S::Failure(_)));
    }

    #[test]
    fn a_resolver_error_keeps_the_localities() {
        let mut h = Harness::new(WL);
        h.update(vec![in_locality(1, "a", 1)]).unwrap();
        h.ready([1]);
        h.update_with(Err(Status::unavailable("dns"))).unwrap();
        assert_eq!(h.picked(), 1);
    }
}
