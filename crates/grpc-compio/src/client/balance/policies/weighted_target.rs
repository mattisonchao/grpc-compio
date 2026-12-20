//! weighted_target: a child policy per target, each with a weight; calls
//! go to a ready target chosen at random in proportion to the weights, and
//! from there to the target's own pick.
//!
//! Its state is ready if a target is, else connecting if one is, else idle
//! if one is, else failing. A target removed from the config is kept, out of
//! use, for [`CHILD_RETENTION`](super::children::CHILD_RETENTION) in case it comes back.

use std::any::Any;
use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::Instant;

use serde_json::{Map, Value};

use super::BuildContext;
use super::children::ChildManager;
use super::{
    EndpointId, EndpointPicker, LbConfig, LoadBalancer, LoadReport, Output, PickArgs, PickResult,
    PickRng, PolicyBuilder, Registry, Rng, SubchannelState, Update, config_of, no_endpoints,
    publish_fixed,
};
use crate::Status;
use crate::client::service_config::json::{self, Errors};

pub(super) const NAME: &str = "weighted_target_experimental";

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
        errors: &mut Errors,
    ) -> Option<Rc<dyn LbConfig>> {
        let targets_path = json::field(path, "targets");
        let object = json::required(config, "targets", path, errors)
            .and_then(|v| json::object(v, &targets_path, errors))?;
        let mut ok = true;
        let mut targets = BTreeMap::new();
        for (name, target) in object {
            let target_path = json::field(&targets_path, name);
            let Some(target) = json::object(target, &target_path, errors) else {
                ok = false;
                continue;
            };
            let weight = json::required(target, "weight", &target_path, errors).and_then(|w| {
                let w_path = json::field(&target_path, "weight");
                let n = json::unsigned(w, &w_path, errors)?;
                if n == 0 || n > u64::from(u32::MAX) {
                    errors.add(&w_path, "must be between 1 and 4294967295");
                    return None;
                }
                Some(n as u32)
            });
            let child =
                json::required(target, "childPolicy", &target_path, errors).and_then(|list| {
                    registry.parse_list(list, &json::field(&target_path, "childPolicy"), errors)
                });
            match (weight, child) {
                (Some(weight), Some(child)) => {
                    targets.insert(Rc::from(name.as_str()), Target { weight, child });
                }
                _ => ok = false,
            }
        }
        ok.then(|| Rc::new(Config { targets }) as Rc<dyn LbConfig>)
    }
}

#[derive(Debug, Clone)]
pub(super) struct Target {
    pub(super) weight: u32,
    pub(super) child: Rc<dyn LbConfig>,
}

#[derive(Debug, Clone)]
pub(super) struct Config {
    pub(super) targets: BTreeMap<Rc<str>, Target>,
}

impl LbConfig for Config {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        let mut rng = Rng::new(ctx.seed());
        Box::new(WeightedTarget {
            config: self.clone(),
            children: ChildManager::new(ctx.with_seed(rng.next_u64())).naming_localities(),
            rng,
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct WeightedTarget {
    config: Config,
    children: ChildManager,
    rng: Rng,
}

impl WeightedTarget {
    fn publish(&mut self, out: &mut Output) {
        let mut ready = Vec::new();
        let (mut connecting, mut idle) = (false, false);
        let mut failure = None;
        for (name, target) in &self.config.targets {
            let Some(child) = self.children.map.get(name) else {
                continue;
            };
            match &child.state.state {
                SubchannelState::Ready => ready.push((target.weight, child.state.picker.clone())),
                SubchannelState::Connecting => connecting = true,
                SubchannelState::Idle => idle = true,
                SubchannelState::TransientFailure(status) => {
                    failure.get_or_insert_with(|| status.clone());
                }
            }
        }
        if ready.is_empty() {
            let state = if connecting {
                SubchannelState::Connecting
            } else if idle {
                SubchannelState::Idle
            } else {
                SubchannelState::TransientFailure(failure.unwrap_or_else(no_endpoints))
            };
            return publish_fixed(state, out);
        }
        let mut total = 0u64;
        let targets = ready
            .into_iter()
            .map(|(weight, picker)| {
                total += u64::from(weight);
                (total, picker)
            })
            .collect();
        out.publish(
            SubchannelState::Ready,
            Rc::new(WeightedPicker {
                targets,
                total,
                rng: PickRng::new(self.rng.next_u64()),
            }),
        );
    }
}

impl LoadBalancer for WeightedTarget {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        self.config = config_of(&*update.config, NAME)?;
        if self.config.targets.is_empty() {
            let status = Status::unavailable("weighted_target has no targets");
            publish_fixed(SubchannelState::TransientFailure(status.clone()), out);
            return Err(status);
        }
        self.children.set_attributes(update.attributes);
        self.children.set_endpoints(update.endpoints);
        for (name, target) in &self.config.targets {
            self.children.reactivate(name);
            self.children
                .update(name, target.child.clone(), false, now, out);
        }
        let gone: Vec<Rc<str>> = self
            .children
            .map
            .keys()
            .filter(|name| !self.config.targets.contains_key(*name))
            .cloned()
            .collect();
        for name in gone {
            self.children.deactivate(&name, now);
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
        let mut changed = false;
        for name in self.config.targets.keys() {
            let idle = self
                .children
                .map
                .get(name)
                .is_some_and(|c| matches!(c.state.state, SubchannelState::Idle));
            if idle {
                changed |= self.children.exit_idle(name, now, out);
            }
        }
        if changed {
            self.publish(out);
        }
    }

    fn timer(&mut self, now: Instant, out: &mut Output) {
        // Removing a child out of use changes nothing calls see.
        if !self.children.timer(now, out).is_empty() {
            self.publish(out);
        }
    }

    fn poll_timeout(&self) -> Option<Instant> {
        self.children.poll_timeout()
    }
}

/// Chooses a ready target by weight, then picks with its picker.
struct WeightedPicker {
    /// Each ready target's picker, after the running total of weights up to
    /// and including it.
    targets: Vec<(u64, Rc<dyn EndpointPicker>)>,
    total: u64,
    rng: PickRng,
}

impl EndpointPicker for WeightedPicker {
    fn pick(&self, call: &PickArgs<'_>) -> PickResult {
        let point = self.rng.below(self.total);
        let i = self.targets.partition_point(|(sum, _)| *sum <= point);
        self.targets[i].1.pick(call)
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::super::children::CHILD_RETENTION;
    use super::super::testing::{Harness, S, config_errors, endpoint_at, failure};
    use super::*;

    const AB: &str = r#"[{"weighted_target_experimental": {"targets": {
        "a": {"weight": 1, "childPolicy": [{"round_robin": {}}]},
        "b": {"weight": 3, "childPolicy": [{"round_robin": {}}]}}}}]"#;

    fn ab() -> Vec<super::super::EndpointState> {
        vec![
            endpoint_at(1, &["a"]),
            endpoint_at(2, &["a"]),
            endpoint_at(3, &["b"]),
        ]
    }

    #[test]
    fn config_errors_name_fields() {
        let e = config_errors(r#"[{"weighted_target_experimental": {}}]"#);
        assert_eq!(
            e[0].0,
            "loadBalancingConfig[0].weighted_target_experimental.targets"
        );
        let e = config_errors(
            r#"[{"weighted_target_experimental": {"targets": {"a": {"weight": 0, "childPolicy": [{"round_robin": {}}]}}}}]"#,
        );
        assert_eq!(
            e[0].0,
            "loadBalancingConfig[0].weighted_target_experimental.targets.a.weight"
        );
        let e = config_errors(
            r#"[{"weighted_target_experimental": {"targets": {"a": {"weight": 1}}}}]"#,
        );
        assert_eq!(
            e[0].0,
            "loadBalancingConfig[0].weighted_target_experimental.targets.a.childPolicy"
        );
    }

    #[test]
    fn splits_calls_by_weight_over_ready_targets() {
        let mut h = Harness::new(AB);
        h.update(ab()).unwrap();
        assert_eq!(h.connects(), [1, 2, 3]);
        assert_eq!(h.state(), S::Connecting);
        h.set(1, SubchannelState::Connecting);
        assert_eq!(h.state(), S::Connecting);
        h.ready([1, 2, 3]);
        let s = h.spread(4000);
        let a = s[&1] + s[&2];
        assert!((850..1150).contains(&a), "{s:?}");
        assert!(
            (s[&1] as i64 - s[&2] as i64).abs() <= 1,
            "a's endpoints take turns"
        );
        // Only ready targets get calls.
        h.set(3, failure("b down"));
        assert_eq!(h.spread(100).len(), 2);
        h.set(1, failure("x"));
        h.set(2, failure("y"));
        assert!(matches!(h.state(), S::Failure(_)));
    }

    #[test]
    fn removed_target_is_kept_for_a_while() {
        let mut h = Harness::new(AB);
        h.update(ab()).unwrap();
        h.ready([1, 2, 3]);
        let only_b = r#"[{"weighted_target_experimental": {"targets": {
            "b": {"weight": 3, "childPolicy": [{"round_robin": {}}]}}}}]"#;
        h.reconfigure(only_b, ab()).unwrap();
        assert_eq!(h.spread(20).keys().copied().collect::<Vec<_>>(), [3]);
        assert!(h.lb.poll_timeout().is_some());
        h.advance(CHILD_RETENTION + Duration::from_secs(1));
        assert_eq!(h.lb.poll_timeout(), None);
        // Back: a new child, which learns endpoints 1 and 2 are ready.
        h.reconfigure(AB, ab()).unwrap();
        assert_eq!(h.spread(400).len(), 3);
    }

    #[test]
    fn exit_idle_reaches_idle_targets() {
        let mut h = Harness::new(
            r#"[{"weighted_target_experimental": {"targets": {
                "a": {"weight": 1, "childPolicy": [{"ring_hash_experimental": {}}]}}}}]"#,
        );
        h.update(vec![endpoint_at(1, &["a"])]).unwrap();
        assert!(h.connects().is_empty());
        h.exit_idle();
        assert_eq!(h.connects(), [1]);
    }
}
