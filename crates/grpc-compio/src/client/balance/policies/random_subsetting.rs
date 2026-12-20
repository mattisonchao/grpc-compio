//! random_subsetting (gRFC A68): each client uses only `subsetSize` of the
//! endpoints, so that many clients spread their connections over a large
//! set of servers without each connecting to all.
//!
//! A client picks a random seed when it is built and ranks the endpoints by
//! the XXH64 hash of their hash key under that seed; the child policy gets
//! the first `subsetSize`. The ranking of an endpoint doesn't depend on the
//! others, so adding or removing endpoints changes the subset little.

use std::any::Any;
use std::collections::HashSet;
use std::rc::Rc;
use std::time::Instant;

use serde_json::{Map, Value};

use super::BuildContext;
use super::graceful_switch::GracefulSwitch;
use super::xxhash::xxh64;
use super::{
    EndpointId, EndpointState, LbConfig, LoadBalancer, LoadReport, Output, PolicyBuilder, Registry,
    Rng, SubchannelState, Update, config_of,
};
use crate::Status;
use crate::client::service_config::json::{self, Errors};

pub(super) const NAME: &str = "random_subsetting_experimental";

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
        let size_path = json::field(path, "subsetSize");
        let size = json::required(config, "subsetSize", path, errors).and_then(|v| {
            let n = json::unsigned(v, &size_path, errors)?;
            if n == 0 || n > u64::from(u32::MAX) {
                errors.add(&size_path, "must be between 1 and 4294967295");
                return None;
            }
            Some(n as usize)
        });
        let child = json::required(config, "childPolicy", path, errors)
            .and_then(|list| registry.parse_list(list, &json::field(path, "childPolicy"), errors));
        Some(Rc::new(Config {
            subset_size: size?,
            child: child?,
        }))
    }
}

#[derive(Debug, Clone)]
pub(super) struct Config {
    pub(super) subset_size: usize,
    pub(super) child: Rc<dyn LbConfig>,
}

impl LbConfig for Config {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        let mut rng = Rng::new(ctx.seed());
        Box::new(RandomSubsetting {
            hash_seed: rng.next_u64(),
            child: GracefulSwitch::new(ctx.with_seed(rng.next_u64())),
            subset: HashSet::new(),
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct RandomSubsetting {
    /// This client's seed: different clients rank endpoints differently.
    hash_seed: u64,
    child: GracefulSwitch,
    /// The endpoints the child has.
    subset: HashSet<EndpointId>,
}

/// The first `size` endpoints by the hash of their key under `seed`, in
/// their original order.
pub(super) fn subset(endpoints: Vec<EndpointState>, size: usize, seed: u64) -> Vec<EndpointState> {
    if endpoints.len() <= size {
        return endpoints;
    }
    let mut ranked: Vec<(u64, usize)> = endpoints
        .iter()
        .enumerate()
        .map(|(i, e)| (xxh64(e.hash_key.as_bytes(), seed), i))
        .collect();
    ranked.sort_unstable();
    let keep: HashSet<usize> = ranked[..size].iter().map(|&(_, i)| i).collect();
    endpoints
        .into_iter()
        .enumerate()
        .filter(|(i, _)| keep.contains(i))
        .map(|(_, e)| e)
        .collect()
}

impl LoadBalancer for RandomSubsetting {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        let config: Config = config_of(&*update.config, NAME)?;
        let endpoints = update.endpoints.map(|list| {
            let chosen = subset(list, config.subset_size, self.hash_seed);
            self.subset = chosen.iter().map(|e| e.id).collect();
            chosen
        });
        self.child.update(
            Update {
                endpoints,
                config: config.child,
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
        if self.subset.contains(&id) {
            self.child.endpoint_state(id, state, now, out);
        }
    }

    fn load_report(&mut self, id: EndpointId, report: &LoadReport, now: Instant, out: &mut Output) {
        if self.subset.contains(&id) {
            self.child.load_report(id, report, now, out);
        }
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
    use std::collections::BTreeMap;

    use super::super::testing::{Harness, config, config_errors, endpoints};
    use super::*;

    const RS: &str = r#"[{"random_subsetting_experimental": {"subsetSize": 3,
        "childPolicy": [{"round_robin": {}}]}}]"#;

    #[test]
    fn config_requires_size_and_child() {
        let c = config(RS);
        let c = c.as_any().downcast_ref::<Config>().unwrap();
        assert_eq!(c.subset_size, 3);
        assert_eq!(c.child.name(), "round_robin");
        let e = config_errors(r#"[{"random_subsetting_experimental": {"subsetSize": 0}}]"#);
        assert_eq!(e.len(), 2);
        assert_eq!(
            e[1].0,
            "loadBalancingConfig[0].random_subsetting_experimental.subsetSize"
        );
    }

    #[test]
    fn the_child_gets_only_the_subset() {
        let mut h = Harness::new(RS);
        h.update(endpoints(1..=10)).unwrap();
        let connected = h.connects();
        assert_eq!(connected.len(), 3);
        // Others' states don't reach the child.
        let outside = (1..=10).find(|id| !connected.contains(id)).unwrap();
        h.set(outside, SubchannelState::Ready);
        h.ready(connected.iter().copied());
        assert_eq!(h.spread(30).len(), 3);
        // Fewer endpoints than the size: all of them.
        h.update(endpoints([1, 2])).unwrap();
        h.ready([1, 2]);
        assert_eq!(h.spread(10).len(), 2);
    }

    #[test]
    fn subsets_are_stable_and_spread_across_clients() {
        let all = endpoints(1..=20);
        let base: Vec<EndpointId> = subset(all.clone(), 5, 7).iter().map(|e| e.id).collect();
        // Removing an endpoint outside the subset changes nothing.
        let outside = (1..=20).find(|id| !base.contains(id)).unwrap();
        let fewer: Vec<EndpointState> = all.iter().filter(|e| e.id != outside).cloned().collect();
        let again: Vec<EndpointId> = subset(fewer, 5, 7).iter().map(|e| e.id).collect();
        assert_eq!(base, again);
        // Over many clients every endpoint is used about as often.
        let mut uses: BTreeMap<EndpointId, usize> = BTreeMap::new();
        for seed in 0..2000 {
            for e in subset(all.clone(), 5, seed) {
                *uses.entry(e.id).or_default() += 1;
            }
        }
        assert_eq!(uses.len(), 20);
        // 2000 * 5 / 20 = 500 each.
        assert!(uses.values().all(|&n| (400..600).contains(&n)), "{uses:?}");
    }
}
