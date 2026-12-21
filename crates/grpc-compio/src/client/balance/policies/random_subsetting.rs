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
mod tests;
