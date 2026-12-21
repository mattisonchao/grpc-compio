//! pick_first on endpoints: connect with Happy Eyeballs (gRFC A61), and send
//! every call to the first endpoint that works.
//!
//! Each update starts a pass over the endpoints in the resolver's order
//! (shuffled when the config asks, gRFC A62; by weight with
//! `GRPC_EXPERIMENTAL_PF_WEIGHTED_SHUFFLING`, gRFC A113), with the address families of
//! their first addresses interleaved (RFC 8305). The pass connects the first
//! endpoint, and the next one each time 250 ms pass or the latest attempt
//! fails, leaving the earlier attempts running ([`Race`]). An endpoint still
//! in backoff from a recent failure counts as tried. The first endpoint to
//! become ready is selected.
//!
//! When every endpoint has failed, the policy reports transient failure and
//! stays there until one connects (gRFC A62), through later updates too.
//! Meanwhile each endpoint reconnects when its backoff ends, and every as
//! many failures as there are endpoints ask the resolver to look again.

use std::any::Any;
use std::rc::Rc;
use std::time::{Duration, Instant};

use serde_json::{Map, Value};

use super::BuildContext;
use super::endpoints::Endpoints;
use super::registry::optional;
use super::{
    EndpointId, EndpointPicker, EndpointState, LbConfig, LoadBalancer, Output, PickArgs,
    PickResult, Picked, PolicyBuilder, Registry, Rng, SubchannelState, Update, config_of,
    no_endpoints, publish_fixed,
};
use crate::Status;
use crate::client::owner::happy_eyeballs::{Family, Next, Race, interleave_by};
use crate::client::service_config::json::{self, Errors};
use crate::metrics::{
    MetricsScope, PICK_FIRST_CONNECTION_ATTEMPTS_FAILED, PICK_FIRST_CONNECTION_ATTEMPTS_SUCCEEDED,
    PICK_FIRST_DISCONNECTIONS,
};

pub(super) const NAME: &str = "pick_first";

pub(super) struct Builder;

impl PolicyBuilder for Builder {
    fn name(&self) -> &'static str {
        NAME
    }

    fn parse_config(
        &self,
        config: &Map<String, Value>,
        path: &str,
        _registry: &Registry,
        errors: &mut Errors,
    ) -> Option<Rc<dyn LbConfig>> {
        let shuffle = optional(config, "shuffleAddressList", path, errors, json::boolean);
        Some(Rc::new(Config {
            shuffle_address_list: shuffle.unwrap_or(false),
        }))
    }
}

#[derive(Debug, Clone)]
pub(super) struct Config {
    /// Shuffle the endpoints of each update (gRFC A62), to spread clients.
    shuffle_address_list: bool,
}

impl LbConfig for Config {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(PickFirst {
            endpoints: Endpoints::default(),
            selected: None,
            pass: None,
            failing: false,
            failures: 0,
            rng: Rng::new(ctx.seed()),
            metrics: ctx.metrics().clone(),
            attempt_delay: ctx.attempt_delay(),
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct PickFirst {
    /// In the order a pass tries them.
    endpoints: Endpoints,
    /// The ready endpoint every call takes.
    selected: Option<EndpointId>,
    /// The Happy Eyeballs pass in progress, over `endpoints` by index.
    pass: Option<Race>,
    /// A pass failed and no endpoint has been ready since: the policy is in
    /// transient failure, and each endpoint reconnects when its backoff
    /// ends.
    failing: bool,
    /// Failures while `failing` since the last re-resolution request.
    failures: usize,
    rng: Rng,
    /// Where it records gRFC A78's pick_first metrics.
    metrics: MetricsScope,
    /// How long an attempt of a pass runs alone before the next starts.
    attempt_delay: Duration,
}

impl PickFirst {
    fn select(&mut self, id: EndpointId, out: &mut Output) {
        self.selected = Some(id);
        self.pass = None;
        self.failing = false;
        self.failures = 0;
        // The other endpoints' attempts in flight stop (gRFC A61), as gRPC
        // C++'s pick_first drops its other subchannels once one is selected
        // (pick_first.cc:775).
        for t in &self.endpoints.list {
            if t.endpoint.id != id && matches!(t.raw, SubchannelState::Connecting) {
                out.cancel(t.endpoint.id);
            }
        }
        out.publish(SubchannelState::Ready, Rc::new(Selected([id])));
    }

    fn start_pass(&mut self, now: Instant, out: &mut Output) {
        if !self.failing {
            publish_fixed(SubchannelState::Connecting, out);
        }
        let mut race = Race::new(self.endpoints.len(), self.attempt_delay);
        let next = race.start(now);
        self.pass = Some(race);
        self.follow(next, now, out);
    }

    /// Carries out what the pass asks: an attempt selects a ready endpoint,
    /// connects an idle one, waits for a connecting one, and moves past
    /// one in backoff.
    fn follow(&mut self, mut next: Next, now: Instant, out: &mut Output) {
        loop {
            let index = match next {
                Next::Attempt(index) => index,
                Next::Wait => return,
                Next::AllFailed => return self.pass_failed(out),
            };
            let t = &self.endpoints.list[index];
            let id = t.endpoint.id;
            match t.raw {
                SubchannelState::Ready => return self.select(id, out),
                SubchannelState::Idle => out.connect(id),
                SubchannelState::Connecting => {}
                SubchannelState::TransientFailure(_) => {
                    let Some(pass) = &mut self.pass else { return };
                    next = pass.failed(index, now);
                    continue;
                }
            }
            return;
        }
    }

    /// Every endpoint failed in the pass: report it, ask the resolver to
    /// look again, and reconnect those whose backoff is already over.
    fn pass_failed(&mut self, out: &mut Output) {
        self.pass = None;
        self.failing = true;
        self.failures = 0;
        let status = self
            .endpoints
            .list
            .iter()
            .rev()
            .find_map(|t| t.failure.clone())
            .unwrap_or_else(no_endpoints);
        publish_fixed(SubchannelState::TransientFailure(status), out);
        out.request_resolution();
        for t in &self.endpoints.list {
            if matches!(t.raw, SubchannelState::Idle) {
                out.connect(t.endpoint.id);
            }
        }
    }
}

impl LoadBalancer for PickFirst {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        let config: Config = config_of(&*update.config, NAME)?;
        let mut list = match update.endpoints {
            Ok(list) => list,
            Err(status) => {
                if self.endpoints.is_empty() {
                    publish_fixed(SubchannelState::TransientFailure(status.clone()), out);
                    return Err(status);
                }
                return Ok(());
            }
        };
        // gRFC A61: shuffle the endpoints, then interleave address families.
        // Each endpoint's subchannel interleaves its own addresses.
        if config.shuffle_address_list {
            shuffle(&mut list, &mut self.rng, weighted_shuffling_enabled());
        }
        let list = interleave_by(list, |e: &EndpointState| {
            e.addresses.first().map(Family::of)
        });
        self.endpoints.set(list);
        if self.endpoints.is_empty() {
            self.selected = None;
            self.pass = None;
            publish_fixed(SubchannelState::TransientFailure(no_endpoints()), out);
            out.request_resolution();
            return Err(no_endpoints());
        }
        if let Some(id) = self.selected
            && self.endpoints.get(id).is_some_and(|t| t.is_ready())
        {
            return Ok(());
        }
        self.selected = None;
        self.start_pass(now, out);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &SubchannelState,
        now: Instant,
        out: &mut Output,
    ) {
        let Some(change) = self.endpoints.report(id, state) else {
            return;
        };
        if self.selected == Some(id) {
            if !state.is_ready() {
                // The connection was lost: idle until a call comes.
                self.metrics
                    .add_counter(&PICK_FIRST_DISCONNECTIONS, 1, &[], &[]);
                self.selected = None;
                publish_fixed(SubchannelState::Idle, out);
                out.request_resolution();
            }
            return;
        }
        if self.selected.is_some() {
            return;
        }
        // Counted as the policy sees its attempts (gRFC A78): of the Happy
        // Eyeballs attempts racing, only the first to connect is a success
        // (the rest are ignored once one is selected); each attempt that
        // fails while none is selected is a failure, in a pass or while
        // failing.
        if state.is_ready() {
            self.metrics
                .add_counter(&PICK_FIRST_CONNECTION_ATTEMPTS_SUCCEEDED, 1, &[], &[]);
            return self.select(id, out);
        }
        if change.failed {
            self.metrics
                .add_counter(&PICK_FIRST_CONNECTION_ATTEMPTS_FAILED, 1, &[], &[]);
        }
        if let Some(pass) = &mut self.pass {
            if change.failed {
                let next = pass.failed(change.index, now);
                self.follow(next, now, out);
            }
            return;
        }
        if self.failing {
            if change.backoff_over {
                out.connect(id);
            }
            if change.failed {
                // A newer failure to report.
                publish_fixed(state.clone(), out);
                self.failures += 1;
                if self.failures >= self.endpoints.len() {
                    self.failures = 0;
                    out.request_resolution();
                }
            }
        }
    }

    fn exit_idle(&mut self, now: Instant, out: &mut Output) {
        if self.selected.is_none() && self.pass.is_none() && !self.failing {
            self.start_pass(now, out);
        }
    }

    fn timer(&mut self, now: Instant, out: &mut Output) {
        if let Some(pass) = &mut self.pass {
            let next = pass.tick(now);
            self.follow(next, now, out);
        }
    }

    fn poll_timeout(&self) -> Option<Instant> {
        self.pass.as_ref().and_then(Race::poll_timeout)
    }
}

/// Every call takes the selected endpoint.
struct Selected([EndpointId; 1]);

impl EndpointPicker for Selected {
    fn pick(&self, _call: &PickArgs<'_>) -> PickResult {
        PickResult::Ready(Picked::new(self.0[0]))
    }

    fn ready(&self) -> Option<&[EndpointId]> {
        Some(&self.0)
    }
}

/// gRFC A113's weighted shuffling, behind
/// `GRPC_EXPERIMENTAL_PF_WEIGHTED_SHUFFLING` (off by default, as in gRPC C++).
const WEIGHTED_SHUFFLING_ENV: &str = "GRPC_EXPERIMENTAL_PF_WEIGHTED_SHUFFLING";

/// Whether weighted shuffling is on. Read as gRPC C++ reads experiment
/// variables: `true`, `yes` or `1` (in any case) turn it on; unset or any
/// other value leaves it off.
fn weighted_shuffling_enabled() -> bool {
    env_flag_on(std::env::var_os(WEIGHTED_SHUFFLING_ENV).as_deref())
}

fn env_flag_on(value: Option<&std::ffi::OsStr>) -> bool {
    value.and_then(|v| v.to_str()).is_some_and(|v| {
        v.eq_ignore_ascii_case("true") || v.eq_ignore_ascii_case("yes") || v == "1"
    })
}

/// Shuffles `list`: uniformly (gRFC A62), or with `weighted` by the
/// endpoints' weights (gRFC A113), as gRPC C++ does it: each endpoint gets
/// the key `E / weight`, with `E` exponentially distributed, and the
/// smallest keys go first (Efraimidis-Spirakis sampling). A weight of 0
/// counts as 1.
fn shuffle(list: &mut Vec<EndpointState>, rng: &mut Rng, weighted: bool) {
    if weighted {
        let mut keyed: Vec<(f64, EndpointState)> = std::mem::take(list)
            .into_iter()
            .map(|e| (-(1.0 - rng.unit()).ln() / f64::from(e.weight.max(1)), e))
            .collect();
        keyed.sort_by(|a, b| a.0.total_cmp(&b.0));
        *list = keyed.into_iter().map(|(_, e)| e).collect();
    } else {
        for i in (1..list.len()).rev() {
            list.swap(i, rng.below(i as u64 + 1) as usize);
        }
    }
}

#[cfg(test)]
mod tests;
