//! pick_first on endpoints: connect to the endpoints one at a time, in
//! order, and send every call to the first that works.

use std::any::Any;
use std::rc::Rc;
use std::time::Instant;

use serde_json::{Map, Value};

use super::BuildContext;
use super::endpoints::Endpoints;
use super::registry::optional;
use super::{
    Connectivity, EndpointId, EndpointPicker, LbConfig, LoadBalancer, Output, PickArgs, PickResult,
    Picked, PolicyBuilder, Registry, Rng, Update, config_of, no_endpoints, publish_fixed,
};
use crate::Status;
use crate::client::service_config::json::{self, Errors};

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
            attempt: None,
            failing: false,
            rng: Rng::new(ctx.seed()),
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

struct PickFirst {
    endpoints: Endpoints,
    /// The ready endpoint every call takes.
    selected: Option<EndpointId>,
    /// The index of the endpoint being tried in the first pass.
    attempt: Option<usize>,
    /// Every endpoint failed: each is retried when its backoff ends, and
    /// the first to connect is selected.
    failing: bool,
    rng: Rng,
}

impl PickFirst {
    fn select(&mut self, id: EndpointId, out: &mut Output) {
        self.selected = Some(id);
        self.attempt = None;
        self.failing = false;
        out.publish(Connectivity::Ready, Rc::new(Selected([id])));
    }

    /// Tries endpoints from index `from` on: selects a ready one, waits for
    /// a connecting one, connects an idle one, skips failed ones.
    fn try_from(&mut self, from: usize, out: &mut Output) {
        for i in from..self.endpoints.len() {
            let t = &self.endpoints.list[i];
            let id = t.endpoint.id;
            match t.raw {
                Connectivity::Ready => return self.select(id, out),
                Connectivity::TransientFailure(_) => continue,
                Connectivity::Idle => out.connect(id),
                Connectivity::Connecting => {}
            }
            self.attempt = Some(i);
            if !self.failing {
                publish_fixed(Connectivity::Connecting, out);
            }
            return;
        }
        // The pass is over: every endpoint failed.
        self.attempt = None;
        self.failing = true;
        let status = self
            .endpoints
            .list
            .iter()
            .rev()
            .find_map(|t| t.failure.clone())
            .unwrap_or_else(no_endpoints);
        publish_fixed(Connectivity::TransientFailure(status), out);
        out.request_resolution();
        // Endpoints already past their backoff try again at once.
        for t in &self.endpoints.list {
            if matches!(t.raw, Connectivity::Idle) {
                out.connect(t.endpoint.id);
            }
        }
    }
}

impl LoadBalancer for PickFirst {
    fn update(&mut self, update: Update, _now: Instant, out: &mut Output) -> Result<(), Status> {
        let config: Config = config_of(&*update.config, NAME)?;
        let mut list = match update.endpoints {
            Ok(list) => list,
            Err(status) => {
                if self.endpoints.is_empty() {
                    publish_fixed(Connectivity::TransientFailure(status.clone()), out);
                    return Err(status);
                }
                return Ok(());
            }
        };
        if config.shuffle_address_list {
            for i in (1..list.len()).rev() {
                list.swap(i, self.rng.below(i as u64 + 1) as usize);
            }
        }
        self.endpoints.set(list);
        if self.endpoints.is_empty() {
            self.selected = None;
            self.attempt = None;
            publish_fixed(Connectivity::TransientFailure(no_endpoints()), out);
            out.request_resolution();
            return Err(no_endpoints());
        }
        if let Some(id) = self.selected
            && self.endpoints.get(id).is_some_and(|t| t.is_ready())
        {
            return Ok(());
        }
        self.selected = None;
        self.failing = false;
        self.try_from(0, out);
        Ok(())
    }

    fn endpoint_state(
        &mut self,
        id: EndpointId,
        state: &Connectivity,
        _now: Instant,
        out: &mut Output,
    ) {
        let Some(change) = self.endpoints.report(id, state) else {
            return;
        };
        if self.selected == Some(id) {
            if !state.is_ready() {
                // The connection was lost: idle until a call comes.
                self.selected = None;
                publish_fixed(Connectivity::Idle, out);
                out.request_resolution();
            }
            return;
        }
        if self.selected.is_some() {
            return;
        }
        if state.is_ready() {
            return self.select(id, out);
        }
        if self.failing {
            if change.backoff_over {
                out.connect(id);
            }
            if change.failed {
                // A newer failure to report.
                publish_fixed(state.clone(), out);
            }
            return;
        }
        if change.failed && self.attempt == Some(change.index) {
            self.try_from(change.index + 1, out);
        }
    }

    fn exit_idle(&mut self, _now: Instant, out: &mut Output) {
        if self.selected.is_none() && self.attempt.is_none() && !self.failing {
            self.try_from(0, out);
        }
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

#[cfg(test)]
mod tests {
    use super::super::testing::{Harness, S, config_errors, endpoints, failure, kind};
    use super::*;

    const PF: &str = r#"[{"pick_first": {}}]"#;

    #[test]
    fn tries_endpoints_in_order() {
        let mut h = Harness::new(PF);
        h.update(endpoints([1, 2, 3])).unwrap();
        assert_eq!(h.connects(), [1]);
        assert_eq!(h.state(), S::Connecting);
        h.set(1, Connectivity::Connecting);
        h.set(1, failure("one down"));
        assert_eq!(h.connects(), [2]);
        assert_eq!(h.state(), S::Connecting);
        h.set(2, Connectivity::Ready);
        assert_eq!(h.state(), S::Ready);
        assert_eq!(h.picked(), 2);
    }

    #[test]
    fn all_failing_retries_each_after_backoff() {
        let mut h = Harness::new(PF);
        h.update(endpoints([1, 2])).unwrap();
        h.connects();
        h.set(1, failure("a"));
        h.set(2, failure("b"));
        assert_eq!(h.state(), S::Failure("b".into()));
        assert_eq!(h.resolutions(), 1);
        assert_eq!(kind(&h.pick()), "fail b");
        h.connects();
        h.set(1, Connectivity::Idle);
        assert_eq!(h.connects(), [1]);
        h.set(1, Connectivity::Connecting);
        assert_eq!(h.state(), S::Failure("b".into()));
        h.set(1, Connectivity::Ready);
        assert_eq!(h.picked(), 1);
    }

    #[test]
    fn lost_connection_goes_idle_until_a_call() {
        let mut h = Harness::new(PF);
        h.update(endpoints([1, 2])).unwrap();
        h.connects();
        h.set(1, Connectivity::Ready);
        h.set(1, Connectivity::Idle);
        assert_eq!(h.state(), S::Idle);
        assert_eq!(kind(&h.pick()), "exit idle");
        assert_eq!(h.resolutions(), 1);
        h.exit_idle();
        assert_eq!(h.connects(), [1]);
        assert_eq!(h.state(), S::Connecting);
    }

    #[test]
    fn update_keeps_a_selected_endpoint_that_stays() {
        let mut h = Harness::new(PF);
        h.update(endpoints([1, 2])).unwrap();
        h.connects();
        h.set(1, Connectivity::Ready);
        h.update(endpoints([3, 1])).unwrap();
        assert!(h.connects().is_empty());
        assert_eq!(h.picked(), 1);
        h.update(endpoints([3])).unwrap();
        assert_eq!(h.connects(), [3]);
        assert_eq!(h.state(), S::Connecting);
    }

    #[test]
    fn shuffles_when_asked() {
        let mut firsts = std::collections::BTreeSet::new();
        for seed in 0..20 {
            let config =
                super::super::testing::config(r#"[{"pick_first": {"shuffleAddressList": true}}]"#);
            let mut lb = config.build(&BuildContext::detached(seed));
            let mut out = Output::default();
            lb.update(
                Update {
                    endpoints: Ok(endpoints(1..=5)),
                    config,
                },
                Instant::now(),
                &mut out,
            )
            .unwrap();
            firsts.insert(out.connect[0]);
        }
        assert!(firsts.len() > 1);
        assert_eq!(
            config_errors(r#"[{"pick_first": {"shuffleAddressList": 1}}]"#)[0].0,
            "loadBalancingConfig[0].pick_first.shuffleAddressList"
        );
    }
}
