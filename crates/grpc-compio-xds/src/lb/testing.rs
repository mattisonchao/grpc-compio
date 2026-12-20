//! Drives a policy from its JSON config, as a channel would, for tests.

use std::rc::Rc;
use std::time::Instant;

use grpc_compio::Status;
use grpc_compio::client::lb::{
    BuildContext, EndpointId, EndpointState, LbConfig, LoadBalancer, LoadReport, Output, PickArgs,
    PickResult, Picked, PickerUpdate, Registry, SubchannelState, Update,
};
use grpc_compio::metadata::MetadataMap;

use super::{ClusterSelection, LoadStore, registry};

/// A policy's state, simplified.
#[derive(Debug)]
pub(crate) enum S {
    Idle,
    Connecting,
    Ready,
    Failure(Status),
}

pub(crate) struct Harness {
    registry: Registry,
    config: Rc<dyn LbConfig>,
    lb: Box<dyn LoadBalancer>,
    last: Option<PickerUpdate>,
    connects: Vec<EndpointId>,
    /// How many states the policy has published.
    pub(crate) publishes: usize,
    pub(crate) now: Instant,
    pub(crate) loads: Rc<LoadStore>,
}

/// An endpoint with a hierarchical path.
pub(crate) fn endpoint_under(id: EndpointId, path: &[&str]) -> EndpointState {
    let mut e = EndpointState::new(id, format!("10.0.0.{id}:1"));
    e.path = path.iter().map(|p| Rc::from(*p)).collect();
    e
}

impl Harness {
    pub(crate) fn new(json: &str) -> Self {
        Self::with_loads(json, Rc::new(LoadStore::default()))
    }

    /// A harness whose policy counts load in `loads` (shared with others).
    pub(crate) fn with_loads(json: &str, loads: Rc<LoadStore>) -> Self {
        let registry = registry(loads.clone());
        let config = registry.parse_json(json).expect("a valid config");
        let lb = config.build(&BuildContext::detached(7));
        Harness {
            registry,
            config,
            lb,
            last: None,
            connects: Vec::new(),
            publishes: 0,
            now: Instant::now(),
            loads,
        }
    }

    pub(crate) fn config_errors(json: &str) -> Vec<(String, String)> {
        let registry = registry(Rc::new(LoadStore::default()));
        let err = registry.parse_json(json).expect_err("an invalid config");
        err.field_errors()
            .map(|(f, e)| (f.to_owned(), e.to_owned()))
            .collect()
    }

    fn drain(&mut self, mut out: Output) {
        self.connects.append(&mut out.connect);
        if let Some(s) = out.state.take() {
            self.publishes += 1;
            self.last = Some(s);
        }
    }

    pub(crate) fn update(&mut self, endpoints: Vec<EndpointState>) -> Result<(), Status> {
        let mut out = Output::default();
        let r = self.lb.update(
            Update {
                endpoints: Ok(endpoints),
                config: self.config.clone(),
            },
            self.now,
            &mut out,
        );
        self.drain(out);
        r
    }

    /// A resolver error instead of endpoints.
    pub(crate) fn update_error(&mut self, status: Status) -> Result<(), Status> {
        let mut out = Output::default();
        let r = self.lb.update(
            Update {
                endpoints: Err(status),
                config: self.config.clone(),
            },
            self.now,
            &mut out,
        );
        self.drain(out);
        r
    }

    /// Passes an ORCA load report for endpoint `id`.
    pub(crate) fn load_report(&mut self, id: EndpointId, report: &LoadReport) {
        let mut out = Output::default();
        self.lb.load_report(id, report, self.now, &mut out);
        self.drain(out);
    }

    /// Asks the policy to exit idle.
    pub(crate) fn exit_idle(&mut self) {
        let mut out = Output::default();
        self.lb.exit_idle(self.now, &mut out);
        self.drain(out);
    }

    /// When the policy next wants its timer.
    pub(crate) fn poll_timeout(&self) -> Option<Instant> {
        self.lb.poll_timeout()
    }

    /// Moves the clock to `now` and runs the policy's timer.
    pub(crate) fn timer_at(&mut self, now: Instant) {
        self.now = now;
        let mut out = Output::default();
        self.lb.timer(now, &mut out);
        self.drain(out);
    }

    /// The endpoints the policy asked to connect, in order, since the
    /// last call.
    pub(crate) fn take_connects(&mut self) -> Vec<EndpointId> {
        std::mem::take(&mut self.connects)
    }

    /// Reports endpoint `id` idle (its connection closed).
    pub(crate) fn idle(&mut self, ids: impl IntoIterator<Item = EndpointId>) {
        self.set(ids, SubchannelState::Idle);
    }

    pub(crate) fn reconfigure(
        &mut self,
        json: &str,
        endpoints: Vec<EndpointState>,
    ) -> Result<(), Status> {
        self.config = self.registry.parse_json(json).expect("a valid config");
        self.update(endpoints)
    }

    fn set(&mut self, ids: impl IntoIterator<Item = EndpointId>, state: SubchannelState) {
        for id in ids {
            let mut out = Output::default();
            self.lb.endpoint_state(id, &state, self.now, &mut out);
            self.drain(out);
        }
    }

    pub(crate) fn ready(&mut self, ids: impl IntoIterator<Item = EndpointId>) {
        self.set(ids, SubchannelState::Ready);
    }

    pub(crate) fn fail(&mut self, ids: impl IntoIterator<Item = EndpointId>) {
        self.set(
            ids,
            SubchannelState::TransientFailure(Status::unavailable("connect failed")),
        );
    }

    pub(crate) fn state(&self) -> S {
        match &self.last.as_ref().expect("a published state").state {
            SubchannelState::Idle => S::Idle,
            SubchannelState::Connecting => S::Connecting,
            SubchannelState::Ready => S::Ready,
            SubchannelState::TransientFailure(s) => S::Failure(s.clone()),
            other => panic!("a state the tests don't know: {other:?}"),
        }
    }

    /// Picks with these request extensions.
    pub(crate) fn pick_with(&self, ext: &http::Extensions) -> PickResult {
        let md = MetadataMap::new();
        let args = PickArgs::new("/svc/M", &md, ext);
        self.last
            .as_ref()
            .expect("a published picker")
            .picker
            .pick(&args)
    }

    fn selection(child: &str) -> http::Extensions {
        let mut ext = http::Extensions::new();
        ext.insert(ClusterSelection(std::sync::Arc::from(child)));
        ext
    }

    /// Picks for a call routed to `child`; `None` unless a ready endpoint
    /// was picked. The call ends successfully at once.
    pub(crate) fn pick_for(&self, child: &str) -> Option<EndpointId> {
        match self.pick_with(&Self::selection(child)) {
            PickResult::Ready(Picked {
                endpoint, tracker, ..
            }) => {
                tracker.finish(true);
                Some(endpoint)
            }
            _ => None,
        }
    }

    pub(crate) fn pick_fails_for(&self, child: &str) -> String {
        match self.pick_with(&Self::selection(child)) {
            PickResult::Fail(s) => s.message().to_owned(),
            other => panic!("expected a failed pick, got {other:?}"),
        }
    }

    pub(crate) fn pick_fails_without_selection(&self) -> String {
        match self.pick_with(&http::Extensions::new()) {
            PickResult::Fail(s) => s.message().to_owned(),
            other => panic!("expected a failed pick, got {other:?}"),
        }
    }
}

/// What a channel does with a resolver update, without the channel: builds
/// the policy from the update's service config (counting load in a given
/// store), marks every endpoint ready, and picks for calls the way a
/// channel would once the config selector has routed them.
pub(crate) struct ChannelSim {
    lb: Box<dyn LoadBalancer>,
    state: Option<PickerUpdate>,
    endpoints: Vec<EndpointState>,
}

impl ChannelSim {
    /// A channel over `update` with the policies of `registry`, on the
    /// runtime's clock (for policies that read it, such as RLS).
    pub(crate) fn with_registry(
        update: &grpc_compio::client::resolver::ResolverUpdate,
        registry: &Registry,
    ) -> Self {
        let config = Self::config_of(update, registry);
        let endpoints = Self::endpoints_of(update);
        let mut lb = config.build(&BuildContext::detached(3));
        let mut out = Output::default();
        let now = grpc_compio::rt::now();
        lb.update(
            Update {
                endpoints: Ok(endpoints.clone()),
                config,
            },
            now,
            &mut out,
        )
        .expect("the policy takes the update");
        let mut sim = ChannelSim {
            lb,
            state: out.state,
            endpoints,
        };
        sim.all_ready(now);
        sim
    }

    /// A later update from the resolver, as the channel applies it.
    pub(crate) fn apply(
        &mut self,
        update: &grpc_compio::client::resolver::ResolverUpdate,
        registry: &Registry,
    ) {
        let config = Self::config_of(update, registry);
        self.endpoints = Self::endpoints_of(update);
        let mut out = Output::default();
        let now = grpc_compio::rt::now();
        self.lb
            .update(
                Update {
                    endpoints: Ok(self.endpoints.clone()),
                    config,
                },
                now,
                &mut out,
            )
            .expect("the policy takes the update");
        if out.state.is_some() {
            self.state = out.state;
        }
        self.all_ready(now);
    }

    /// Runs the policy's timer if it is due, as the channel would.
    pub(crate) fn tick(&mut self) {
        let now = grpc_compio::rt::now();
        if self.lb.poll_timeout().is_some_and(|at| at <= now) {
            let mut out = Output::default();
            self.lb.timer(now, &mut out);
            if out.state.is_some() {
                self.state = out.state;
            }
        }
    }

    fn config_of(
        update: &grpc_compio::client::resolver::ResolverUpdate,
        registry: &Registry,
    ) -> Rc<dyn LbConfig> {
        let sc: serde_json::Value =
            serde_json::from_str(update.service_config.as_ref().expect("a service config"))
                .expect("JSON");
        registry
            .parse_json(&sc["loadBalancingConfig"].to_string())
            .expect("a valid config")
    }

    fn endpoints_of(update: &grpc_compio::client::resolver::ResolverUpdate) -> Vec<EndpointState> {
        update
            .endpoints
            .iter()
            .enumerate()
            .map(|(i, r)| {
                let mut e = EndpointState::new(i as u64, r.addresses[0].to_string());
                e.addresses = r.addresses.clone().into();
                e.weight = r.weight;
                e.path = r.path.clone();
                e.attributes = r.attributes.clone();
                e
            })
            .collect()
    }

    /// Every endpoint reports ready.
    fn all_ready(&mut self, now: Instant) {
        for id in 0..self.endpoints.len() as u64 {
            let mut out = Output::default();
            self.lb
                .endpoint_state(id, &SubchannelState::Ready, now, &mut out);
            if out.state.is_some() {
                self.state = out.state;
            }
        }
    }

    pub(crate) fn new(
        update: &grpc_compio::client::resolver::ResolverUpdate,
        loads: Rc<LoadStore>,
    ) -> Self {
        let sc: serde_json::Value =
            serde_json::from_str(update.service_config.as_ref().expect("a service config"))
                .expect("JSON");
        let config = registry(loads)
            .parse_json(&sc["loadBalancingConfig"].to_string())
            .expect("a valid config");
        let endpoints: Vec<EndpointState> = update
            .endpoints
            .iter()
            .enumerate()
            .map(|(i, r)| {
                let mut e = EndpointState::new(i as u64, r.addresses[0].to_string());
                e.addresses = r.addresses.clone().into();
                e.weight = r.weight;
                e.path = r.path.clone();
                e.attributes = r.attributes.clone();
                e
            })
            .collect();
        let mut lb = config.build(&BuildContext::detached(3));
        let mut out = Output::default();
        let now = Instant::now();
        lb.update(
            Update {
                endpoints: Ok(endpoints.clone()),
                config,
            },
            now,
            &mut out,
        )
        .expect("the policy takes the update");
        let mut sim = ChannelSim {
            lb,
            state: out.state,
            endpoints,
        };
        for id in 0..sim.endpoints.len() as u64 {
            let mut out = Output::default();
            sim.lb
                .endpoint_state(id, &SubchannelState::Ready, now, &mut out);
            if out.state.is_some() {
                sim.state = out.state;
            }
        }
        sim
    }

    /// Routes a call to `path` with `routes`, puts the route's cluster
    /// choice (and `extra`) in its extensions, and picks: the endpoint's
    /// address and its tracker, or why the pick failed.
    pub(crate) fn call(
        &self,
        routes: &crate::routing::RouteTable,
        path: &str,
        extra: impl FnOnce(&mut http::Extensions),
    ) -> Result<(String, Picked), String> {
        let md = MetadataMap::new();
        let route = routes
            .route(path, &md, 0, &mut || 0)
            .map_err(|s| s.message().to_owned())?;
        let mut ext = http::Extensions::new();
        ext.insert(ClusterSelection(std::sync::Arc::from(&*route.child)));
        extra(&mut ext);
        let picker = &self.state.as_ref().expect("a picker").picker;
        match picker.pick(&PickArgs::new(path, &md, &ext)) {
            PickResult::Ready(p) => Ok((
                self.endpoints[p.endpoint as usize].addresses[0].to_string(),
                p,
            )),
            PickResult::Fail(s) => Err(s.message().to_owned()),
            other => Err(format!("{other:?}")),
        }
    }
}
