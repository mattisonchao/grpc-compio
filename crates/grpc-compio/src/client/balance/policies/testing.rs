//! A fake driver for policy tests: fake time, and what the policy asked.

use std::collections::BTreeMap;
use std::rc::Rc;
use std::time::{Duration, Instant};

use super::BuildContext;
use super::{
    EndpointId, EndpointState, LbConfig, LoadBalancer, LoadReport, Output, PickArgs, PickResult,
    PickerUpdate, Registry, SubchannelState, Update,
};
use crate::Status;
use crate::metadata::MetadataMap;

/// Endpoint `n`, at `10.0.0.n:443`.
pub(super) fn endpoint(n: EndpointId) -> EndpointState {
    EndpointState::new(n, format!("10.0.0.{n}:443"))
}

/// Endpoints `ns`.
pub(super) fn endpoints(ns: impl IntoIterator<Item = EndpointId>) -> Vec<EndpointState> {
    ns.into_iter().map(endpoint).collect()
}

/// Endpoint `n` under the hierarchical path `path`.
pub(super) fn endpoint_at(n: EndpointId, path: &[&str]) -> EndpointState {
    EndpointState {
        path: path.iter().map(|p| Rc::from(*p)).collect(),
        ..endpoint(n)
    }
}

pub(super) fn failure(message: &str) -> SubchannelState {
    SubchannelState::TransientFailure(Status::unavailable(message))
}

/// Parses a `loadBalancingConfig` list.
pub(super) fn config(json: &str) -> Rc<dyn LbConfig> {
    Registry::default()
        .parse(&serde_json::from_str(json).expect("test JSON"))
        .expect("valid config")
}

/// The field errors of an invalid `loadBalancingConfig` list.
pub(super) fn config_errors(json: &str) -> Vec<(String, String)> {
    Registry::default()
        .parse(&serde_json::from_str(json).expect("test JSON"))
        .expect_err("invalid config")
        .field_errors()
        .map(|(f, e)| (f.to_owned(), e.to_owned()))
        .collect()
}

/// A short name for a state, to compare.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum S {
    Idle,
    Connecting,
    Ready,
    Failure(String),
}

impl From<&SubchannelState> for S {
    fn from(state: &SubchannelState) -> Self {
        match state {
            SubchannelState::Idle => S::Idle,
            SubchannelState::Connecting => S::Connecting,
            SubchannelState::Ready => S::Ready,
            SubchannelState::TransientFailure(s) => S::Failure(s.message().to_owned()),
        }
    }
}

/// Runs a policy with fake time.
pub(super) struct Harness {
    pub(super) lb: Box<dyn LoadBalancer>,
    pub(super) config: Rc<dyn LbConfig>,
    pub(super) start: Instant,
    pub(super) now: Instant,
    connects: Vec<EndpointId>,
    cancels: Vec<EndpointId>,
    state: Option<PickerUpdate>,
    resolutions: usize,
    metadata: MetadataMap,
}

impl Harness {
    /// A policy from a `loadBalancingConfig` list.
    pub(super) fn new(json: &str) -> Self {
        Self::with_context(json, &BuildContext::detached(42))
    }

    /// A policy from a `loadBalancingConfig` list, built with `ctx`.
    pub(super) fn with_context(json: &str, ctx: &BuildContext) -> Self {
        let config = config(json);
        let now = Instant::now();
        Harness {
            lb: config.build(ctx),
            config,
            start: now,
            now,
            connects: Vec::new(),
            cancels: Vec::new(),
            state: None,
            resolutions: 0,
            metadata: MetadataMap::new(),
        }
    }

    fn drain(&mut self, mut out: Output) {
        self.connects.append(&mut out.connect);
        self.cancels.append(&mut out.cancel);
        if let Some(state) = out.state.take() {
            self.state = Some(state);
        }
        if out.request_resolution {
            self.resolutions += 1;
        }
    }

    pub(super) fn update(&mut self, endpoints: Vec<EndpointState>) -> Result<(), Status> {
        self.update_with(Ok(endpoints))
    }

    pub(super) fn update_with(
        &mut self,
        endpoints: Result<Vec<EndpointState>, Status>,
    ) -> Result<(), Status> {
        let mut out = Output::default();
        let update = Update::new(endpoints, self.config.clone());
        let result = self.lb.update(update, self.now, &mut out);
        self.drain(out);
        result
    }

    /// Switches to a new config of the same policy, with `endpoints`.
    pub(super) fn reconfigure(
        &mut self,
        json: &str,
        endpoints: Vec<EndpointState>,
    ) -> Result<(), Status> {
        self.config = config(json);
        self.update(endpoints)
    }

    pub(super) fn set(&mut self, id: EndpointId, state: SubchannelState) {
        let mut out = Output::default();
        self.lb.endpoint_state(id, &state, self.now, &mut out);
        self.drain(out);
    }

    /// Reports `ids` ready.
    pub(super) fn ready(&mut self, ids: impl IntoIterator<Item = EndpointId>) {
        for id in ids {
            self.set(id, SubchannelState::Ready);
        }
    }

    pub(super) fn report(&mut self, id: EndpointId, report: LoadReport) {
        let mut out = Output::default();
        self.lb.load_report(id, &report, self.now, &mut out);
        self.drain(out);
    }

    pub(super) fn exit_idle(&mut self) {
        let mut out = Output::default();
        self.lb.exit_idle(self.now, &mut out);
        self.drain(out);
    }

    /// Moves time on by `by`, firing every timer due on the way at its time.
    pub(super) fn advance(&mut self, by: Duration) {
        let until = self.now + by;
        while let Some(at) = self.lb.poll_timeout() {
            if at > until {
                break;
            }
            self.now = self.now.max(at);
            let mut out = Output::default();
            self.lb.timer(self.now, &mut out);
            self.drain(out);
        }
        self.now = until;
    }

    /// The connect requests since the last call.
    pub(super) fn connects(&mut self) -> Vec<EndpointId> {
        std::mem::take(&mut self.connects)
    }

    /// The endpoints asked to stop connecting since the last call.
    pub(super) fn cancels(&mut self) -> Vec<EndpointId> {
        std::mem::take(&mut self.cancels)
    }

    /// The re-resolution requests since the last call.
    pub(super) fn resolutions(&mut self) -> usize {
        std::mem::take(&mut self.resolutions)
    }

    /// The last published state.
    pub(super) fn state(&self) -> S {
        S::from(&self.state.as_ref().expect("a published state").state)
    }

    pub(super) fn pick_with(&self, hash: Option<u64>, metadata: &MetadataMap) -> PickResult {
        let mut extensions = http::Extensions::new();
        if let Some(hash) = hash {
            extensions.insert(super::RequestHash(hash));
        }
        let args = PickArgs::new("/test.Service/Method", metadata, &extensions);
        self.state
            .as_ref()
            .expect("a published picker")
            .picker
            .pick(&args)
    }

    pub(super) fn pick(&self) -> PickResult {
        self.pick_with(None, &self.metadata)
    }

    /// The endpoint the next pick takes; panics when it takes none.
    pub(super) fn picked(&self) -> EndpointId {
        match self.pick() {
            PickResult::Ready(p) => p.endpoint,
            other => panic!("expected a ready pick, got {other:?}"),
        }
    }

    /// How many of `n` picks each endpoint got.
    pub(super) fn spread(&self, n: usize) -> BTreeMap<EndpointId, usize> {
        let mut counts = BTreeMap::new();
        for _ in 0..n {
            *counts.entry(self.picked()).or_default() += 1;
        }
        counts
    }
}

/// The short form of a pick result, to compare.
pub(super) fn kind(result: &PickResult) -> String {
    match result {
        PickResult::Ready(p) => format!("ready {}", p.endpoint),
        PickResult::Queue => "queue".to_owned(),
        PickResult::Connect(id) => format!("connect {id}"),
        PickResult::ExitIdle => "exit idle".to_owned(),
        PickResult::Fail(s) => format!("fail {}", s.message()),
        PickResult::Drop(s) => format!("drop {}", s.message()),
    }
}

/// What [`Recorder`] policies saw: the `u32` attribute of each update.
pub(crate) mod recorder {
    use std::any::Any;
    use std::cell::RefCell;
    use std::rc::Rc;
    use std::time::Instant;

    use serde_json::{Map, Value};

    use super::super::{
        BuildContext, FieldErrors, LbConfig, LoadBalancer, Output, PolicyBuilder, Registry,
        SubchannelState, Update,
    };
    use crate::Status;

    thread_local! {
        pub(crate) static SEEN: RefCell<Vec<Option<u32>>> = const { RefCell::new(Vec::new()) };
    }

    pub(crate) const NAME: &str = "test_recorder";

    /// A policy that records each update's `u32` attribute.
    #[derive(Debug)]
    pub(crate) struct Recorder;

    impl PolicyBuilder for Recorder {
        fn name(&self) -> &'static str {
            NAME
        }

        fn parse_config(
            &self,
            _: &Map<String, Value>,
            _: &str,
            _: &Registry,
            _: &mut FieldErrors,
        ) -> Option<Rc<dyn LbConfig>> {
            Some(Rc::new(Recorder))
        }
    }

    impl LbConfig for Recorder {
        fn name(&self) -> &'static str {
            NAME
        }

        fn build(&self, _: &BuildContext) -> Box<dyn LoadBalancer> {
            Box::new(Recorder)
        }

        fn as_any(&self) -> &dyn Any {
            self
        }
    }

    impl LoadBalancer for Recorder {
        fn update(&mut self, update: Update, _: Instant, out: &mut Output) -> Result<(), Status> {
            SEEN.with(|seen| {
                seen.borrow_mut()
                    .push(update.attributes.get::<u32>().copied())
            });
            out.publish_fixed(SubchannelState::Connecting);
            Ok(())
        }

        fn endpoint_state(&mut self, _: u64, _: &SubchannelState, _: Instant, _: &mut Output) {}

        fn exit_idle(&mut self, _: Instant, _: &mut Output) {}
    }
}
