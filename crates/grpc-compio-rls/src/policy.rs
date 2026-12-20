//! The `rls_experimental` load-balancing policy: RLS as a policy of the
//! channel's tree, with a child policy per target, as gRPC runs it (and as
//! xDS's route lookup cluster specifier plugin configures it).
//!
//! The policy owns the cache ([`Cache`]) and a child per target the cache
//! names (plus the default target), made from `childPolicy` with the
//! target written into `childPolicyConfigTargetFieldName`. Each child gets
//! the endpoints whose path starts with its target. Calls read the picker
//! the policy publishes: an entry with an answer sends the call to the
//! first of its targets whose child isn't failing; an entry backing off
//! sends it to the default target, or fails it; no entry queues it and
//! asks the policy for a lookup. Lookups run on tasks of their own, on a
//! channel to the lookup service, and hand their answers back to the
//! policy.
//!
//! Pickers and lookup tasks leave needs and answers for the policy and
//! wake it through the channel's [`PolicyWaker`]; it takes them in its
//! timer. An answer's header data goes with each call it routes, in
//! `x-google-rls-data`.

use std::any::Any;
use std::cell::RefCell;
use std::collections::{HashMap, HashSet};
use std::rc::Rc;
use std::time::Instant;

use grpc_compio::client::lb::{
    BuildContext, ChildManager, EndpointId, EndpointPicker, FieldErrors, LbConfig, LoadBalancer,
    LoadReport, Output, PickArgs, PickResult, PickerUpdate, PolicyBuilder, PolicyWaker, Registry,
    SubchannelState, Update, config_of,
};
use grpc_compio::client::{Channel, ChildChannelConfig, Endpoint};
use grpc_compio::metadata::{Ascii, MetadataMap, MetadataValue};
use grpc_compio::{Request, Status, rt};
use serde_json::{Map, Value};

use crate::cache::{Answer, Cache, EntryView, Lookup, Pick, Reason, Settings, decide};
use crate::config::RlsConfig;
use crate::keys::KeyMap;
use crate::pb::RouteLookupRequest;
use crate::pb::route_lookup_request::Reason as PbReason;
use crate::pb::route_lookup_service_client::RouteLookupServiceClient;

/// The policy's name in `loadBalancingConfig`.
pub const NAME: &str = "rls_experimental";

/// Keeps a target's resources while a cache entry names it: xDS subscribes
/// the target cluster (gRFC A74), so its child has endpoints.
pub trait TargetSubscriber: 'static {
    /// Starts keeping `target`; dropping the result stops.
    fn subscribe(&self, target: &str) -> Box<dyn Any>;
}

/// The `rls_experimental` policy, for a channel to `host` (the target's
/// authority, the `host` extra key of the key builders). Register it in the
/// channel's [`Registry`].
///
/// ```
/// use grpc_compio::client::lb::Registry;
/// use grpc_compio_rls::RlsPolicy;
///
/// let mut registry = Registry::default();
/// registry.register(RlsPolicy::new("my-service.example.com"));
/// ```

#[derive(Clone)]
pub struct RlsPolicy {
    host: Rc<str>,
    subscriber: Option<Rc<dyn TargetSubscriber>>,
}

impl std::fmt::Debug for RlsPolicy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RlsPolicy")
            .field("host", &self.host)
            .field("subscriber", &self.subscriber.is_some())
            .finish()
    }
}

impl RlsPolicy {
    /// The policy of a channel to `host`.
    pub fn new(host: impl Into<Rc<str>>) -> Self {
        RlsPolicy {
            host: host.into(),
            subscriber: None,
        }
    }

    /// Has `subscriber` keep each target while the cache names it.
    pub fn subscriber(mut self, subscriber: impl TargetSubscriber) -> Self {
        self.subscriber = Some(Rc::new(subscriber));
        self
    }
}

/// `child_policy` with `field` set to `target` in each entry's config.
fn with_target(child_policy: &[Value], field: &str, target: &str) -> Value {
    Value::Array(
        child_policy
            .iter()
            .map(|entry| {
                let mut entry = entry.clone();
                if let Some(object) = entry.as_object_mut() {
                    for config in object.values_mut() {
                        if let Some(config) = config.as_object_mut() {
                            config.insert(field.to_owned(), Value::String(target.to_owned()));
                        }
                    }
                }
                entry
            })
            .collect(),
    )
}

impl PolicyBuilder for RlsPolicy {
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
        let rls = match RlsConfig::from_json(&Value::Object(config.clone()).to_string()) {
            Ok(rls) => rls,
            Err(error) => {
                errors.add(path, error.to_string());
                return None;
            }
        };
        // The child policy must make sense for some target.
        let probe = rls
            .route_lookup
            .default_target
            .clone()
            .unwrap_or_else(|| "rls-probe-target".to_owned());
        let children = with_target(
            &rls.child_policy,
            &rls.child_policy_config_target_field_name,
            &probe,
        );
        if let Err(error) = registry.parse(&children) {
            errors.add(&FieldErrors::field(path, "childPolicy"), error.to_string());
            return None;
        }
        Some(Rc::new(Config {
            rls: Rc::new(rls),
            registry: registry.clone(),
            host: self.host.clone(),
            subscriber: self.subscriber.clone(),
        }))
    }
}

#[derive(Clone)]
pub(crate) struct Config {
    rls: Rc<RlsConfig>,
    registry: Registry,
    host: Rc<str>,
    subscriber: Option<Rc<dyn TargetSubscriber>>,
}

impl std::fmt::Debug for Config {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RlsConfig")
            .field("rls", &self.rls)
            .field("host", &self.host)
            .finish_non_exhaustive()
    }
}

impl Config {
    /// The child config of `target`.
    fn child(&self, target: &str) -> Result<Rc<dyn LbConfig>, Status> {
        let list = with_target(
            &self.rls.child_policy,
            &self.rls.child_policy_config_target_field_name,
            target,
        );
        self.registry
            .parse(&list)
            .map_err(|e| Status::unavailable(format!("RLS target {target:?}: {e}")))
    }
}

impl LbConfig for Config {
    fn name(&self) -> &'static str {
        NAME
    }

    fn build(&self, ctx: &BuildContext) -> Box<dyn LoadBalancer> {
        Box::new(RlsLb {
            cache: cache_for(&self.rls),
            config: self.clone(),
            children: ChildManager::new(ctx.clone()),
            child_errors: HashMap::new(),
            shared: Rc::new(Shared::new(ctx.waker().clone())),
            lookups: None,
            child_channels: ctx.child_channels().cloned(),
            published: None,
            last_now: None,
            subscriptions: HashMap::new(),
        })
    }

    fn as_any(&self) -> &dyn Any {
        self
    }
}

fn cache_for(rls: &RlsConfig) -> Cache {
    Cache::new(Settings {
        max_age: rls.route_lookup.max_age,
        stale_age: rls.route_lookup.stale_age,
        size_limit: rls.route_lookup.cache_size_bytes,
    })
}

/// What pickers and lookup tasks hand the policy, and the waker that runs
/// it to take them.
struct Shared {
    /// Keys calls need looked up.
    needs: RefCell<Vec<KeyMap>>,
    /// Answers of lookups.
    done: RefCell<Vec<(KeyMap, Result<Answer, Status>)>>,
    waker: PolicyWaker,
}

impl Shared {
    fn new(waker: PolicyWaker) -> Self {
        Shared {
            needs: RefCell::default(),
            done: RefCell::default(),
            waker,
        }
    }

    /// A call needs `keys` looked up.
    fn need(&self, keys: KeyMap) {
        self.needs.borrow_mut().push(keys);
        self.waker.wake();
    }

    /// A lookup ended.
    fn answer(&self, keys: KeyMap, result: Result<Answer, Status>) {
        self.done.borrow_mut().push((keys, result));
        self.waker.wake();
    }

    /// Whether the policy has something to take.
    fn pending(&self) -> bool {
        !self.needs.borrow().is_empty() || !self.done.borrow().is_empty()
    }
}

struct RlsLb {
    config: Config,
    cache: Cache,
    children: ChildManager,
    /// Targets whose child config could not be made.
    child_errors: HashMap<String, Status>,
    shared: Rc<Shared>,
    lookups: Option<RouteLookupServiceClient<Channel>>,
    /// The settings of the lookup channel (gRFC A110): the parent channel's.
    child_channels: Option<ChildChannelConfig>,
    /// The cache generation last published.
    published: Option<u64>,
    /// When the policy last ran.
    last_now: Option<Instant>,
    /// The subscription of each target, with a subscriber.
    subscriptions: HashMap<String, Box<dyn Any>>,
}

fn random() -> f64 {
    (rt::random_u64() >> 11) as f64 / (1u64 << 53) as f64
}

impl RlsLb {
    /// The targets that need a child: those cached answers name, and the
    /// default target.
    fn targets(&self) -> HashSet<String> {
        let mut targets: HashSet<String> = self
            .cache
            .targets()
            .into_iter()
            .map(str::to_owned)
            .collect();
        if let Some(default) = &self.config.rls.route_lookup.default_target {
            targets.insert(default.clone());
        }
        targets
    }

    /// Makes a child for every target, and retires the others.
    fn sync_children(&mut self, now: Instant, out: &mut Output) {
        let targets = self.targets();
        if let Some(subscriber) = &self.config.subscriber {
            for target in &targets {
                self.subscriptions
                    .entry(target.clone())
                    .or_insert_with(|| subscriber.subscribe(target));
            }
            self.subscriptions
                .retain(|target, _| targets.contains(target));
        }
        for target in &targets {
            if self.children.is_active(target) || self.child_errors.contains_key(target) {
                continue;
            }
            self.start_child(target, now, out);
        }
        let gone: Vec<Rc<str>> = self
            .children
            .names()
            .filter(|name| !targets.contains(&***name) && self.children.is_active(name))
            .cloned()
            .collect();
        for name in gone {
            self.children.deactivate(&name, now);
        }
        self.child_errors
            .retain(|target, _| targets.contains(target));
    }

    fn start_child(&mut self, target: &str, now: Instant, out: &mut Output) {
        match self.config.child(target) {
            Ok(child) => {
                let name: Rc<str> = Rc::from(target);
                self.children.reactivate(&name);
                self.children.update(&name, child, false, now, out);
            }
            Err(status) => {
                self.child_errors.insert(target.to_owned(), status);
            }
        }
    }

    /// Takes what calls and lookups left, and runs the cache.
    fn run(&mut self, now: Instant, out: &mut Output) {
        self.last_now = Some(now);
        let needs: Vec<KeyMap> = self.shared.needs.borrow_mut().drain(..).collect();
        for keys in needs {
            if let Some(lookup) = self.cache.request(&keys, now, random()) {
                self.send(lookup);
            }
        }
        let done: Vec<_> = self.shared.done.borrow_mut().drain(..).collect();
        for (keys, result) in done {
            self.cache.response(&keys, result, now, random());
        }
        if self.cache.poll_timeout().is_some_and(|at| at <= now) {
            self.cache.expire(now);
        }
        if self.published != Some(self.cache.generation()) {
            self.sync_children(now, out);
            self.publish(out);
        }
    }

    /// Sends `lookup` on a task of its own.
    fn send(&mut self, lookup: Lookup) {
        let target = &self.config.rls.route_lookup.lookup_service;
        if self.lookups.is_none() {
            let uri = if target.contains("://") {
                target.clone()
            } else {
                format!("http://{target}")
            };
            match Endpoint::from_shared(uri) {
                Ok(endpoint) => {
                    // The child settings first: the lookup service's URI
                    // is ours.
                    let endpoint = match &self.child_channels {
                        Some(children) => children.apply(endpoint),
                        None => endpoint,
                    };
                    self.lookups = Some(RouteLookupServiceClient::new(endpoint.connect_lazy()));
                }
                Err(e) => {
                    let status = Status::unavailable(format!("invalid lookup service: {e}"));
                    self.shared
                        .done
                        .borrow_mut()
                        .push((lookup.keys, Err(status)));
                    return;
                }
            }
        }
        let client = self.lookups.clone().expect("made above");
        let shared = self.shared.clone();
        let timeout = self.config.rls.route_lookup.lookup_service_timeout;
        rt::spawn(async move {
            let reason = match lookup.reason {
                Reason::Miss => PbReason::Miss,
                Reason::Stale => PbReason::Stale,
            };
            let mut request = Request::new(RouteLookupRequest {
                target_type: "grpc".to_owned(),
                reason: reason as i32,
                stale_header_data: lookup.stale_header_data,
                key_map: lookup.keys.clone().into_iter().collect(),
                extensions: Vec::new(),
            });
            request.set_timeout(timeout);
            let result = client.route_lookup(request).await.map(|response| {
                let response = response.into_inner();
                Answer {
                    targets: response.targets,
                    header_data: response.header_data,
                }
            });
            shared.answer(lookup.keys, result);
        })
        .detach();
    }

    /// Publishes the picker of the cache and children as they are.
    fn publish(&mut self, out: &mut Output) {
        self.published = Some(self.cache.generation());
        let mut children = HashMap::new();
        let (mut ready, mut connecting) = (false, false);
        let mut failure = None;
        for name in self.children.names() {
            if !self.children.is_active(name) {
                continue;
            }
            if let Some(update) = self.children.state(name) {
                match &update.state {
                    SubchannelState::Ready => ready = true,
                    SubchannelState::TransientFailure(status) => {
                        failure.get_or_insert_with(|| status.clone());
                    }
                    // Idle, Connecting, and any state added later.
                    _ => connecting = true,
                }
                children.insert(name.to_string(), update.clone());
            } // coverage: unreachable (every child has a state)
        }
        // Calls with keys not looked up yet still need the picker, so it
        // is published in every state.
        let state = if ready {
            SubchannelState::Ready
        } else if connecting || failure.is_none() {
            SubchannelState::Connecting
        } else {
            SubchannelState::TransientFailure(failure.expect("checked"))
        };
        let picker = RlsPicker {
            config: self.config.clone(),
            entries: self.cache.views(),
            children,
            child_errors: self.child_errors.clone(),
            shared: self.shared.clone(),
        };
        out.publish(state, Rc::new(picker));
    }
}

impl LoadBalancer for RlsLb {
    fn update(&mut self, update: Update, now: Instant, out: &mut Output) -> Result<(), Status> {
        let config: Config = config_of(&*update.config, NAME)?;
        if config.rls.route_lookup != self.config.rls.route_lookup {
            self.cache = cache_for(&config.rls);
            self.lookups = None;
        }
        self.config = config;
        self.children.set_attributes(update.attributes);
        self.children.set_endpoints(update.endpoints);
        // Every child takes the new endpoints, and the new config if it
        // changed.
        self.child_errors.clear();
        let targets = self.targets();
        for target in &targets {
            self.start_child(target, now, out);
        }
        self.sync_children(now, out);
        self.run(now, out);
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
        let names: Vec<Rc<str>> = self.children.names().cloned().collect();
        let mut changed = false;
        for name in names {
            changed |= self.children.exit_idle(&name, now, out);
        }
        self.run(now, out);
        if changed {
            self.publish(out);
        }
    }

    fn timer(&mut self, now: Instant, out: &mut Output) {
        let changed = !self.children.timer(now, out).is_empty();
        self.run(now, out);
        if changed {
            self.publish(out);
        }
    }

    fn poll_timeout(&self) -> Option<Instant> {
        // Needs and answers waiting: due now.
        let poll = self.last_now.filter(|_| self.shared.pending());
        [
            poll,
            self.cache.poll_timeout(),
            self.children.poll_timeout(),
        ]
        .into_iter()
        .flatten()
        .min()
    }
}

/// Routes each call by its cache entry.
struct RlsPicker {
    config: Config,
    entries: HashMap<KeyMap, EntryView>,
    children: HashMap<String, PickerUpdate>,
    child_errors: HashMap<String, Status>,
    shared: Rc<Shared>,
}

impl RlsPicker {
    /// The pick of the first target whose child isn't failing, or of the
    /// first target.
    fn pick_targets(&self, targets: &[String], call: &PickArgs<'_>) -> Option<PickResult> {
        let usable = targets.iter().find(|t| {
            self.children
                .get(*t)
                .is_some_and(|c| !matches!(c.state, SubchannelState::TransientFailure(_)))
        });
        let target = usable.or_else(|| targets.first())?;
        if let Some(status) = self.child_errors.get(target) {
            return Some(PickResult::Fail(status.clone()));
        }
        // A child not made yet: the next picker has it.
        Some(match self.children.get(target) {
            Some(child) => child.picker.pick(call),
            None => PickResult::Queue, // coverage: unreachable (the picker is replaced whenever a target gets a child)
        })
    }

    /// The default target's pick, or `status` when there is none.
    fn fallback(&self, status: Status, call: &PickArgs<'_>) -> PickResult {
        match &self.config.rls.route_lookup.default_target {
            Some(default) => self
                .pick_targets(std::slice::from_ref(default), call)
                .unwrap_or(PickResult::Fail(status)),
            None => PickResult::Fail(status),
        }
    }
}

impl EndpointPicker for RlsPicker {
    fn pick(&self, call: &PickArgs<'_>) -> PickResult {
        let keys = self.config.rls.route_lookup.key_builders.build(
            call.path,
            &self.config.host,
            call.metadata,
        );
        let now = rt::now();
        let entry = self.entries.get(&keys);
        match decide(entry, now) {
            Pick::Route(answer) => {
                if entry.is_some_and(|e| now >= e.refresh_at) {
                    self.shared.need(keys);
                }
                let picked = self
                    .pick_targets(&answer.targets, call)
                    .unwrap_or_else(|| PickResult::Fail(Status::unavailable("no RLS targets"))); // coverage: unreachable (an answer has at least one target)
                with_header_data(picked, &answer.header_data)
            }
            Pick::Fail(status) => self.fallback(status, call),
            Pick::Wait => {
                self.shared.need(keys);
                PickResult::Queue
            }
        }
    }
}

/// A pick, with the answer's header data for the target when there is any.
fn with_header_data(picked: PickResult, header_data: &str) -> PickResult {
    let PickResult::Ready(picked) = picked else {
        return picked;
    };
    if header_data.is_empty() {
        return PickResult::Ready(picked);
    }
    let Ok(value) = header_data.parse::<MetadataValue<Ascii>>() else {
        return PickResult::Ready(picked);
    };
    let mut metadata = MetadataMap::new();
    metadata.insert(crate::RLS_DATA_HEADER, value);
    PickResult::Ready(picked.with_metadata(metadata))
}
