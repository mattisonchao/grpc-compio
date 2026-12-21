//! The owner of a channel: its resolver results, its subchannels and its
//! load-balancing policy, as a sans-IO state machine; and the picker
//! snapshot it publishes for calls.
//!
//! The owner keeps one subchannel per address the resolver returns, named
//! by a [`SubchannelId`] that stays while the address does, and runs the
//! policy ([`LoadBalancer`]) over them: the policy knows each subchannel as
//! an endpoint of that id. What the policy asks (connect, re-resolve,
//! publish a picker) becomes [`Action`]s for the driver. The policy sits in
//! a [`GracefulSwitch`], so a change of policy keeps calls flowing.
//!
//! Calls never touch the owner: they read the latest [`Snapshot`] from a
//! [`Board`] and pick synchronously, and only wait (on the board) when the
//! snapshot says to queue. What calls tell the owner (a pick that asks to
//! connect, a load report in a call's trailers) comes back as [`Event`]s.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap, HashSet};
use std::future::poll_fn;
use std::net::SocketAddr;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::{Duration, Instant};

use http::uri::Authority;

use super::subchannel::SubchannelLabels;
use crate::ConnectivityState;
use crate::Status;
use crate::client::balance::policies::OptionalLabels;
use crate::client::balance::policies::Registry;
use crate::client::balance::policies::{
    Attributes, BuildContext, CallTracker, EndpointPicker, EndpointState, GracefulSwitch, LbConfig,
    LoadBalancer, LoadReport, Output, OwnEndpoints, PickArgs, PickResult, PolicyWaker, Rng,
    SubchannelState, Update, fixed_picker,
};
use crate::client::balance::{Policy, SubchannelId, Target};
use crate::client::config_selector::ConfigSelector;
use crate::client::lb::{EndpointLabels, LOCALITY_LABEL, Locality, locality_label};
use crate::client::resolver::{ResolvedEndpoint, ResolverUpdate};
use crate::client::service_config::ServiceConfig;
use crate::metadata::MetadataMap;
use crate::metrics::{BACKEND_SERVICE, MetricsScope};

use super::happy_eyeballs::CONNECTION_ATTEMPT_DELAY;

/// What happened, as the channel's driver saw it.
#[derive(Debug, Clone)]
pub(crate) enum Event {
    /// A call (or `Channel::ready`) is waiting for a connection, and the
    /// snapshot said the channel is idle.
    ExitIdle,
    /// The resolver produced an address list, or failed.
    Resolved(Result<ResolverUpdate, Status>),
    /// A subchannel's connectivity changed.
    Subchannel {
        id: SubchannelId,
        state: SubchannelState,
    },
    /// The connections a subchannel takes calls on changed.
    SubchannelConns { id: SubchannelId },
    /// A pick asked to connect this subchannel (ring_hash does).
    Connect { id: SubchannelId },
    /// A call on this subchannel ended with an ORCA load report.
    LoadReport {
        id: SubchannelId,
        report: LoadReport,
    },
    /// The time [`ChannelOwner::poll_timeout`] gave has come.
    Timer,
    /// `Channel::close`: close every connection, failing their calls, and
    /// start over on the next call. The resolver keeps running.
    Close,
    /// No call has run for the idle timeout: let the connections go, and
    /// start over on the next call. No call is in progress, so the
    /// subchannels drain rather than fail anything. The resolver keeps
    /// running.
    EnterIdle,
    /// `Channel::shutdown`: close every connection, failing their calls,
    /// and stop the resolver, for good. Every later event is ignored.
    Shutdown,
}

/// What the driver must do.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Action {
    /// Start the resolver (once, on the first call).
    StartResolver,
    /// Stop the resolver, for good (`Channel::shutdown`).
    StopResolver,
    /// Ask the resolver to look again.
    RequestResolution,
    /// Create an idle subchannel for `target`.
    CreateSubchannel {
        id: SubchannelId,
        target: Target,
        /// TLS and a proxy the endpoint brings, which its connections use
        /// instead of the channel's.
        security: Option<DialSecurity>,
        /// The optional labels of its metrics.
        labels: SubchannelLabels,
    },
    /// Start connecting a subchannel.
    ConnectSubchannel { id: SubchannelId },
    /// Stop a subchannel's connection attempt in flight: the policy no
    /// longer needs it (#157).
    StopConnecting { id: SubchannelId },
    /// The endpoint's addresses came in a new order: the subchannel's
    /// later dials try them in this one.
    ReorderSubchannel {
        id: SubchannelId,
        addresses: Rc<[SocketAddr]>,
    },
    /// The address went away: the subchannel takes no new calls, and closes
    /// once the calls on it end.
    RemoveSubchannel { id: SubchannelId },
    /// Close a subchannel now, failing its calls (`Channel::close` and
    /// `Channel::shutdown`).
    CloseSubchannel { id: SubchannelId },
    /// Publish a new snapshot, from [`ChannelOwner::view`].
    Publish,
}

/// What calls should see: the policy's state and picker.
#[derive(Clone, Copy)]
pub(crate) struct View<'a> {
    pub(crate) state: &'a SubchannelState,
    pub(crate) picker: &'a Rc<dyn EndpointPicker>,
    pub(crate) config_selector: Option<&'a Rc<dyn ConfigSelector>>,
    /// The resolver's service config, if its latest result had a valid one
    /// (or an invalid one after a valid one).
    pub(crate) service_config: Option<&'a Rc<ServiceConfig>>,
    /// Whether a resolver result has arrived (always, without a resolver).
    pub(crate) resolved: bool,
    /// Shut down for good: every call fails.
    pub(crate) shut: bool,
}

/// How many times in a row the policy may ask for other own endpoints in
/// answer to hearing its last ones, before the channel stops asking it.
const MAX_OWN_ROUNDS: usize = 8;

/// Marks the endpoints of `Channel::balance_list` by their index.
struct ListIndex(usize);

/// How an endpoint's attributes say to dial it: with the
/// [`TransportSecurity`](crate::transport::TransportSecurity) xDS sets per
/// cluster, through the [`Proxy`](crate::client::Proxy) xDS sets per
/// endpoint (gRFC A86), or both. Endpoints at one address that dial
/// differently get different subchannels.
#[derive(Clone, Debug)]
pub(crate) struct DialSecurity {
    key: DialKey,
    #[cfg(feature = "tls")]
    pub(crate) tls: Option<crate::transport::TransportSecurity>,
    pub(crate) proxy: Option<crate::client::Proxy>,
}

/// What tells [`DialSecurity`]s apart: the security by identity, the proxy
/// by value.
type DialKey = (Option<usize>, Option<String>);

impl PartialEq for DialSecurity {
    fn eq(&self, other: &Self) -> bool {
        self.key == other.key
    }
}

impl Eq for DialSecurity {}

/// The labels of a subchannel's metrics (gRFC A94), from its endpoint's
/// attributes: its [`EndpointLabels`], and for the locality, else its
/// [`Locality`].
fn metric_labels(attributes: &Attributes) -> SubchannelLabels {
    let labels = attributes.get::<EndpointLabels>();
    let label = |key| labels.and_then(|l| l.label(key));
    let locality = match label(LOCALITY_LABEL) {
        Some(locality) => Rc::from(locality),
        None => attributes
            .get::<Locality>()
            .map_or_else(|| Rc::from(""), |l| locality_label(&l.name).into()),
    };
    SubchannelLabels {
        backend_service: Rc::from(label(BACKEND_SERVICE).unwrap_or("")),
        locality,
    }
}

fn dial_security(attributes: &crate::client::lb::Attributes) -> Option<DialSecurity> {
    #[cfg(feature = "tls")]
    let tls = attributes
        .get::<crate::transport::TransportSecurity>()
        .cloned();
    #[cfg(feature = "tls")]
    let tls_key = tls.as_ref().map(|tls| tls.key());
    #[cfg(not(feature = "tls"))]
    let tls_key = None;
    let proxy = attributes.get::<crate::client::Proxy>().cloned();
    if tls_key.is_none() && proxy.is_none() {
        return None;
    }
    Some(DialSecurity {
        key: (tls_key, proxy.as_ref().map(crate::client::Proxy::key)),
        #[cfg(feature = "tls")]
        tls,
        proxy,
    })
}

struct Sub {
    target: Target,
    security: Option<DialKey>,
    labels: SubchannelLabels,
    state: SubchannelState,
}

/// The state machine of one channel.
pub(crate) struct ChannelOwner {
    kind: Policy,
    /// The config of the channel's own policy.
    default_config: Rc<dyn LbConfig>,
    /// Where service configs from the resolver find their policies.
    registry: Rc<Registry>,
    /// The policy config of the last valid service config from the
    /// resolver (`Some(None)`: one that names no policy); `None` before
    /// any.
    resolver_config: Option<Option<Rc<dyn LbConfig>>>,
    /// The last valid service config from the resolver; `None` when its
    /// latest result had none, so the channel's own applies.
    service_config: Option<Rc<ServiceConfig>>,
    /// The resolver's config selector, if it gave one.
    /// The resolver's attributes from its last update.
    attributes: Attributes,
    /// The endpoints of the resolver's last good update.
    resolved: Vec<ResolvedEndpoint>,
    /// The resolver's error, if it failed since its last good update.
    resolver_error: Option<Status>,
    /// The endpoints the policy asked for itself ([`Output::own_endpoints`]).
    own: Vec<ResolvedEndpoint>,
    /// The policy asked for other own endpoints since it last heard them.
    own_changed: bool,
    config_selector: Option<Rc<dyn ConfigSelector>>,
    lb: GracefulSwitch,
    /// What the policy wakes the driver with.
    waker: PolicyWaker,
    subchannels: BTreeMap<SubchannelId, Sub>,
    /// The subchannels by [`Target::identity`] and security.
    by_target: HashMap<(Target, Option<DialKey>, SubchannelLabels), SubchannelId>,
    last_id: SubchannelId,
    /// What the policy last published.
    state: SubchannelState,
    picker: Rc<dyn EndpointPicker>,
    /// The policy has the latest addresses: false until the first call, and
    /// again after `Close`.
    active: bool,
    resolver_started: bool,
    /// A call asked to connect before the policy had endpoints: it waits
    /// for the policy to leave idle, so the first update makes it.
    wants_connection: bool,
    /// The latest resolver result, handed to the policy when it becomes
    /// active.
    latest: Option<Result<ResolverUpdate, Status>>,
    /// `Shutdown` happened.
    shut: bool,
    rng: Rng,
    out: Output,
    /// Where the policy records its metrics.
    metrics: MetricsScope,
    /// pick_first's Happy Eyeballs connection attempt delay.
    attempt_delay: Duration,
}

impl ChannelOwner {
    /// A channel whose endpoints come from a resolver, and whose
    /// resolver's service configs name policies of `registry`. `seed` seeds
    /// the policy's random choices.
    pub(crate) fn new(policy: Policy, registry: Rc<Registry>, seed: u64) -> Self {
        let mut rng = Rng::new(seed);
        let waker = PolicyWaker::default();
        ChannelOwner {
            default_config: policy.config().0,
            kind: policy,
            registry,
            resolver_config: None,
            attributes: Attributes::new(),
            resolved: Vec::new(),
            resolver_error: None,
            own: Vec::new(),
            own_changed: false,
            service_config: None,
            config_selector: None,
            lb: GracefulSwitch::new(BuildContext::new(rng.next_u64(), waker.clone())),
            waker,
            subchannels: BTreeMap::new(),
            by_target: HashMap::new(),
            last_id: 0,
            state: SubchannelState::Idle,
            picker: fixed_picker(&SubchannelState::Idle),
            active: false,
            resolver_started: false,
            wants_connection: false,
            latest: None,
            shut: false,
            rng,
            out: Output::default(),
            metrics: MetricsScope::disabled(),
            attempt_delay: CONNECTION_ATTEMPT_DELAY,
        }
    }

    /// A channel to the `count` endpoints of `Channel::balance_list`
    /// ([`Target::Endpoint`]), with no resolver to start.
    pub(crate) fn with_endpoints(policy: Policy, count: usize, seed: u64) -> Self {
        let listed = (0..count).map(|i| ResolvedEndpoint::new([]).with_attribute(ListIndex(i)));
        ChannelOwner {
            latest: Some(Ok(ResolverUpdate::new(listed))),
            resolver_started: true,
            ..Self::new(policy, Rc::new(Registry::default()), seed)
        }
    }

    /// Has the policy record its metrics into `metrics`. Called before the
    /// first event: the policy is built anew.
    pub(crate) fn set_metrics(&mut self, metrics: MetricsScope) {
        self.metrics = metrics;
        self.lb = GracefulSwitch::new(self.context());
    }

    /// Has pick_first wait `delay` before each next attempt of a Happy
    /// Eyeballs pass. Called before the first event: the policy is built
    /// anew.
    pub(crate) fn set_attempt_delay(&mut self, delay: Duration) {
        self.attempt_delay = delay;
        self.lb = GracefulSwitch::new(self.context());
    }

    /// What the policy is built with: a fresh seed, the waker, the metrics.
    fn context(&mut self) -> BuildContext {
        BuildContext::new(self.rng.next_u64(), self.waker.clone())
            .with_metrics(self.metrics.clone())
            .with_attempt_delay(self.attempt_delay)
    }

    /// Whether its policy checks the health of its addresses.
    pub(crate) fn checks_health(&self) -> bool {
        self.kind.checks_health()
    }

    /// What calls should see now.
    pub(crate) fn view(&self) -> View<'_> {
        View {
            state: &self.state,
            picker: &self.picker,
            config_selector: self.config_selector.as_ref(),
            service_config: self.service_config.as_ref(),
            resolved: self.latest.is_some(),
            shut: self.shut,
        }
    }

    /// The subchannels a custom picker chooses among: those the policy's
    /// picker takes in turn, or else every ready one.
    pub(crate) fn ready_ids(&self) -> Vec<SubchannelId> {
        if !self.state.is_ready() {
            return Vec::new();
        }
        match self.picker.ready() {
            Some(ids) => ids.to_vec(),
            None => self
                .subchannels
                .iter()
                .filter(|(_, s)| matches!(s.state, SubchannelState::Ready))
                .map(|(id, _)| *id)
                .collect(),
        }
    }

    /// The subchannels, with their last known state.
    #[cfg(test)]
    pub(crate) fn subchannels(&self) -> impl Iterator<Item = (SubchannelId, &SubchannelState)> {
        self.subchannels.iter().map(|(id, s)| (*id, &s.state))
    }

    /// The waker the policy asks to run again with: a wake means checking
    /// [`poll_timeout`](Self::poll_timeout) now.
    pub(crate) fn waker(&self) -> &PolicyWaker {
        &self.waker
    }

    /// When the policy next needs [`Event::Timer`].
    pub(crate) fn poll_timeout(&self) -> Option<Instant> {
        if self.active {
            self.lb.poll_timeout()
        } else {
            None
        }
    }

    /// Handles `event` at time `now`, pushing what to do onto `out`.
    pub(crate) fn handle(&mut self, event: Event, now: Instant, out: &mut Vec<Action>) {
        if self.shut {
            return;
        }
        match event {
            Event::ExitIdle => {
                if !self.resolver_started {
                    self.resolver_started = true;
                    out.push(Action::StartResolver);
                }
                self.wants_connection = true;
                if !self.active {
                    self.active = true;
                    if let Some(update) = self.latest.clone() {
                        self.apply(update, now, out);
                    }
                } else if matches!(self.state, SubchannelState::Idle) {
                    self.wants_connection = false;
                    self.lb.exit_idle(now, &mut self.out);
                    self.drain(out);
                }
            }
            Event::Resolved(update) => {
                self.latest = Some(update.clone());
                if self.active {
                    self.apply(update, now, out);
                }
            }
            Event::Subchannel { id, state } => {
                let Some(known) = self.subchannels.get_mut(&id) else {
                    return;
                };
                known.state = state.clone();
                self.lb.endpoint_state(id, &state, now, &mut self.out);
                self.drain(out);
            }
            Event::SubchannelConns { id } => {
                if self.ready_ids().contains(&id) {
                    out.push(Action::Publish);
                }
            }
            Event::EnterIdle => {
                // Like Close, but no call is in progress: the subchannels
                // drain rather than fail anything.
                self.active = false;
                for id in std::mem::take(&mut self.subchannels).into_keys() {
                    out.push(Action::RemoveSubchannel { id });
                }
                self.by_target.clear();
                self.lb = GracefulSwitch::new(self.context());
                self.out = Output::default();
                self.own.clear();
                self.own_changed = false;
                self.state = SubchannelState::Idle;
                self.picker = fixed_picker(&SubchannelState::Idle);
                out.push(Action::Publish);
            }
            Event::Connect { id } => {
                if self.subchannels.contains_key(&id) {
                    out.push(Action::ConnectSubchannel { id });
                }
            }
            Event::LoadReport { id, report } => {
                if self.active && self.subchannels.contains_key(&id) {
                    self.lb.load_report(id, &report, now, &mut self.out);
                    self.drain(out);
                }
            }
            Event::Timer => {
                if self.poll_timeout().is_some_and(|at| at <= now) {
                    self.lb.timer(now, &mut self.out);
                    self.drain(out);
                }
            }
            Event::Close => self.close(out),
            Event::Shutdown => {
                self.shut = true;
                self.close(out);
                if self.resolver_started {
                    out.push(Action::StopResolver);
                }
            }
        }
        // The policy asked for other endpoints of its own: it hears them.
        if self.active && std::mem::take(&mut self.own_changed) {
            self.give(now, out);
        }
    }

    /// Closes every subchannel, failing their calls, and starts over idle.
    fn close(&mut self, out: &mut Vec<Action>) {
        self.active = false;
        self.wants_connection = false;
        for id in std::mem::take(&mut self.subchannels).into_keys() {
            out.push(Action::CloseSubchannel { id });
        }
        self.by_target.clear();
        self.lb = GracefulSwitch::new(self.context());
        self.out = Output::default();
        self.own.clear();
        self.own_changed = false;
        self.state = SubchannelState::Idle;
        self.picker = fixed_picker(&SubchannelState::Idle);
        out.push(Action::Publish);
    }

    /// The policy config in force: the resolver's service config's, or the
    /// channel's own.
    fn config(&self) -> Rc<dyn LbConfig> {
        match &self.resolver_config {
            Some(Some(config)) => config.clone(),
            _ => self.default_config.clone(),
        }
    }

    /// Takes the service config and config selector of an update, as gRPC
    /// C++ does (client_channel.cc, `OnResolverResultChangedLocked`): none
    /// means the channel's own config; a valid one is used whole, its
    /// policy and its method configs; an invalid one keeps the last valid
    /// config and selector, and with none before it is the update's error.
    fn take_service_config(
        &mut self,
        json: Option<&str>,
        selector: Option<Rc<dyn ConfigSelector>>,
    ) -> Result<(), Status> {
        let Some(json) = json else {
            self.resolver_config = Some(None);
            self.service_config = None;
            self.config_selector = selector;
            return Ok(());
        };
        let parsed = json.parse::<ServiceConfig>().and_then(|sc| {
            let policy = self.registry.select(&sc)?;
            Ok((sc, policy))
        });
        match parsed {
            Ok((config, policy)) => {
                self.resolver_config = Some(policy);
                self.service_config = Some(Rc::new(config));
                self.config_selector = selector;
                Ok(())
            }
            Err(e) if self.resolver_config.is_some() => {
                tracing::warn!(error = %e, "ignoring an invalid service config from the resolver");
                Ok(())
            }
            Err(e) => Err(Status::unavailable(format!("invalid service config: {e}"))),
        }
    }

    /// Gives the policy a resolver result: subchannels for new endpoints
    /// first, then the update, then the removal of endpoints that went. An
    /// error keeps the endpoints, the config and the config selector.
    fn apply(
        &mut self,
        update: Result<ResolverUpdate, Status>,
        now: Instant,
        out: &mut Vec<Action>,
    ) {
        let config = self.service_config.clone();
        let selector = self.config_selector.clone();
        let update = update.and_then(|update| {
            self.take_service_config(update.service_config.as_deref(), update.config_selector)?;
            self.attributes = update.attributes;
            Ok(update.endpoints)
        });
        match update {
            Ok(endpoints) => {
                self.resolved = endpoints;
                self.resolver_error = None;
            }
            Err(status) => self.resolver_error = Some(status),
        }
        self.give(now, out);
        // Calls take a new service config or config selector at once,
        // whether or not the policy's picker changed, as gRPC C++ swaps it
        // into the data plane on its own (client_channel.cc:1196-1232).
        let changed =
            !same(&config, &self.service_config) || !same(&selector, &self.config_selector);
        if changed && !out.iter().any(|a| matches!(a, Action::Publish)) {
            out.push(Action::Publish);
        }
    }

    /// Gives the policy the resolver's endpoints (or its error) and the
    /// policy's own ones, until the policy stops asking for other own
    /// ones; then removes the subchannels of neither.
    fn give(&mut self, now: Instant, out: &mut Vec<Action>) {
        let mut keep = HashSet::new();
        for _ in 0..MAX_OWN_ROUNDS {
            keep.clear();
            let endpoints = match &self.resolver_error {
                Some(status) => Err(status.clone()),
                None => {
                    let resolved = self.resolved.clone();
                    let mut listed = HashSet::new();
                    let mut endpoints = Vec::with_capacity(resolved.len());
                    for e in resolved {
                        let endpoint = self.endpoint_for(e, out);
                        keep.insert(endpoint.id);
                        // Every policy child gets its own endpoints: two
                        // endpoints that share a subchannel (one connection)
                        // but sit at different paths, as two xDS clusters
                        // with one backend address do, both go to the policy
                        // (#135). The same subchannel twice at one path is
                        // one endpoint.
                        if listed.insert((endpoint.id, endpoint.path.clone())) {
                            endpoints.push(endpoint);
                        }
                    }
                    Ok(endpoints)
                }
            };
            let mut attributes = self.attributes.clone();
            if !self.own.is_empty() {
                let own: Vec<EndpointState> = self
                    .own
                    .clone()
                    .into_iter()
                    .map(|e| self.endpoint_for(e, out))
                    .collect();
                keep.extend(own.iter().map(|e| e.id));
                attributes = attributes.with(OwnEndpoints { endpoints: own });
            }
            // A list the policy can't use is published as a failure by the
            // policy itself.
            let _ = self.lb.update(
                Update {
                    endpoints,
                    config: self.config(),
                    attributes,
                },
                now,
                &mut self.out,
            );
            self.drain(out);
            if !std::mem::take(&mut self.own_changed) {
                break;
            }
        }
        // A call waits on the idle picker it saw before this update. If the
        // policy kept that same picker (a lazy one), nothing wakes the call:
        // leave idle for it now.
        let unchanged = Rc::ptr_eq(&self.picker, &fixed_picker(&SubchannelState::Idle));
        if std::mem::take(&mut self.wants_connection) && unchanged {
            self.lb.exit_idle(now, &mut self.out);
            self.drain(out);
        }
        // After an error, the resolver's endpoints stay.
        if self.resolver_error.is_some() {
            keep.extend(self.subchannels.keys().copied());
        }
        let removed: Vec<SubchannelId> = self
            .subchannels
            .keys()
            .filter(|id| !keep.contains(id))
            .copied()
            .collect();
        for id in removed {
            if let Some(sub) = self.subchannels.remove(&id) {
                self.by_target
                    .remove(&(sub.target.identity(), sub.security, sub.labels));
                out.push(Action::RemoveSubchannel { id });
            } // coverage: unreachable (a removed id is always in the map)
        }
    }

    /// The policy's view of endpoint `e`, with the subchannel it names,
    /// made now if new.
    fn endpoint_for(&mut self, e: ResolvedEndpoint, out: &mut Vec<Action>) -> EndpointState {
        let target = match e.attributes.get::<ListIndex>() {
            Some(ListIndex(i)) => Target::Endpoint(*i),
            None => Target::Addresses(e.addresses.into()),
        };
        let security = dial_security(&e.attributes);
        let security_key = security.as_ref().map(|s| s.key.clone());
        let labels = metric_labels(&e.attributes);
        let identity = (target.identity(), security_key.clone(), labels.clone());
        let id = match self.by_target.get(&identity) {
            Some(id) => {
                // The same endpoint, maybe with its addresses in a new
                // order: its connections stay, and later dials take the new
                // order (gRFC A61).
                if let Some(sub) = self.subchannels.get_mut(id)
                    && sub.target != target
                    && let Target::Addresses(addresses) = &target
                {
                    sub.target = target.clone();
                    out.push(Action::ReorderSubchannel {
                        id: *id,
                        addresses: addresses.clone(),
                    });
                }
                *id
            }
            None => {
                self.last_id += 1;
                let id = self.last_id;
                self.by_target.insert(identity, id);
                self.subchannels.insert(
                    id,
                    Sub {
                        target: target.clone(),
                        security: security_key,
                        labels: labels.clone(),
                        state: SubchannelState::Idle,
                    },
                );
                out.push(Action::CreateSubchannel {
                    id,
                    target: target.clone(),
                    security,
                    labels,
                });
                id
            }
        };
        let mut endpoint =
            EndpointState::new(id, e.hash_key.unwrap_or_else(|| target.hash_key().into()));
        if let Target::Addresses(addresses) = &target {
            endpoint.addresses = addresses.clone();
        }
        endpoint.weight = e.weight;
        endpoint.path = e.path;
        endpoint.attributes = e.attributes;
        endpoint
    }

    /// Turns what the policy asked into actions.
    fn drain(&mut self, out: &mut Vec<Action>) {
        if let Some(own) = self.out.own_endpoints.take() {
            let addresses = |list: &[ResolvedEndpoint]| -> Vec<Vec<SocketAddr>> {
                list.iter().map(|e| e.addresses.clone()).collect()
            };
            if addresses(&own) != addresses(&self.own) {
                self.own = own;
                self.own_changed = true;
            }
        }
        for id in self.out.connect.drain(..) {
            if self.subchannels.contains_key(&id) {
                out.push(Action::ConnectSubchannel { id });
            } // coverage: unreachable (a connected id is always in the map)
        }
        for id in self.out.cancel.drain(..) {
            if self.subchannels.contains_key(&id) {
                out.push(Action::StopConnecting { id });
            } // coverage: unreachable (a policy names only the endpoints it was given)
        }
        if std::mem::take(&mut self.out.request_resolution) {
            out.push(Action::RequestResolution);
        }
        if let Some(update) = self.out.state.take() {
            // The same idle or connecting picker wakes nobody.
            let same = Rc::ptr_eq(&update.picker, &self.picker);
            self.state = update.state;
            self.picker = update.picker;
            if !same {
                out.push(Action::Publish);
            }
        }
    }
}

impl std::fmt::Debug for ChannelOwner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ChannelOwner")
            .field("policy", &self.kind)
            .field("subchannels", &self.subchannels.len())
            .field("state", &self.state)
            .field("active", &self.active)
            .finish()
    }
}

/// An immutable picture of what calls may do, published by the channel's
/// owner: the policy's state and picker, and a handle (`H`) to each
/// subchannel's connections.
pub(crate) struct Snapshot<H> {
    state: SubchannelState,
    picker: Rc<dyn EndpointPicker>,
    handles: BTreeMap<SubchannelId, H>,
    /// What a custom picker chooses among, and their ids.
    ready: Box<[H]>,
    ready_ids: Box<[SubchannelId]>,
    config_selector: Option<Rc<dyn ConfigSelector>>,
    service_config: Option<Rc<ServiceConfig>>,
    resolved: bool,
    /// The channel was shut down: every call fails, even one that waits
    /// for ready.
    shut: bool,
}

impl<H> std::fmt::Debug for Snapshot<H> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Snapshot")
            .field("state", &self.state)
            .field("subchannels", &self.handles.len())
            .finish_non_exhaustive()
    }
}

/// A custom picker over the ready handles: returns an index, which wraps.
pub(crate) type Choose<'a, H> = &'a dyn Fn(&[H]) -> usize;

/// The outcome of a pick.
#[derive(Debug)]
pub(crate) enum Pick<'a, H> {
    /// Go on this subchannel, and finish the tracker when the call ends.
    Go {
        id: SubchannelId,
        handle: &'a H,
        tracker: CallTracker,
        /// Metadata the picker adds to the call.
        metadata: Option<MetadataMap>,
        /// The `:authority` the picker gives the call.
        authority: Option<Authority>,
        /// The optional labels the picker named for the call.
        labels: OptionalLabels,
    },
    /// Wait for the next snapshot. With `exit_idle`, first tell the owner
    /// ([`Event::ExitIdle`]); with `connect`, ask it to connect that
    /// subchannel ([`Event::Connect`]).
    Queue {
        exit_idle: bool,
        connect: Option<SubchannelId>,
    },
    /// Fail the call.
    Fail(Status),
}

impl<H> Snapshot<H> {
    /// Idle: the first call wakes the owner.
    pub(crate) fn idle() -> Self {
        Snapshot {
            state: SubchannelState::Idle,
            picker: fixed_picker(&SubchannelState::Idle),
            handles: BTreeMap::new(),
            ready: Box::new([]),
            ready_ids: Box::new([]),
            config_selector: None,
            service_config: None,
            resolved: false,
            shut: false,
        }
    }

    /// Shut down: every call fails.
    pub(crate) fn shutdown() -> Self {
        Snapshot {
            shut: true,
            ..Self::idle()
        }
    }

    pub(crate) fn new(
        view: View<'_>,
        handles: BTreeMap<SubchannelId, H>,
        ready_ids: Box<[SubchannelId]>,
        ready: Box<[H]>,
    ) -> Self {
        debug_assert_eq!(ready_ids.len(), ready.len());
        Snapshot {
            state: view.state.clone(),
            picker: view.picker.clone(),
            handles,
            ready,
            ready_ids,
            config_selector: view.config_selector.cloned(),
            service_config: view.service_config.cloned(),
            resolved: view.resolved,
            shut: view.shut,
        }
    }

    /// Picks for `call`. With `custom`, a ready channel lets it choose
    /// among the ready subchannels (never empty; the index wraps around).
    pub(crate) fn pick(
        &self,
        call: &PickArgs<'_>,
        wait_for_ready: bool,
        custom: Option<Choose<'_, H>>,
    ) -> Pick<'_, H> {
        if self.shut {
            return Pick::Fail(shut_down());
        }
        // `grpc.client.pick`: under compio-sim a fault rule can fail the pick,
        // as a picker that fails it: a wait-for-ready call queues for the
        // next picker instead.
        #[cfg(compio_sim)]
        if let Some(crate::rt::sim::fault::Fault::Status(status)) =
            crate::rt::sim::fault::hit(crate::rt::sim::fault::Site::ClientPick, Some(call.path))
        {
            return match wait_for_ready {
                true => Pick::Queue {
                    exit_idle: false,
                    connect: None,
                },
                false => Pick::Fail(status),
            };
        }
        if let Some(choose) = custom
            && self.state.is_ready()
            && !self.ready.is_empty()
        {
            let i = choose(&self.ready) % self.ready.len();
            return Pick::Go {
                id: self.ready_ids[i],
                handle: &self.ready[i],
                tracker: CallTracker::default(),
                metadata: None,
                authority: None,
                labels: OptionalLabels::default(),
            };
        }
        let queue = |exit_idle, connect| Pick::Queue { exit_idle, connect };
        match self.picker.pick(call) {
            PickResult::Ready(mut picked) => match self.handles.get(&picked.endpoint) {
                Some(handle) => Pick::Go {
                    id: picked.endpoint,
                    handle,
                    metadata: picked.take_metadata(),
                    authority: picked.take_authority(),
                    labels: picked.take_labels(),
                    tracker: picked.tracker,
                },
                // Gone since: the owner publishes again.
                None => queue(false, None),
            },
            PickResult::Queue => queue(false, None),
            PickResult::Connect(id) => queue(false, Some(id)),
            PickResult::ExitIdle => queue(true, None),
            PickResult::Fail(_) if wait_for_ready => queue(false, None),
            PickResult::Fail(status) | PickResult::Drop(status) => Pick::Fail(status),
        }
    }

    pub(crate) fn is_ready(&self) -> bool {
        self.state.is_ready()
    }

    /// The channel's connectivity state, as this snapshot shows it.
    pub(crate) fn connectivity(&self) -> ConnectivityState {
        if self.shut {
            return ConnectivityState::Shutdown;
        }
        match &self.state {
            SubchannelState::Idle => ConnectivityState::Idle,
            SubchannelState::Connecting => ConnectivityState::Connecting,
            SubchannelState::Ready => ConnectivityState::Ready,
            SubchannelState::TransientFailure(_) => ConnectivityState::TransientFailure,
        }
    }

    /// Whether the channel has had a resolver result.
    pub(crate) fn is_resolved(&self) -> bool {
        self.resolved
    }

    /// The resolver's config selector, for the call path to consult.
    pub(crate) fn config_selector(&self) -> Option<&Rc<dyn ConfigSelector>> {
        self.config_selector.as_ref()
    }

    /// The resolver's service config; `None` leaves the channel's own.
    pub(crate) fn service_config(&self) -> Option<&Rc<ServiceConfig>> {
        self.service_config.as_ref()
    }
}

/// What a call on a shut-down channel ends with.
pub(crate) fn shut_down() -> Status {
    Status::cancelled("grpc: the client connection is closing")
}

/// The board calls read the channel's snapshot from.
pub(crate) type Board<H> = Watch<Snapshot<H>>;

/// A value one owner publishes and others read: the channel's snapshot, or
/// a subchannel's connections. Only the owner's driver publishes; readers
/// clone the current `Rc` and hold no borrow.
pub(crate) struct Watch<T> {
    current: RefCell<Rc<T>>,
    version: Cell<u64>,
    waiters: RefCell<Vec<Waker>>,
}

impl<T> Watch<T> {
    pub(crate) fn new(initial: T) -> Self {
        Watch {
            current: RefCell::new(Rc::new(initial)),
            version: Cell::new(0),
            waiters: RefCell::new(Vec::new()),
        }
    }

    /// The latest value and its version.
    pub(crate) fn current(&self) -> (Rc<T>, u64) {
        (self.current.borrow().clone(), self.version.get())
    }

    /// Replaces the value and wakes everyone waiting for a change.
    pub(crate) fn publish(&self, value: T) {
        let old = self.current.replace(Rc::new(value));
        self.version.set(self.version.get() + 1);
        // Wake outside any borrow; the old value may hold the last
        // reference to something with a destructor.
        let waiters = self.waiters.take();
        drop(old);
        for waker in waiters {
            waker.wake();
        }
    }

    /// Ready once a value newer than `version` is published.
    pub(crate) fn poll_changed(&self, cx: &mut Context<'_>, version: u64) -> Poll<()> {
        if self.version.get() != version {
            return Poll::Ready(());
        }
        let mut waiters = self.waiters.borrow_mut();
        if !waiters.iter().any(|w| w.will_wake(cx.waker())) {
            waiters.push(cx.waker().clone());
        }
        Poll::Pending
    }

    /// Waits until a value newer than `version` is published.
    pub(crate) async fn changed(&self, version: u64) {
        poll_fn(|cx| self.poll_changed(cx, version)).await
    }
}

/// Whether `a` and `b` are the same value, or both absent.
fn same<T: ?Sized>(a: &Option<Rc<T>>, b: &Option<Rc<T>>) -> bool {
    match (a, b) {
        (Some(a), Some(b)) => Rc::ptr_eq(a, b),
        (None, None) => true,
        _ => false,
    }
}

#[cfg(test)]
mod tests;
