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
use crate::client::__internal::{EndpointLabels, LOCALITY_LABEL, Locality, locality_label};
use crate::client::__internal::{ResolvedEndpoint, ResolverUpdate};
use crate::client::balance::policies::OptionalLabels;
use crate::client::balance::policies::Registry;
use crate::client::balance::policies::{
    Attributes, BuildContext, CallTracker, EndpointPicker, EndpointState, GracefulSwitch, LbConfig,
    LoadBalancer, LoadReport, Output, OwnEndpoints, PickArgs, PickResult, PolicyWaker, Rng,
    SubchannelState, Update, fixed_picker,
};
use crate::client::balance::{GivenEndpoint, Policy, SubchannelId, Target};
use crate::client::config_selector::ConfigSelector;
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
// Actions live only between an event and the driver draining them, so
// their size doesn't matter; boxing `CreateSubchannel` would cost an
// allocation per subchannel for nothing.
#[allow(clippy::large_enum_variant)]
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

fn dial_security(attributes: &crate::client::__internal::Attributes) -> Option<DialSecurity> {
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

mod board;
mod handling;

pub(crate) use self::board::*;

#[cfg(test)]
mod tests;
