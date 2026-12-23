//! The channel's driver and its call path.
//!
//! The driver is a task that runs the channel's state machine
//! (`owner::channel`): it starts the resolver, runs a subchannel driver per
//! address, and publishes the picker snapshot. Calls read that snapshot
//! and pick a connection without awaiting anyone; only a snapshot that says
//! to queue makes them wait for the next one.

use crate::util::later;
use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::fmt;
use std::future::{Future, poll_fn};
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::Poll;
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::uri::{Authority, PathAndQuery, Scheme};
use http::{HeaderMap, HeaderValue, Method, Request, Uri, header};

use super::attempts::Policy as AttemptPolicy;
use super::balance::policies::OptionalLabels;
use super::balance::policies::Registry;
use super::balance::policies::{
    CallEnd, CallTracker, LoadReport, PickArgs, RequestHash, SubchannelState, orca,
};
use super::balance::{Backend, PickInfo, Picker, Policy, SubchannelId, Target};
use super::call::{
    CallOptions, ClientStream, HeadersHook, Reopen, RetryOptions, deadline_exceeded,
};
use super::config_selector::{ConfigSelector, FilterRequest, RouteFilterCall, start_filters};
use super::endpoint::Endpoint;
use super::idle::{ActiveCall, Activity, IdleAction, IdleTimer};
use super::limit::CallLimits;
use super::owner::channel::{
    Action, Board, ChannelOwner, Event, Pick, Snapshot, View, Watch, shut_down,
};
use super::owner::queue::Queue;
use super::redirect::RedirectedCall;
use super::replay::{BufferPool, DEFAULT_PER_CALL_LIMIT, DEFAULT_PER_CHANNEL_LIMIT, ReplayBuffer};
use super::resolver::{NameResolver, ResolverUpdate};
use super::service_config::{RetryThrottler, RetryThrottling, ServiceConfig};
use super::subchannel::{
    self, Command as SubCommand, PickConn, Report, SubchannelHandle, SubchannelMetrics,
};
use super::transport::{CallStream, ClientTransport, Labeled, OpenFuture};
use crate::channelz::{CallCounters, ChannelNode, Severity, SocketCounters};
use crate::connectivity::ConnectivityState;
use crate::credentials::{Binding, PerCallCredentials};
use crate::metadata::MetadataMap;
use crate::request::{CallAuthority, CancellationHandle, Idempotent};
use crate::service::Propagator;
use crate::transport::header_limits::HeaderLimits;
use crate::{Code, Request as GrpcRequest, Status, rt};

/// What others ask the channel's driver to do.
enum Command {
    /// A call is waiting, and the snapshot says the channel is idle.
    ExitIdle,
    Resolved(Result<ResolverUpdate, Status>),
    /// A pick asked to connect this subchannel.
    Connect(SubchannelId),
    /// A call on this subchannel ended with an ORCA load report.
    LoadReport(SubchannelId, LoadReport),
    Close,
    Shutdown,
}

/// A timer armed for a deadline.
type Sleep = Pin<Box<dyn Future<Output = ()>>>;

/// A pick's outcome for one call: the subchannel and connection it goes
/// on, and the tracker to finish when it ends.
struct Chosen {
    subchannel: Rc<SubchannelHandle>,
    transport: Rc<dyn ClientTransport>,
    id: SubchannelId,
    tracker: CallTracker,
    /// The connection's channelz counters, when the channel reports.
    socket: Option<Rc<SocketCounters>>,
    /// Metadata the picker adds to the call.
    metadata: Option<MetadataMap>,
    /// The `:authority` the picker gives the call.
    authority: Option<Authority>,
    /// The optional labels the picker named for the call (gRFC A66).
    labels: OptionalLabels,
}

type ResolverTask =
    Box<dyn FnOnce(Rc<Queue<Command>>, Rc<Queue<()>>) -> Pin<Box<dyn Future<Output = ()>>>>;

/// What every clone of a channel shares: the snapshot calls read, the
/// driver's command queue, and the driver itself once started.
pub(crate) struct ChannelShared {
    source: Rc<Source>,
    policy: Policy,
    /// A custom picker, choosing among the ready subchannels.
    custom: Option<Rc<dyn Picker>>,
    board: Rc<Board<Backend>>,
    commands: Rc<Queue<Command>>,
    /// The driver: started by the first call, and dropped (stopping it, and
    /// every subchannel) with the last clone of the channel.
    driver: RefCell<Option<rt::JoinHandle<()>>>,
    /// The resolver, until the driver takes it.
    resolver: RefCell<Option<ResolverTask>>,
    /// The policies service configs from the resolver can name.
    registry: Rc<Registry>,
    default_timeout: Option<Duration>,
    /// The endpoint's concurrency and rate limits on the channel's calls.
    limits: CallLimits,
    /// The calls in progress, for idleness.
    activity: Rc<Activity>,
    /// Chooses each call's config: the service config, unless a resolver
    /// or the application set another selector. Read, never borrowed
    /// across an await.
    selector: RefCell<Rc<dyn ConfigSelector>>,
    /// The service config's retry throttling, shared by the channel's calls.
    throttle: Rc<Cell<Option<RetryThrottler>>>,
    /// The retry throttling of the channel's own service config.
    default_throttling: Option<RetryThrottling>,
    /// The resolver's service config the throttle last followed; `None`:
    /// the channel's own.
    throttling_from: RefCell<Option<Rc<ServiceConfig>>>,
    /// What all of the channel's calls keep for replay.
    buffers: BufferPool,
    per_call_buffer: usize,
    /// How much response metadata its calls take.
    header_limits: HeaderLimits,
    /// Writes each attempt's trace context into its headers.
    propagator: Option<Propagator>,
    /// The channel in channelz, once started, when its endpoint reports to
    /// channelz.
    channelz: RefCell<Option<Rc<ChannelNode>>>,
    /// How many times `close` ran: a call queued for a pick when it runs
    /// ends CANCELLED. Written only by `close`.
    closes: Cell<u64>,
    /// `shutdown` ran: every call ends CANCELLED, for good.
    shut: Cell<bool>,
    /// Where its calls follow redirects, when they do (a slot-aware
    /// channel's connections).
    follow: RefCell<Option<std::rc::Weak<dyn super::redirect::Follow>>>,
}

impl ChannelShared {
    fn new(
        source: Source,
        policy: Policy,
        resolver: Option<ResolverTask>,
        registry: Rc<Registry>,
    ) -> Rc<Self> {
        let default_timeout = source.defaults().and_then(Endpoint::timeout_value);
        let limits = source
            .defaults()
            .map(Endpoint::call_limits)
            .unwrap_or_default();
        let config = source
            .defaults()
            .and_then(Endpoint::service_config_value)
            .cloned()
            .unwrap_or_default();
        let default_throttling = config.retry_throttling().copied();
        let throttle = default_throttling.map(RetryThrottler::new);
        let header_limits = source
            .defaults()
            .map(Endpoint::header_limits)
            .unwrap_or_default();
        let propagator = source
            .defaults()
            .and_then(Endpoint::trace_propagator_value)
            .cloned();
        let (per_call_buffer, channel_buffer) = source.defaults().map_or(
            (DEFAULT_PER_CALL_LIMIT, DEFAULT_PER_CHANNEL_LIMIT),
            Endpoint::buffer_limits,
        );
        Rc::new(ChannelShared {
            source: Rc::new(source),
            custom: policy.config().1,
            policy,
            board: Rc::new(Watch::new(Snapshot::idle())),
            commands: Rc::new(Queue::default()),
            driver: RefCell::new(None),
            resolver: RefCell::new(resolver),
            registry,
            default_timeout,
            limits,
            activity: Activity::new(),
            selector: RefCell::new(Rc::new(config)),
            throttle: Rc::new(Cell::new(throttle)),
            default_throttling,
            throttling_from: RefCell::new(None),
            buffers: BufferPool::new(channel_buffer),
            per_call_buffer,
            header_limits,
            propagator,
            channelz: RefCell::new(None),
            closes: Cell::new(0),
            shut: Cell::new(false),
            follow: RefCell::new(None),
        })
    }

    pub(crate) fn from_list(endpoints: Vec<Endpoint>, policy: Policy) -> Rc<Self> {
        Self::new(
            Source::List(endpoints),
            policy,
            None,
            Rc::new(Registry::default()),
        )
    }

    pub(crate) fn from_resolver<R: NameResolver>(
        template: Endpoint,
        resolver: R,
        policy: Policy,
        registry: Rc<Registry>,
    ) -> Rc<Self> {
        let task: ResolverTask = Box::new(move |commands, resolve_now| {
            Box::pin(resolve(resolver, commands, resolve_now))
        });
        Self::new(
            Source::Resolver(Box::new(template)),
            policy,
            Some(task),
            registry,
        )
    }

    /// A channel to the endpoints `resolver` gives, each with its own
    /// settings ([`Source::Given`]), balanced by round_robin.
    pub(crate) fn from_given(resolver: impl NameResolver) -> Rc<Self> {
        let task: ResolverTask = Box::new(move |commands, resolve_now| {
            Box::pin(resolve(resolver, commands, resolve_now))
        });
        Self::new(
            Source::Given,
            Policy::RoundRobin,
            Some(task),
            Rc::new(Registry::default()),
        )
    }

    /// Opens a call on a connection the picker chooses, as the call's
    /// [`CallConfig`](super::CallConfig) from the channel's selector says.
    /// When a call with request `metadata` must end, by its own timeout
    /// and the endpoint's default.
    /// The concurrency and rate limits on the channel's calls.
    pub(crate) fn limits(&self) -> &CallLimits {
        &self.limits
    }

    /// `parent` is the deadline propagated from a server call, if any.
    pub(crate) fn deadline_of(
        &self,
        metadata: &MetadataMap,
        parent: Option<Instant>,
    ) -> Option<Instant> {
        deadline_of(metadata, self.default_timeout, parent)
    }

    /// Opens a call: its stream on a picked connection, or why it failed.
    pub(crate) async fn call(
        self: &Rc<Self>,
        path: &str,
        request: GrpcRequest<()>,
        max_response_size: usize,
        credentials: Option<&Binding>,
    ) -> Result<ClientStream, Status> {
        self.call_or_hand_back(path, request, max_response_size, HandBack::No, credentials)
            .await
            .map_err(|unsent| unsent.status)
    }

    /// As [`call`](Self::call). With [`HandBack::Yes`], a call that fails
    /// before its stream opened (nothing of it was sent) hands its request
    /// back as it came, so that another channel can send it, with no copy
    /// of the request kept on the way for that.
    #[allow(
        clippy::let_and_return,
        reason = "compio-sim builds mark the failure in between"
    )]
    pub(crate) async fn call_or_hand_back(
        self: &Rc<Self>,
        path: &str,
        request: GrpcRequest<()>,
        max_response_size: usize,
        hand_back: HandBack,
        credentials: Option<&Binding>,
    ) -> Result<ClientStream, Unsent> {
        let opened = self
            .open_call(path, request, max_response_size, hand_back, credentials)
            .await;
        // Every failure here comes before any request went out: compio-sim's
        // histories (`rt::sim::history`) know the call never reached a server.
        #[cfg(compio_sim)]
        let opened = opened.map_err(|mut unsent| {
            unsent.status = unsent.status.unsent();
            unsent
        });
        opened
    }

    /// Replaces the selector that configures each new call.
    pub(crate) fn set_config_selector(&self, selector: Rc<dyn ConfigSelector>) {
        *self.selector.borrow_mut() = selector;
    }

    /// Connects now if no connection is ready.
    pub(crate) async fn ready(&self) -> Result<(), Status> {
        self.pick(None, false).await.map(drop)
    }

    /// Whether a connection is ready.
    pub(crate) fn is_connected(&self) -> bool {
        self.board.current().0.is_ready()
    }

    /// The connectivity state of the latest snapshot. With `try_to_connect`,
    /// an idle channel is asked to connect, as a call would.
    pub(crate) fn state(&self, try_to_connect: bool) -> ConnectivityState {
        let state = self.board.current().0.connectivity();
        if try_to_connect && state == ConnectivityState::Idle {
            self.start();
            self.commands.push(Command::ExitIdle);
        }
        state
    }

    /// Waits for a snapshot whose state isn't `from`.
    pub(crate) async fn wait_for_state_change(&self, from: ConnectivityState) -> ConnectivityState {
        loop {
            let (snapshot, version) = self.board.current();
            let state = snapshot.connectivity();
            if state != from {
                return state;
            }
            // A snapshot with the same state (other ready connections, or
            // another failure) is no change.
            self.board.changed(version).await;
        }
    }

    /// Closes every connection and starts over on the next call. The
    /// resolver keeps running.
    pub(crate) fn close(&self) {
        if self.driver.borrow().is_none() || self.shut.get() {
            return;
        }
        self.closes.set(self.closes.get() + 1);
        self.commands.push(Command::Close);
        // So that a call made right after this doesn't pick a connection
        // that is about to close: the driver publishes the same once it has
        // closed them.
        self.board.publish(Snapshot::idle());
    }

    /// What a call waiting since `closes` ends with, if the channel was
    /// shut down or closed since.
    fn ended_since(&self, closes: u64) -> Option<Status> {
        if self.shut.get() {
            return Some(shut_down());
        }
        (self.closes.get() != closes).then(|| Status::cancelled("the channel was closed"))
    }

    /// Shuts the channel down for good: closes every connection, failing
    /// their calls, stops the resolver, and fails every later call, all
    /// with CANCELLED. Its state is SHUTDOWN from now on.
    pub(crate) fn shutdown(&self) {
        if self.shut.replace(true) {
            return;
        }
        if self.driver.borrow().is_some() {
            self.commands.push(Command::Shutdown);
        }
        // Calls waiting for a pick or the resolver wake to this, and fail.
        self.board.publish(Snapshot::shutdown());
    }
}

impl fmt::Debug for ChannelShared {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut d = f.debug_struct("Channel");
        match &*self.source {
            Source::List(endpoints) if endpoints.len() == 1 => d.field("uri", endpoints[0].uri()),
            Source::List(endpoints) => d.field(
                "endpoints",
                &endpoints.iter().map(Endpoint::uri).collect::<Vec<_>>(),
            ),
            Source::Resolver(template) => d.field("template", template.uri()),
            Source::Given => d.field("endpoints", &"balance_channel"),
        };
        d.field("policy", &self.policy)
            .field("connected", &self.is_connected())
            .finish()
    }
}

/// Whether a call that fails before any of it was sent hands its request
/// back ([`ChannelShared::call_or_hand_back`]).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum HandBack {
    No,
    Yes,
}

/// A call that failed before any of it was sent.
pub(crate) struct Unsent {
    pub(crate) status: Status,
    /// The call's request as it came, when it was asked back and not lost
    /// on the way.
    pub(crate) request: Option<GrpcRequest<()>>,
    /// Whether `request` carries the channel's call credentials already.
    pub(crate) credentialed: bool,
}

impl Unsent {
    pub(crate) fn new(status: Status, request: Option<GrpcRequest<()>>) -> Self {
        Unsent {
            status,
            request,
            credentialed: false,
        }
    }
}

mod driver;
#[cfg(feature = "server")]
mod forward;
mod open;
mod pick;
mod redirect;
mod request;
mod tally;

use self::driver::*;
#[cfg(feature = "server")]
pub(crate) use self::forward::Forwarded;
use self::pick::*;
pub(crate) use self::redirect::NoWaitForReady;
use self::redirect::*;
pub(super) use self::request::*;
use self::tally::*;

#[cfg(test)]
mod tests;
