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

/// Where the addresses come from.
enum Source {
    /// `Channel::balance_list` (or a channel to one endpoint): these
    /// endpoints.
    List(Vec<Endpoint>),
    /// A resolver, whose addresses are dialed with the settings and
    /// authority of this template.
    Resolver(Box<Endpoint>),
}

impl Source {
    fn endpoint_of(&self, target: &Target) -> (Endpoint, Rc<[SocketAddr]>) {
        match (self, target) {
            (Source::List(endpoints), Target::Endpoint(i)) => (endpoints[*i].clone(), Rc::new([])),
            (Source::Resolver(template), Target::Addresses(addresses)) => {
                (Endpoint::clone(template), addresses.clone())
            }
            _ => unreachable!("targets match their source"), // coverage: unreachable (targets match their source)
        }
    }

    /// What channelz names the channel's target.
    fn target(&self) -> String {
        match self {
            Source::List(endpoints) => endpoints
                .iter()
                .map(|e| e.uri().to_string())
                .collect::<Vec<_>>()
                .join(","),
            Source::Resolver(template) => template.uri().to_string(),
        }
    }

    /// The endpoint whose settings apply to every call.
    fn defaults(&self) -> Option<&Endpoint> {
        match self {
            Source::List(endpoints) => endpoints.first(),
            Source::Resolver(template) => Some(template),
        }
    }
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

    /// Starts the driver, if not yet.
    fn start(&self) {
        let mut driver = self.driver.borrow_mut();
        if driver.is_some() || self.shut.get() {
            return;
        }
        let node = self
            .source
            .defaults()
            .and_then(Endpoint::channelz_value)
            .map(|channelz| Rc::new(channelz.channel(self.source.target())));
        self.channelz.replace(node.clone());
        let mut owner = match &*self.source {
            Source::List(endpoints) => {
                ChannelOwner::with_endpoints(self.policy.clone(), endpoints.len(), rt::random_u64())
            }
            Source::Resolver(_) => {
                ChannelOwner::new(self.policy.clone(), self.registry.clone(), rt::random_u64())
            }
        };
        if let Some(defaults) = self.source.defaults() {
            let metrics = defaults.metrics_scope(&self.source.target());
            if metrics.is_enabled() {
                owner.set_metrics(metrics);
            }
            let delay = defaults.happy_eyeballs_delay_value();
            if delay != super::owner::happy_eyeballs::CONNECTION_ATTEMPT_DELAY {
                owner.set_attempt_delay(delay);
            }
        }
        *driver = Some(rt::spawn(run(
            owner,
            self.source.clone(),
            self.board.clone(),
            self.commands.clone(),
            self.resolver.take(),
            Idleness {
                activity: self.activity.clone(),
                timeout: self
                    .source
                    .defaults()
                    .and_then(Endpoint::idle_timeout_value),
            },
            node,
        )));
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

    /// [`call_or_hand_back`](Self::call_or_hand_back)'s work: everything up
    /// to the call's open stream.
    async fn open_call(
        self: &Rc<Self>,
        path: &str,
        mut request: GrpcRequest<()>,
        max_response_size: usize,
        hand_back: HandBack,
        credentials: Option<&Binding>,
    ) -> Result<ClientStream, Unsent> {
        let keep = hand_back == HandBack::Yes;
        if self.shut.get() {
            return Err(Unsent::new(shut_down(), keep.then_some(request)));
        }
        let active = self.activity.call_started();
        let authority = request.authority().cloned();
        let propagated = request.propagated().cloned();
        // A child of a server call is cancelled with it; one whose parent
        // already was never starts (as gRPC C++).
        if let Some(parent) = propagated.as_ref().and_then(|p| p.call.as_ref())
            && !parent.adopt(&request.cancellation_handle())
        {
            let cancelled = Status::cancelled("the parent call was cancelled");
            return Err(Unsent::new(cancelled, None));
        }
        let cancel = request.remove_cancellation_handle();
        let parent_deadline = propagated.and_then(|p| p.deadline);
        let asked_to_wait = request.wait_for_ready();
        let (mut metadata, mut extensions, ()) = request.into_parts();
        // The request as it came, to hand back: its parts, with its
        // cancellation handle again.
        let back = |status: Status, parts: Option<(MetadataMap, http::Extensions)>| {
            let request = parts.filter(|_| keep).map(|(metadata, mut extensions)| {
                if let Some(cancel) = &cancel {
                    extensions.insert(cancel.clone());
                } // coverage: unreachable (untested: a call handed back unsent whose request has no cancellation handle (#185))
                GrpcRequest::from_parts(metadata, extensions, ())
            });
            Unsent::new(status, request)
        };
        // A call made before the resolver's first result waits for it, so
        // that the resolver's config selector (xDS routes) configures it
        // (gRFC A31).
        if matches!(*self.source, Source::Resolver(_)) && !self.board.current().0.is_resolved() {
            self.start();
            // Waking the channel starts its resolver.
            self.commands.push(Command::ExitIdle);
            let deadline = deadline_of(&metadata, self.default_timeout, parent_deadline);
            let closes = self.closes.get();
            let resolved = async {
                loop {
                    // `close` and `shutdown` end the calls waiting here.
                    if let Some(ended) = self.ended_since(closes) {
                        return Err(ended);
                    }
                    let (snapshot, version) = self.board.current();
                    if snapshot.is_resolved() {
                        return Ok(());
                    }
                    self.board.changed(version).await;
                }
            };
            if let Err(status) = bounded(deadline, cancel.as_ref(), resolved).await {
                return Err(back(status, Some((metadata, extensions))));
            }
        }
        let selector = self.config_selector();
        let config = match selector.select(path, &metadata) {
            Ok(config) => config,
            Err(status) => return Err(back(status, Some((metadata, extensions)))),
        };
        // Started first, so the channel is in channelz to count this call.
        self.start();
        let mut tally = CallTally::start(self.channelz.borrow().as_deref());
        // The earliest of the call's own timeout, the endpoint's and the
        // config's wins.
        let default_timeout = match (self.default_timeout, config.timeout) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        let deadline = deadline_of(&metadata, default_timeout, parent_deadline);
        // A connection steered to one core never waits for ready, whatever
        // the call or its config ask: its caller sends the call on the
        // ordinary connection instead.
        let steered = self
            .source
            .defaults()
            .is_some_and(|e| e.steering().is_some());
        let wait_for_ready = !steered && (asked_to_wait || config.wait_for_ready == Some(true));
        let max_response = config
            .max_response_message_bytes
            .map_or(max_response_size, |max| max.min(max_response_size));
        // What the config adds to the request (extensions for the picker,
        // filters that change its metadata) can't be taken out again: a
        // call that hands its request back keeps a copy first, but only
        // then, which a plain endpoint's config never does.
        let changes = !config.extensions.is_empty()
            || config.request_hash.is_some()
            || !config.filters.is_empty();
        let mut original = (keep && changes).then(|| (metadata.clone(), extensions.clone()));
        // What the config gives the picker joins the request's own
        // extensions, where pickers read it.
        extensions.extend(config.extensions.clone());
        if let Some(hash) = config.request_hash {
            extensions.insert(RequestHash(hash));
        }
        let policy = match (&config.retry_policy, &config.hedging_policy) {
            (Some(retry), _) => AttemptPolicy::Retry(retry.clone()),
            (None, Some(hedging)) => AttemptPolicy::Hedging(hedging.clone()),
            (None, None) => AttemptPolicy::Single,
        };

        let filters = if config.filters.is_empty() {
            None
        } else {
            let (calls, start) = start_filters(
                &config.filters,
                &mut FilterRequest::new(path, &mut metadata, &mut extensions),
            );
            let filters = Filters(Rc::new(RefCell::new(calls)));
            let delay = start.delay();
            let waited = if delay.is_zero() {
                Ok(())
            } else {
                let sleep = async {
                    rt::sleep(delay).await;
                    Ok(())
                };
                bounded(deadline, cancel.as_ref(), sleep).await
            };
            let started = waited
                .and(start.into_outcome())
                .and_then(|()| filters.request_headers(&mut metadata));
            if let Err(status) = started {
                filters.end(&status);
                return Err(back(status, original.take()));
            }
            Some(filters)
        };

        // compio-sim's RPC faults (`rt::sim::fault`): the call fails before it
        // reaches any server, or waits first, within its deadline.
        #[cfg(compio_sim)]
        if let Some(act) = crate::rt::sim::fault::client_call(path) {
            use crate::rt::sim::fault::Act;
            // The site takes no other fault.
            let mut injected = Ok(());
            if let Act::Wait(delay) = act {
                let wait = async move {
                    match delay {
                        Some(delay) => rt::sleep(delay).await,
                        None => std::future::pending().await,
                    }
                    Ok(())
                };
                injected = bounded(deadline, cancel.as_ref(), wait).await;
            }
            if let Act::Fail(status) = act {
                injected = Err(status);
            }
            if let Err(status) = injected {
                if let Some(filters) = &filters {
                    filters.end(&status);
                }
                let parts = original.take().unwrap_or((metadata, extensions));
                return Err(back(status, Some(parts)));
            }
        }

        // The call's own credentials, set by the caller or by a filter just
        // now, are asked after the channel's (as gRPC C++). They add
        // nothing if they fail, and stay with a request handed back, to be
        // asked again where it is sent; once they applied, they are gone.
        if let Some(per_call) = extensions.get::<PerCallCredentials>().cloned() {
            let authority = authority.as_ref().map(http::uri::Authority::as_str);
            let applied = match credentials {
                Some(binding) => {
                    let apply = binding.apply_per_call(&per_call, path, authority, &mut metadata);
                    bounded(deadline, cancel.as_ref(), apply).await
                }
                None => Err(Status::unavailable("the channel has no endpoint")),
            };
            if let Err(status) = applied {
                if let Some(filters) = &filters {
                    filters.end(&status);
                }
                let parts = original.take().unwrap_or((metadata, extensions));
                return Err(back(status, Some(parts)));
            }
            extensions.remove::<PerCallCredentials>();
        }

        let target = PickTarget {
            path,
            extensions: &extensions,
            wait_for_ready,
        };
        let opened = self
            .open(
                &target,
                metadata,
                deadline,
                cancel.as_ref(),
                &mut tally,
                keep,
            )
            .await;
        let (stream, uri, headers, chosen) = match opened {
            Ok(opened) => opened,
            Err((status, metadata)) => {
                if let Some(filters) = &filters {
                    filters.end(&status);
                }
                let parts = match original.take() {
                    Some(original) => Some(original),
                    None => metadata.map(|metadata| (metadata, extensions)),
                };
                return Err(back(status, parts));
            }
        };
        let socket = tally.socket.clone();
        let reopen = Rc::new(Retry {
            channel: self.clone(),
            path: path.into(),
            wait_for_ready,
            extensions,
            filters: filters.clone(),
            deadline,
        });
        let on_headers = filters.clone().map(|filters| -> HeadersHook {
            Box::new(move |headers: &mut MetadataMap| filters.response_headers(headers))
        });
        let stream = ClientStream::new(
            stream,
            CallOptions {
                deadline,
                max_message_len: max_response,
                cancel,
                retry: Some(RetryOptions {
                    reopen,
                    uri,
                    headers,
                    policy,
                    buffer: ReplayBuffer::new(self.per_call_buffer, self.buffers.clone()),
                    throttle: self.throttle.clone(),
                }),
                max_request_len: config.max_request_message_bytes,
                on_headers,
                socket,
                header_limits: self.header_limits,
            },
        );
        #[cfg(compio_sim)]
        stream.inject_faults(crate::rt::sim::fault::client_messages(path));
        // compio-sim's timing records (`rt::sim::timing`), while one is taken.
        #[cfg(compio_sim)]
        if let Some(timing) = crate::rt::sim::timing::call(path, deadline) {
            stream.inject_timing(timing.clone());
            stream.on_end(move |status| timing.call_ended(status));
        }
        if let Some(filters) = filters {
            stream.on_end(move |status| filters.end(status));
        }
        if tally.channel.is_some() {
            stream.on_end(move |status| tally.end(status.code() == Code::Ok));
        }
        // The call's outcome goes to the policy's counters, and a load
        // report in its trailers to the policy.
        let (id, tracker) = (chosen.id, chosen.tracker);
        let commands = self.commands.clone();
        stream.on_end_with_head(move |status, trailers, received| {
            tracker.finish_with(CallEnd::sent(status.code() == Code::Ok, received));
            if let Some(report) = trailers.and_then(orca::from_trailers) {
                commands.push(Command::LoadReport(id, report));
            }
        });
        // The call counts as activity until it ends.
        stream.on_end(move |_| drop::<ActiveCall>(active));
        Ok(stream)
    }

    /// Picks a connection for `target` and opens the call's stream on it,
    /// trying once more on another if the first is going away.
    ///
    /// A failure gives back the call's `metadata` as it came when `keep`
    /// asks for it (and it wasn't lost on the way): nothing was sent.
    async fn open(
        &self,
        target: &PickTarget<'_>,
        metadata: MetadataMap,
        deadline: Option<Instant>,
        cancel: Option<&CancellationHandle>,
        tally: &mut CallTally,
        keep: bool,
    ) -> Result<(Box<dyn CallStream>, Uri, HeaderMap, Chosen), (Status, Option<MetadataMap>)> {
        // A call that is already late wakes no idle channel.
        if deadline.is_some_and(|deadline| deadline <= rt::now()) {
            return Err((deadline_exceeded(), Some(metadata)));
        }
        let work = async {
            let info = target.info(&metadata);
            self.pick(Some(&info), target.wait_for_ready).await
        };
        let mut chosen = match bounded(deadline, cancel, work).await {
            Ok(chosen) => chosen,
            Err(status) => return Err((status, Some(metadata))),
        };
        tally.picked(&chosen.subchannel, chosen.socket.clone());
        // From here the metadata goes into the request's head. What a call
        // that may hand it back needs to take it out again: the metadata as
        // it came, if the pick changes it (rare); else its own user agent,
        // which the head's replaces.
        let (mut unchanged, mut agent) = match (keep, &chosen.metadata) {
            (false, _) => (None, Vec::new()),
            (true, Some(_)) => (Some(metadata.clone()), Vec::new()),
            (true, None) => {
                let agent = metadata.as_ref().get_all(header::USER_AGENT);
                (None, agent.iter().cloned().collect())
            }
        };
        let metadata = match chosen.metadata.take() {
            Some(added) => with_pick_metadata(metadata, added),
            None => metadata,
        };
        let authority = target.authority();
        let (uri, headers) = head_of(
            &chosen.subchannel.endpoint,
            target.path,
            authority,
            metadata,
        )
        .map_err(|status| (status, None))?; // coverage: unreachable (`head_of` fails only on a method path that `check_method_path` already refused)
        let mut failed = |status: Status, headers: HeaderMap| {
            let metadata = match unchanged.take() {
                Some(metadata) => Some(metadata),
                None => keep.then(|| metadata_of_head(headers, std::mem::take(&mut agent))),
            };
            (status, metadata)
        };
        let mut tried = false;
        loop {
            // The URI kept for later attempts is the call's; each attempt
            // may name the authority its own pick gives.
            let attempt = match attempt_uri(&uri, authority, &chosen) {
                Ok(attempt) => attempt,
                Err(status) => return Err(failed(status, headers)),
            };
            let mut head = request_head(attempt, headers.clone());
            // Whether the call may go out in HTTP/3 0-RTT early data.
            if let Some(&idempotent) = target.extensions.get::<Idempotent>() {
                head.extensions_mut().insert(idempotent);
            }
            if let Err(status) = send_time_left(head.headers_mut(), deadline) {
                return Err(failed(status, headers)); // coverage: unreachable (race: the deadline passes between the pick and the stream open)
            }
            inject_trace(self.propagator.as_ref(), head.headers_mut());
            let opened = chosen.transport.clone().open(head);
            match bounded(deadline, cancel, opened).await {
                Ok(stream) => {
                    let stream = Labeled::wrap(stream, std::mem::take(&mut chosen.labels));
                    return Ok((stream, uri, headers, chosen));
                }
                // The server is closing the connection (GOAWAY): the stream
                // never went out, so try once more on another.
                Err(status) if !tried && chosen.transport.is_ended() => {
                    tracing::debug!(%status, "the connection went away; picking again");
                    tried = true;
                    let metadata = MetadataMap::from_headers(headers.clone());
                    let info = target.info(&metadata);
                    let repick = self.pick(Some(&info), target.wait_for_ready);
                    // The first pick's call never happened: its tracker
                    // drops without an outcome.
                    chosen = match bounded(deadline, cancel, repick).await {
                        Ok(chosen) => chosen,
                        Err(status) => return Err(failed(status, headers)),
                    };
                    tally.picked(&chosen.subchannel, chosen.socket.clone());
                }
                Err(status) => {
                    // Picked, but never sent.
                    std::mem::take(&mut chosen.tracker).finish_with(CallEnd::not_sent());
                    return Err(failed(status, headers));
                }
            }
        }
    }

    /// Waits until a subchannel is ready, and picks a connection of it for
    /// `call`. Fails while every address fails, unless `wait_for_ready`.
    async fn pick(
        &self,
        call: Option<&PickInfo<'_>>,
        wait_for_ready: bool,
    ) -> Result<Chosen, Status> {
        self.start();
        let (no_metadata, no_extensions) = (MetadataMap::new(), http::Extensions::new());
        let args = match call {
            Some(call) => PickArgs::new(call.path(), call.metadata(), call.extensions()),
            None => PickArgs::new("", &no_metadata, &no_extensions),
        };
        let custom = match (call, &self.custom) {
            (Some(call), Some(picker)) => Some(move |ready: &[Backend]| picker.pick(call, ready)),
            _ => None,
        };
        let custom = custom.as_ref().map(|f| f as &dyn Fn(&[Backend]) -> usize);
        let closes = self.closes.get();
        // gRFC A72's events, on the attempt's span: the call waited for the
        // resolver, or for a pick.
        let traced = call.is_some();
        let (mut unresolved, mut waited) = (false, false);
        loop {
            // `close` and `shutdown` end the calls waiting here.
            if let Some(ended) = self.ended_since(closes) {
                return Err(ended);
            }
            let (snapshot, version) = self.board.current();
            if !snapshot.is_resolved() {
                unresolved = true;
            } else if unresolved && traced {
                unresolved = false;
                tracing::debug!("Delayed name resolution complete");
            }
            match snapshot.pick(&args, wait_for_ready, custom) {
                Pick::Go {
                    id,
                    handle,
                    tracker,
                    metadata,
                    authority,
                    labels,
                } => {
                    let subchannel = handle.subchannel.clone();
                    let conns = loop {
                        match subchannel.pick() {
                            PickConn::Go(transport, socket) => {
                                if waited && traced {
                                    tracing::debug!("Delayed LB pick complete");
                                }
                                return Ok(Chosen {
                                    subchannel,
                                    transport,
                                    socket,
                                    id,
                                    tracker,
                                    metadata,
                                    authority,
                                    labels,
                                });
                            }
                            // The call stays with the subchannel the picker
                            // chose while it opens another connection, so
                            // the picker isn't asked twice for one call.
                            PickConn::Wait(conns) => {
                                // The board changes too when the channel
                                // closes.
                                waited = true;
                                poll_fn(|cx| {
                                    let board = self.board.poll_changed(cx, version);
                                    let mine = subchannel.conns.poll_changed(cx, conns);
                                    if board.is_ready() || mine.is_ready() {
                                        Poll::Ready(())
                                    } else {
                                        Poll::Pending
                                    }
                                })
                                .await;
                                if let Some(ended) = self.ended_since(closes) {
                                    return Err(ended);
                                }
                            }
                            PickConn::None(conns) => {
                                // Its connections went away since the
                                // snapshot.
                                subchannel.commands.push(SubCommand::Connect);
                                break conns;
                            }
                        }
                    };
                    waited = true;
                    poll_fn(|cx| {
                        let board = self.board.poll_changed(cx, version);
                        let mine = subchannel.conns.poll_changed(cx, conns);
                        if board.is_ready() || mine.is_ready() {
                            Poll::Ready(())
                        } else {
                            Poll::Pending
                        }
                    })
                    .await;
                }
                Pick::Queue { exit_idle, connect } => {
                    waited = true;
                    if exit_idle {
                        self.commands.push(Command::ExitIdle);
                    }
                    if let Some(id) = connect {
                        self.commands.push(Command::Connect(id));
                    }
                    self.board.changed(version).await;
                }
                Pick::Fail(status) => return Err(status),
            }
        }
    }

    /// The selector of a new call, as gRPC C++ chooses it (client_channel.cc,
    /// `UpdateServiceConfigInDataPlaneLocked`): the one the resolver gave,
    /// else the resolver's service config, else the channel's own (its
    /// service config, or one set by the application). The retry throttle
    /// follows the service config in force.
    fn config_selector(&self) -> Rc<dyn ConfigSelector> {
        let (snapshot, _) = self.board.current();
        let resolver_config = snapshot.service_config();
        self.follow_throttling(resolver_config);
        match (snapshot.config_selector(), resolver_config) {
            (Some(selector), _) => Rc::clone(selector),
            (None, Some(config)) => Rc::clone(config) as Rc<dyn ConfigSelector>,
            (None, None) => Rc::clone(&self.selector.borrow()),
        }
    }

    /// Moves the retry throttle to the policy of the service config in
    /// force (`resolver_config`, else the channel's own), when that config
    /// changed since the last call.
    fn follow_throttling(&self, resolver_config: Option<&Rc<ServiceConfig>>) {
        let mut applied = self.throttling_from.borrow_mut();
        let same = match (&*applied, resolver_config) {
            (Some(a), Some(b)) => Rc::ptr_eq(a, b),
            (None, None) => true,
            _ => false,
        };
        if same {
            return;
        }
        let policy = match resolver_config {
            Some(config) => config.retry_throttling().copied(),
            None => self.default_throttling,
        };
        self.throttle
            .set(RetryThrottler::follow(self.throttle.get(), policy));
        *applied = resolver_config.cloned();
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
        };
        d.field("policy", &self.policy)
            .field("connected", &self.is_connected())
            .finish()
    }
}

/// Opens another attempt of a call (a retry, a hedged attempt, or a refused
/// stream again), on a connection picked anew.
struct Retry {
    channel: Rc<ChannelShared>,
    path: Box<str>,
    wait_for_ready: bool,
    /// The call's extensions, which each attempt's pick sees too.
    extensions: http::Extensions,
    filters: Option<Filters>,
    /// The call's deadline, which each attempt's `grpc-timeout` counts
    /// down to.
    deadline: Option<Instant>,
}

impl Reopen for Retry {
    fn reopen(&self, mut head: Request<()>) -> OpenFuture {
        // The filters see each attempt's headers.
        if let Some(filters) = &self.filters {
            let mut metadata = MetadataMap::from_headers(std::mem::take(head.headers_mut()));
            if let Err(status) = filters.request_headers(&mut metadata) {
                return Box::pin(async move { Err(status) });
            }
            *head.headers_mut() = metadata.into_headers();
        }
        let channel = self.channel.clone();
        let path = self.path.clone();
        let wait_for_ready = self.wait_for_ready;
        let extensions = self.extensions.clone();
        let deadline = self.deadline;
        Box::pin(async move {
            let metadata = MetadataMap::from_headers(head.headers().clone());
            let info = PickInfo::new(&path, &metadata, &extensions);
            let mut chosen = channel.pick(Some(&info), wait_for_ready).await?;
            // coverage: unreachable (untested: the tower `Service` path with metadata added by the pick (#185))
            if let Some(added) = chosen.metadata.take() {
                let metadata = MetadataMap::from_headers(std::mem::take(head.headers_mut()));
                *head.headers_mut() = with_pick_metadata(metadata, added).into_headers();
            }
            let authority = extensions.get::<CallAuthority>().map(|a| &a.0);
            // `head` names the call's authority; this attempt may name the
            // one its pick gives.
            *head.uri_mut() = attempt_uri(head.uri(), authority, &chosen)?;
            send_time_left(head.headers_mut(), deadline)?;
            inject_trace(channel.propagator.as_ref(), head.headers_mut());
            let labels = std::mem::take(&mut chosen.labels);
            let stream = chosen.transport.open(head).await?;
            Ok(Labeled::wrap(stream, labels))
        })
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

/// What a call's pick needs besides its metadata.
struct PickTarget<'a> {
    path: &'a str,
    extensions: &'a http::Extensions,
    wait_for_ready: bool,
}

impl PickTarget<'_> {
    /// The authority the call set for itself, if any.
    fn authority(&self) -> Option<&Authority> {
        self.extensions.get::<CallAuthority>().map(|a| &a.0)
    }

    fn info<'a>(&'a self, metadata: &'a MetadataMap) -> PickInfo<'a> {
        PickInfo::new(self.path, metadata, self.extensions)
    }
}

/// The filters of one call, shared by the hooks that run them. Each hook
/// runs to its end before the next can start, so the cell is never
/// borrowed twice.
#[derive(Clone)]
struct Filters(Rc<RefCell<Vec<Box<dyn RouteFilterCall>>>>);

impl Filters {
    /// An attempt's request headers, through each filter in order.
    fn request_headers(&self, headers: &mut MetadataMap) -> Result<(), Status> {
        for filter in self.0.borrow_mut().iter_mut() {
            filter.on_request_headers(headers)?;
        }
        Ok(())
    }

    /// The response headers, through each filter in reverse order.
    fn response_headers(&self, headers: &mut MetadataMap) -> Result<(), Status> {
        for filter in self.0.borrow_mut().iter_mut().rev() {
            filter.on_response_headers(headers)?;
        }
        Ok(())
    }

    /// The call's end, through each filter in reverse order, once.
    fn end(&self, status: &Status) {
        let filters = std::mem::take(&mut *self.0.borrow_mut());
        for mut filter in filters.into_iter().rev() {
            filter.on_end(status);
        }
    }
}

/// A call dropped before it ended (while it picked or opened its stream)
/// ends its filters CANCELLED once the last handle goes.
impl Drop for Filters {
    fn drop(&mut self) {
        if Rc::strong_count(&self.0) == 1 {
            self.end(&Status::cancelled("the call was dropped"));
        }
    }
}

/// Runs `work`, failing when `cancel` fires or at `deadline`. The timer is
/// made only if `work` has to wait.
async fn bounded<T>(
    deadline: Option<Instant>,
    cancel: Option<&CancellationHandle>,
    work: impl Future<Output = Result<T, Status>>,
) -> Result<T, Status> {
    let mut work = pin!(work);
    let mut timer: Option<Pin<Box<dyn Future<Output = ()>>>> = None;
    poll_fn(|cx| {
        if let Some(cancel) = cancel
            && pin!(cancel.cancelled()).poll(cx).is_ready()
        {
            return Poll::Ready(Err(Status::cancelled("the call was cancelled")));
        }
        if let Poll::Ready(result) = work.as_mut().poll(cx) {
            return Poll::Ready(result);
        }
        if let Some(deadline) = deadline {
            let timer = timer.get_or_insert_with(|| Box::pin(rt::sleep_until(deadline)));
            if timer.as_mut().poll(cx).is_ready() {
                return Poll::Ready(Err(deadline_exceeded()));
            }
        }
        Poll::Pending
    })
    .await
}

/// The call's deadline: from `grpc-timeout` in its metadata (written by
/// `Request::set_timeout`), or the endpoint's default, whichever is sooner;
/// and never later than the `parent` deadline it was propagated.
fn deadline_of(
    metadata: &MetadataMap,
    default: Option<Duration>,
    parent: Option<Instant>,
) -> Option<Instant> {
    let requested = metadata
        .get("grpc-timeout")
        .and_then(|v| crate::timeout::decode_timeout(v.as_encoded_bytes()));
    let timeout = match (requested, default) {
        (Some(asked), Some(default)) => Some(asked.min(default)),
        (asked, default) => asked.or(default),
    };
    let own = timeout.map(|t| later(rt::now(), t));
    match (own, parent) {
        (Some(own), Some(parent)) => Some(own.min(parent)),
        (own, parent) => own.or(parent),
    }
}

/// Sets a stream's `grpc-timeout` to the time left until the call's
/// `deadline` as the stream opens, so the server's deadline is never later
/// than the client's: the time spent connecting, picking and on earlier
/// attempts is gone. As grpc-go and gRPC C++ send it.
///
/// A deadline that has already passed fails the call here, with
/// DEADLINE_EXCEEDED, so no stream opens for it (as gRPC C++ and grpc-go
/// fail it locally).
fn send_time_left(headers: &mut HeaderMap, deadline: Option<Instant>) -> Result<(), Status> {
    let Some(deadline) = deadline else {
        return Ok(());
    };
    let left = deadline.saturating_duration_since(rt::now());
    if left.is_zero() {
        return Err(deadline_exceeded()); // coverage: unreachable (race: the deadline passes between the pick and the stream open)
    }
    if let Ok(value) = HeaderValue::try_from(crate::timeout::encode_timeout(left)) {
        headers.insert("grpc-timeout", value);
    } // coverage: unreachable (an encoded timeout is always a valid header value)
    Ok(())
}

/// The call's metadata with what its pick added: the pick's entries
/// replace the call's of the same keys.
fn with_pick_metadata(metadata: MetadataMap, added: MetadataMap) -> MetadataMap {
    let mut headers = metadata.into_headers();
    let added = added.into_headers();
    for key in added.keys() {
        headers.remove(key);
    }
    for (key, value) in &added {
        headers.append(key.clone(), value.clone());
    }
    MetadataMap::from_headers(headers)
}

/// The URI of one attempt of a call whose URI is `uri`, on the connection
/// `chosen` picked, after checking the attempt's authority against it. The
/// call's own `authority` wins; else the pick's, if it gave one (xDS
/// authority rewriting, gRFC A81); else `uri`'s, the channel's.
fn attempt_uri(uri: &Uri, authority: Option<&Authority>, chosen: &Chosen) -> Result<Uri, Status> {
    let endpoint = &chosen.subchannel.endpoint;
    check_call_authority(endpoint, &*chosen.transport, authority)?;
    let (None, Some(picked)) = (authority, &chosen.authority) else {
        return Ok(uri.clone());
    };
    check_picked_authority(endpoint, &*chosen.transport, picked)?;
    let mut parts = uri.clone().into_parts();
    parts.authority = Some(picked.clone());
    Uri::from_parts(parts).map_err(|e| Status::internal(format!("invalid URI: {e}")))
}

/// Over TLS, an attempt may name the authority its pick gave only if the
/// server's certificate is valid for its host too (gRFC A81's secure naming
/// check). TLS that checks the server by its own `server_name_check` (xDS's
/// SAN matchers) checks no host names, so it allows any.
fn check_picked_authority(
    endpoint: &Endpoint,
    transport: &dyn ClientTransport,
    authority: &Authority,
) -> Result<(), Status> {
    #[cfg(feature = "tls")]
    if let Some(tls) = endpoint.tls()
        && tls.checks_host_names()
        && !tls.allows_host(authority.host(), transport.peer().certs.as_ref())
    {
        return Err(Status::unauthenticated(format!(
            "the authority {authority} the load balancer chose is not one the server's \
             certificate is valid for"
        )));
    }
    #[cfg(not(feature = "tls"))]
    let _ = (endpoint, transport, authority);
    Ok(())
}

/// Over TLS, a call that names its own `authority` may go on `transport`
/// only if the server's certificate is valid for its host too (or the host
/// is the name the connection checked), as gRPC C++ checks a call's host:
/// otherwise the call fails before it is sent.
fn check_call_authority(
    endpoint: &Endpoint,
    transport: &dyn ClientTransport,
    authority: Option<&Authority>,
) -> Result<(), Status> {
    #[cfg(feature = "tls")]
    if let (Some(authority), Some(tls)) = (authority, endpoint.tls()) {
        let peer = transport.peer();
        if !tls.allows_host(authority.host(), peer.certs.as_ref()) {
            return Err(Status::unauthenticated(format!(
                "the call's authority {authority} is not one the server's certificate is valid for"
            )));
        }
    }
    #[cfg(not(feature = "tls"))]
    let _ = (endpoint, transport, authority);
    Ok(())
}

/// The request's URI and headers, for a call to `path` on `endpoint`,
/// naming `authority` if the call set one, else the endpoint's.
pub(super) fn head_of(
    endpoint: &Endpoint,
    path: &str,
    authority: Option<&Authority>,
    metadata: MetadataMap,
) -> Result<(Uri, HeaderMap), Status> {
    let mut uri = endpoint.uri().clone().into_parts();
    if let Some(authority) = authority.or_else(|| endpoint.authority_value()) {
        uri.authority = Some(authority.clone());
    } // coverage: unreachable (every endpoint has an authority)
    uri.scheme = Some(match endpoint.scheme_value() {
        Some(scheme) => scheme.clone(),
        None if endpoint.is_tls() => Scheme::HTTPS,
        None => Scheme::HTTP,
    });
    uri.path_and_query = Some(
        PathAndQuery::from_maybe_shared(Bytes::copy_from_slice(path.as_bytes()))
            .map_err(|e| Status::internal(format!("invalid method path {path:?}: {e}")))?, // coverage: unreachable (`check_method_path` already refused an invalid method path)
    );
    let uri = Uri::from_parts(uri).map_err(|e| Status::internal(format!("invalid URI: {e}")))?;
    let mut headers = metadata.into_sanitized_headers();
    headers.insert(header::TE, HeaderValue::from_static("trailers"));
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/grpc"),
    );
    // The call's own user agent, if any, goes before the channel's.
    if let Some(ours) = endpoint.user_agent_value() {
        let agent = match headers.get(header::USER_AGENT) {
            Some(theirs) => {
                let both = [theirs.as_bytes(), b" ", ours.as_bytes()].concat();
                HeaderValue::from_bytes(&both).unwrap_or(ours)
            }
            None => ours,
        };
        headers.insert(header::USER_AGENT, agent);
    }
    Ok((uri, headers))
}

/// Writes the current span's trace context (the attempt's, which the
/// attempt's open runs in) into `headers`, with `propagator`.
fn inject_trace(propagator: Option<&Propagator>, headers: &mut HeaderMap) {
    if let Some(propagator) = propagator {
        let mut metadata = MetadataMap::from_headers(std::mem::take(headers));
        propagator
            .0
            .inject(&tracing::Span::current(), &mut metadata);
        *headers = metadata.into_headers();
    }
}

/// The call metadata [`head_of`] made `headers` from: without the headers
/// it adds, and with the call's own user agent, `agent`, again. Reserved
/// headers it dropped stay dropped, as every head drops them.
fn metadata_of_head(mut headers: HeaderMap, agent: Vec<HeaderValue>) -> MetadataMap {
    headers.remove(header::TE);
    headers.remove(header::CONTENT_TYPE);
    headers.remove(header::USER_AGENT);
    for value in agent {
        headers.append(header::USER_AGENT, value);
    }
    MetadataMap::from_headers(headers)
}

pub(super) fn request_head(uri: Uri, headers: HeaderMap) -> Request<()> {
    let mut head = Request::new(());
    *head.method_mut() = Method::POST;
    *head.uri_mut() = uri;
    *head.headers_mut() = headers;
    head
}

/// What the driver's idle timer needs: the channel's calls, and its idle
/// timeout.
struct Idleness {
    activity: Rc<Activity>,
    timeout: Option<Duration>,
}

/// The channel's driver. Runs until the channel is dropped.
async fn run(
    mut owner: ChannelOwner,
    source: Rc<Source>,
    board: Rc<Board<Backend>>,
    commands: Rc<Queue<Command>>,
    mut resolver: Option<ResolverTask>,
    idleness: Idleness,
    node: Option<Rc<ChannelNode>>,
) {
    let Idleness {
        activity,
        timeout: idle_timeout,
    } = idleness;
    let reports: Rc<Queue<Report>> = Rc::default();
    let resolve_now: Rc<Queue<()>> = Rc::default();
    // The keep-alive interval of the channel's new connections, once a
    // server has said its pings came too often (gRFC A8: doubled for the
    // channel, so it outlives the subchannel that heard it).
    let keep_alive: Rc<Cell<Option<Duration>>> = Rc::default();
    // Where subchannels record their metrics (gRFC A94).
    let metrics = source
        .defaults()
        .map(|defaults| defaults.metrics_scope(&source.target()))
        .unwrap_or_default();
    let mut resolving: Option<rt::JoinHandle<()>> = None;
    let mut subchannels: BTreeMap<SubchannelId, (Rc<SubchannelHandle>, rt::JoinHandle<()>)> =
        BTreeMap::new();
    let mut taken = Vec::new();
    let mut reported = Vec::new();
    let mut actions = Vec::new();
    let mut idle = IdleTimer::new(idle_timeout, rt::now());
    let mut idle_sleep: Option<(Instant, Sleep)> = None;
    let policy_waker = owner.waker().clone();
    // The policy's next deadline, and its sleep.
    let mut timer: Option<(Instant, Sleep)> = None;
    poll_fn(|cx| {
        loop {
            let _ = commands.poll_drain(cx, &mut taken);
            let _ = reports.poll_drain(cx, &mut reported);
            // The idle timer: armed at its deadline, which moves on each look.
            while let Some(at) = idle.poll_timeout() {
                if idle_sleep.as_ref().is_none_or(|(armed, _)| *armed != at) {
                    idle_sleep = Some((at, Box::pin(rt::sleep_until(at))));
                }
                let (_, sleep) = idle_sleep.as_mut().expect("armed");
                if sleep.as_mut().poll(cx).is_pending() {
                    break;
                }
                idle_sleep = None;
                if idle.on_timer(rt::now(), &activity) == IdleAction::EnterIdle {
                    tracing::debug!("no calls for the idle timeout; the channel goes idle");
                    owner.handle(Event::EnterIdle, rt::now(), &mut actions);
                }
            }
            let mut fired = timer
                .as_mut()
                .is_some_and(|(_, sleep)| sleep.as_mut().poll(cx).is_ready());
            if fired {
                timer = None;
            }
            // The policy asked to be run again: check its timer now.
            fired |= policy_waker.poll_woken(cx);
            if taken.is_empty() && reported.is_empty() && actions.is_empty() && !fired {
                return Poll::<()>::Pending;
            }
            let now = rt::now();
            for report in reported.drain(..) {
                let event = match report {
                    Report::State(id, state) => Event::Subchannel { id, state },
                    Report::Conns(id) => Event::SubchannelConns { id },
                };
                owner.handle(event, now, &mut actions);
            }
            if fired {
                owner.handle(Event::Timer, now, &mut actions);
            }
            for command in taken.drain(..) {
                let event = match command {
                    Command::ExitIdle => {
                        if idle.is_idle() {
                            idle.on_exit_idle(rt::now(), &activity);
                        }
                        Event::ExitIdle
                    }
                    Command::Resolved(update) => {
                        if let Some(node) = &node {
                            trace_resolution(node, &update);
                        }
                        Event::Resolved(update)
                    }
                    Command::Connect(id) => Event::Connect { id },
                    Command::LoadReport(id, report) => Event::LoadReport { id, report },
                    Command::Close => Event::Close,
                    Command::Shutdown => Event::Shutdown,
                };
                owner.handle(event, now, &mut actions);
            }
            for action in actions.drain(..) {
                match action {
                    Action::StartResolver => {
                        if let Some(task) = resolver.take() {
                            resolving =
                                Some(rt::spawn(task(commands.clone(), resolve_now.clone())));
                        } // coverage: unreachable (the resolver starts once)
                    }
                    Action::StopResolver => {
                        resolver = None;
                        drop(resolving.take());
                    }
                    Action::RequestResolution => resolve_now.push(()),
                    Action::CreateSubchannel {
                        id,
                        target,
                        security,
                        labels,
                    } => {
                        let (mut endpoint, addresses) = source.endpoint_of(&target);
                        if !owner.checks_health() {
                            endpoint = endpoint.without_health_check();
                        }
                        let sub = node.as_ref().map(|node| {
                            let name = addresses
                                .first()
                                .map_or_else(|| endpoint.uri().to_string(), |a| a.to_string());
                            node.subchannel(name)
                        });
                        let endpoint = with_security(endpoint, security);
                        let metrics = SubchannelMetrics {
                            scope: metrics.clone(),
                            labels,
                            security_level: subchannel::security_label(endpoint.security_level()),
                        };
                        let handle = SubchannelHandle::new(
                            endpoint,
                            addresses,
                            sub,
                            keep_alive.clone(),
                            metrics,
                        );
                        let task = rt::spawn(subchannel::run(id, handle.clone(), reports.clone()));
                        subchannels.insert(id, (handle, task));
                    }
                    Action::ConnectSubchannel { id } => {
                        if let Some((handle, _)) = subchannels.get(&id) {
                            handle.commands.push(SubCommand::Connect);
                        } // coverage: unreachable (the policy names only subchannels the channel created and hasn't removed)
                    }
                    Action::StopConnecting { id } => {
                        if let Some((handle, _)) = subchannels.get(&id) {
                            handle.commands.push(SubCommand::StopConnecting);
                        } // coverage: unreachable (the policy names only subchannels the channel created and hasn't removed)
                    }
                    Action::ReorderSubchannel { id, addresses } => {
                        if let Some((handle, _)) = subchannels.get(&id) {
                            handle.commands.push(SubCommand::Reorder(addresses));
                        } // coverage: unreachable (the policy names only subchannels the channel created and hasn't removed)
                    }
                    Action::RemoveSubchannel { id } => {
                        if let Some((handle, task)) = subchannels.remove(&id) {
                            // It finishes its calls on its own.
                            handle.commands.push(SubCommand::Drain);
                            task.detach();
                        } // coverage: unreachable (the policy names only subchannels the channel created and hasn't removed)
                    }
                    Action::CloseSubchannel { id } => {
                        if let Some((handle, task)) = subchannels.remove(&id) {
                            let closed = Status::cancelled("the channel was closed");
                            handle.commands.push(SubCommand::CloseAll(closed));
                            handle.commands.push(SubCommand::Drain);
                            task.detach();
                        } // coverage: unreachable (the policy names only subchannels the channel created and hasn't removed)
                    }
                    Action::Publish => {
                        if let Some(node) = &node {
                            node.set_state(connectivity(owner.view()));
                        }
                        board.publish(snapshot(&owner, &subchannels));
                    }
                }
            }
            // Sleep until the policy's next deadline.
            match (owner.poll_timeout(), &timer) {
                (Some(at), Some((armed, _))) if *armed == at => {}
                (Some(at), _) => timer = Some((at, Box::pin(rt::sleep_until(at)))),
                (None, _) => timer = None,
            }
        }
    })
    .await;
    drop(resolving); // coverage: unreachable (the driver loop runs while the channel lives)
} // coverage: unreachable (the driver loop runs while the channel lives)

/// The snapshot of what the owner publishes, with the subchannels' handles.
fn snapshot(
    owner: &ChannelOwner,
    subchannels: &BTreeMap<SubchannelId, (Rc<SubchannelHandle>, rt::JoinHandle<()>)>,
) -> Snapshot<Backend> {
    let backend = |id: &SubchannelId| {
        subchannels.get(id).map(|(handle, _)| {
            Backend::new(
                handle.endpoint.uri().clone(),
                handle.addresses.first().copied(),
                handle.clone(),
            )
        })
    };
    let handles = subchannels
        .keys()
        .filter_map(|id| Some((*id, backend(id)?)))
        .collect();
    let (ready_ids, ready): (Vec<SubchannelId>, Vec<Backend>) = owner
        .ready_ids()
        .iter()
        .filter_map(|id| Some((*id, backend(id)?)))
        .unzip();
    Snapshot::new(owner.view(), handles, ready_ids.into(), ready.into())
}

/// Runs the resolver, handing each result to the channel, and asks it to
/// look again when the channel wants.
async fn resolve<R: NameResolver>(
    mut resolver: R,
    commands: Rc<Queue<Command>>,
    resolve_now: Rc<Queue<()>>,
) {
    let mut asked = Vec::new();
    loop {
        let result = {
            let mut next = pin!(resolver.next());
            poll_fn(|cx| {
                if let Poll::Ready(result) = next.as_mut().poll(cx) {
                    return Poll::Ready(Some(result));
                }
                resolve_now.poll_drain(cx, &mut asked).map(|()| None)
            })
            .await
        };
        match result {
            Some(update) => commands.push(Command::Resolved(update)),
            None => {
                asked.clear();
                resolver.resolve_now();
            }
        }
    }
}

/// A channel's state, as channelz reports it.
fn connectivity(view: View<'_>) -> ConnectivityState {
    if view.shut {
        return ConnectivityState::Shutdown;
    }
    match view.state {
        SubchannelState::Idle => ConnectivityState::Idle,
        SubchannelState::Connecting => ConnectivityState::Connecting,
        SubchannelState::TransientFailure(_) => ConnectivityState::TransientFailure,
        SubchannelState::Ready => ConnectivityState::Ready,
    }
}

/// Adds a resolver result to the channel's trace.
fn trace_resolution(node: &ChannelNode, update: &Result<ResolverUpdate, Status>) {
    match update {
        Ok(update) => node.trace(
            Severity::Info,
            format!(
                "Resolution returned {} addresses",
                update
                    .endpoints
                    .iter()
                    .map(|e| e.addresses.len())
                    .sum::<usize>()
            ),
        ),
        Err(status) => node.trace(
            Severity::Warning,
            format!("Resolution failed: {}", status.message()),
        ),
    }
}

/// What channelz counts of one call: on its channel, then on the subchannel
/// and connection it picked. A call dropped before it ends counts as
/// failed.
struct CallTally {
    channel: Option<Rc<CallCounters>>,
    subchannel: Option<Rc<CallCounters>>,
    socket: Option<Rc<SocketCounters>>,
    ended: bool,
}

impl CallTally {
    fn start(node: Option<&ChannelNode>) -> Self {
        let channel = node.map(|node| node.calls_rc().clone());
        if let Some(channel) = &channel {
            channel.call_started();
        }
        CallTally {
            channel,
            subchannel: None,
            socket: None,
            ended: false,
        }
    }

    /// The call picked `subchannel` (the first time) and a connection with
    /// `socket`, on which it opens a stream.
    fn picked(&mut self, subchannel: &SubchannelHandle, socket: Option<Rc<SocketCounters>>) {
        if self.channel.is_none() {
            return;
        }
        if self.subchannel.is_none()
            && let Some(node) = &subchannel.channelz
        {
            node.calls().call_started();
            self.subchannel = Some(node.calls_rc().clone());
        } // coverage: unreachable (untested: channelz bookkeeping when a transparent retry moves the call to another connection (#185))
        if let Some(old) = self.socket.take() {
            // Refused there; tried again here.
            old.stream_ended(false); // coverage: unreachable (untested: channelz bookkeeping when a transparent retry moves the call to another connection (#185))
        }
        if let Some(socket) = &socket {
            socket.local_stream_started();
        } // coverage: unreachable (untested: channelz bookkeeping when a transparent retry moves the call to another connection (#185))
        self.socket = socket;
    }

    fn end(&mut self, ok: bool) {
        if std::mem::replace(&mut self.ended, true) {
            return;
        }
        if let Some(channel) = &self.channel {
            channel.call_ended(ok);
        }
        if let Some(subchannel) = &self.subchannel {
            subchannel.call_ended(ok);
        }
        if let Some(socket) = &self.socket {
            socket.stream_ended(ok);
        }
    }
}

impl Drop for CallTally {
    fn drop(&mut self) {
        self.end(false);
    }
}

/// The endpoint a subchannel dials: the channel's, secured and proxied as
/// its resolved endpoint says. Security that can't be applied fails every
/// dial rather than falling back to plaintext. A proxy tunnels the
/// connection with `CONNECT` to the endpoint's address (gRFC A86).
fn with_security(
    mut endpoint: Endpoint,
    security: Option<super::owner::channel::DialSecurity>,
) -> Endpoint {
    let Some(security) = security else {
        return endpoint;
    };
    if let Some(proxy) = security.proxy {
        endpoint = endpoint.proxy(proxy);
    }
    #[cfg(feature = "tls")]
    if let Some(tls) = &security.tls {
        return match endpoint.clone().transport_security(tls) {
            Ok(secured) => secured,
            Err(error) => {
                tracing::error!(%error, "cannot apply the endpoint's transport security");
                endpoint.unusable()
            }
        };
    }
    endpoint
}

#[cfg(test)]
mod tests;
