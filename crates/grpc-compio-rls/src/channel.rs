//! `RlsChannel`: a channel routing each call to the target the lookup
//! service names for it, and the owner task running the cache.
//!
//! The cache ([`Cache`]) has one owner, a task per `RlsChannel`. Calls
//! never touch it: they read the snapshot it publishes (the entries and
//! a child channel per target), route at once when their entry has an
//! answer, and otherwise send the owner their keys on a core-local queue
//! and wait for the next snapshot. Lookups run on tasks of their own and
//! hand their answers to the owner on the same queue.

use std::cell::{Cell, RefCell};
use std::collections::{HashMap, VecDeque};
use std::fmt;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::rc::Rc;
use std::task::{Poll, Waker};

use grpc_compio::client::{Channel, ChildChannelConfig, ClientStream, Endpoint, GrpcService};
use grpc_compio::metadata::{Ascii, MetadataValue};
use grpc_compio::{Request, Status, rt};

use crate::cache::{Answer, Cache, EntryView, Lookup, Pick, Reason, Settings, decide};
use crate::config::RouteLookup;
use crate::keys::{KeyBuilders, KeyMap};
use crate::pb::RouteLookupRequest;
use crate::pb::route_lookup_request::Reason as PbReason;
use crate::pb::route_lookup_service_client::RouteLookupServiceClient;

/// The header that carries a lookup answer's `header_data` to the target.
pub const RLS_DATA_HEADER: &str = "x-google-rls-data";

/// Makes the channel for a target name (a child channel, or the channel
/// to the lookup service).
type Connect<C> = Rc<dyn Fn(&str) -> Result<C, Status>>;

/// A channel routing each call by RLS (gRFC A36).
///
/// Each call's keys are built from its method, headers and the channel's
/// `host` by the configured key builders, and looked up in the cache. An
/// answer still valid sends the call to the first of its targets whose
/// channel could be made, with the answer's header data in
/// `x-google-rls-data`; an answer past its stale age is refreshed in the
/// background meanwhile. Without an answer the call waits for a lookup.
/// While lookups for its keys fail (and back off), or are throttled, the
/// call goes to the default target if there is one, and otherwise fails
/// with `Unavailable`.
///
/// Each target gets a child channel, made by the `connect` function and
/// dropped once no cached answer names it. This takes the place of the
/// child policy of gRPC's RLS policy: `connect` builds whatever channel
/// (balanced or not) a target should have.
///
/// `RlsChannel` is `!Send` and cheap to clone; clones share the cache.
/// The cache's owner task ends when the last clone is dropped.
pub struct RlsChannel<C> {
    shared: Rc<Shared<C>>,
    _open: Rc<Open<C>>,
}

impl<C> Clone for RlsChannel<C> {
    fn clone(&self) -> Self {
        RlsChannel {
            shared: self.shared.clone(),
            _open: self._open.clone(),
        }
    }
}

impl<C> fmt::Debug for RlsChannel<C> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RlsChannel")
            .field("host", &self.shared.host)
            .finish_non_exhaustive()
    }
}

/// What the owner publishes for calls.
struct Snapshot<C> {
    version: u64,
    entries: HashMap<KeyMap, EntryView>,
    children: HashMap<String, Result<C, Status>>,
}

enum Command {
    /// A call needs these keys.
    Need(KeyMap),
    /// A lookup ended.
    Done(KeyMap, Result<Answer, Status>),
}

/// The state calls and the owner share: the snapshot, the command queue
/// and the wakers. No borrow is held across an await.
struct Shared<C> {
    key_builders: KeyBuilders,
    host: String,
    default_target: Option<String>,
    snapshot: RefCell<Rc<Snapshot<C>>>,
    commands: RefCell<VecDeque<Command>>,
    owner: RefCell<Option<Waker>>,
    /// Calls waiting for the next snapshot.
    waiters: RefCell<Vec<Waker>>,
    closed: Cell<bool>,
}

impl<C> Shared<C> {
    fn send(&self, command: Command) {
        self.commands.borrow_mut().push_back(command);
        if let Some(waker) = self.owner.borrow_mut().take() {
            waker.wake();
        }
    }
}

/// Held by every clone of an `RlsChannel`: when the last goes, the owner
/// stops.
struct Open<C>(Rc<Shared<C>>);

impl<C> Drop for Open<C> {
    fn drop(&mut self) {
        self.0.closed.set(true);
        if let Some(waker) = self.0.owner.borrow_mut().take() {
            waker.wake();
        }
    }
}

impl RlsChannel<Channel> {
    /// An RLS channel whose child channels and lookup channel are plain
    /// [`Channel`]s, connected lazily: a target with a scheme
    /// (`http://...`) is used as it is, others (`host:port`) get
    /// `http://`.
    pub fn new(config: RouteLookup, host: impl Into<String>) -> Self {
        Self::with_child_channels(config, host, None)
    }

    /// [`new`](Self::new), with `children` applied to the channels it opens
    /// to its targets and to the lookup service (gRFC A110), before their
    /// URIs: give it the parent channel's
    /// [`child_channel_config`](grpc_compio::client::Endpoint::child_channel_config).
    pub fn with_child_channels(
        config: RouteLookup,
        host: impl Into<String>,
        children: impl Into<Option<ChildChannelConfig>>,
    ) -> Self {
        let children = children.into();
        RlsChannel::from_connector(config, host, move |target: &str| {
            let uri = if target.contains("://") {
                target.to_owned()
            } else {
                format!("http://{target}")
            };
            let endpoint = Endpoint::from_shared(uri)
                .map_err(|e| Status::unavailable(format!("invalid RLS target {target:?}: {e}")))?;
            let endpoint = match &children {
                Some(children) => children.apply(endpoint),
                None => endpoint,
            };
            Ok(endpoint.connect_lazy())
        })
    }
}

impl<C: GrpcService> RlsChannel<C> {
    /// An RLS channel for calls to `host` (the name the channel was made
    /// for; it is the `host` extra key), with `connect` making the channel
    /// of each target and of the lookup service. Starts the cache's owner
    /// task on this core.
    pub fn from_connector(
        config: RouteLookup,
        host: impl Into<String>,
        connect: impl Fn(&str) -> Result<C, Status> + 'static,
    ) -> Self {
        let connect: Connect<C> = Rc::new(connect);
        let shared = Rc::new(Shared {
            key_builders: config.key_builders.clone(),
            host: host.into(),
            default_target: config.default_target.clone(),
            snapshot: RefCell::new(Rc::new(Snapshot {
                version: 0,
                entries: HashMap::new(),
                children: HashMap::new(),
            })),
            commands: RefCell::new(VecDeque::new()),
            owner: RefCell::new(None),
            waiters: RefCell::new(Vec::new()),
            closed: Cell::new(false),
        });
        let owner = Owner {
            cache: Cache::new(Settings {
                max_age: config.max_age,
                stale_age: config.stale_age,
                size_limit: config.cache_size_bytes,
            }),
            lookups: connect(&config.lookup_service).map(RouteLookupServiceClient::new),
            timeout: config.lookup_service_timeout,
            connect,
            children: HashMap::new(),
            version: 0,
            published: 0,
            shared: shared.clone(),
        };
        rt::spawn(owner.run()).detach();
        RlsChannel {
            _open: Rc::new(Open(shared.clone())),
            shared,
        }
    }
}

impl<C: GrpcService> GrpcService for RlsChannel<C> {
    async fn call(
        &self,
        path: &str,
        mut request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let shared = &self.shared;
        let keys = shared
            .key_builders
            .build(path, &shared.host, request.metadata());
        loop {
            let snapshot = shared.snapshot.borrow().clone();
            let now = rt::now();
            let entry = snapshot.entries.get(&keys);
            let (child, header_data) = match decide(entry, now) {
                Pick::Route(answer) => {
                    if entry.is_some_and(|e| now >= e.refresh_at) {
                        shared.send(Command::Need(keys.clone()));
                    }
                    match first_child(&snapshot, &answer.targets) {
                        Ok(child) => (child, Some(answer.header_data.clone())),
                        Err(status) => (default_child(shared, &snapshot, status)?, None),
                    }
                }
                Pick::Fail(status) => (default_child(shared, &snapshot, status)?, None),
                Pick::Wait => {
                    shared.send(Command::Need(keys.clone()));
                    next_snapshot(shared, snapshot.version).await?;
                    continue;
                }
            };
            if let Some(data) = header_data.filter(|d| !d.is_empty())
                && let Ok(value) = data.parse::<MetadataValue<Ascii>>()
            {
                request.metadata_mut().insert(RLS_DATA_HEADER, value);
            }
            return child.call(path, request, max_response_size).await;
        }
    }
}

/// The channel of the first target that has one, or the first target's
/// error.
fn first_child<C: Clone>(snapshot: &Snapshot<C>, targets: &[String]) -> Result<C, Status> {
    let mut first_error = None;
    for target in targets {
        match snapshot.children.get(target) {
            Some(Ok(child)) => return Ok(child.clone()),
            Some(Err(status)) => {
                first_error.get_or_insert_with(|| status.clone());
            }
            None => {} // coverage: unreachable (the owner makes a channel for every target an answer names)
        }
    }
    Err(first_error.unwrap_or_else(|| Status::unavailable("no channel for the RLS targets")))
}

/// The default target's channel, or `status` when there is none.
fn default_child<C: Clone>(
    shared: &Shared<C>,
    snapshot: &Snapshot<C>,
    status: Status,
) -> Result<C, Status> {
    match &shared.default_target {
        Some(target) => match snapshot.children.get(target) {
            Some(Ok(child)) => Ok(child.clone()),
            Some(Err(error)) => Err(error.clone()),
            None => Err(status), // coverage: unreachable (the default target has a channel from the first snapshot on)
        },
        None => Err(status),
    }
}

/// Waits until the owner publishes a snapshot newer than `version`.
async fn next_snapshot<C>(shared: &Shared<C>, version: u64) -> Result<(), Status> {
    poll_fn(|cx| {
        if shared.snapshot.borrow().version != version {
            return Poll::Ready(Ok(()));
        }
        if shared.closed.get() {
            return Poll::Ready(Err(Status::unavailable("the RLS channel is closed"))); // coverage: unreachable (a waiting call borrows its channel, which so stays open)
        }
        shared.waiters.borrow_mut().push(cx.waker().clone());
        Poll::Pending
    })
    .await
}

/// The owner of the cache: drains commands, sends lookups, expires
/// entries and publishes snapshots.
struct Owner<C> {
    cache: Cache,
    lookups: Result<RouteLookupServiceClient<C>, Status>,
    timeout: std::time::Duration,
    connect: Connect<C>,
    /// A channel per target named by an answer, and the default target.
    children: HashMap<String, Result<C, Status>>,
    version: u64,
    /// The cache generation last published.
    published: u64,
    shared: Rc<Shared<C>>,
}

impl<C: GrpcService> Owner<C> {
    async fn run(mut self) {
        if let Some(target) = self.shared.default_target.clone() {
            let child = (self.connect)(&target);
            self.children.insert(target, child);
        }
        self.publish();
        loop {
            let wake = self.cache.poll_timeout();
            let mut timer = pin!(async {
                match wake {
                    Some(at) => rt::sleep_until(at).await,
                    None => std::future::pending().await,
                }
            });
            let timed_out = poll_fn(|cx| {
                if self.shared.closed.get() || !self.shared.commands.borrow().is_empty() {
                    return Poll::Ready(false);
                }
                if timer.as_mut().poll(cx).is_ready() {
                    return Poll::Ready(true);
                }
                *self.shared.owner.borrow_mut() = Some(cx.waker().clone());
                Poll::Pending
            })
            .await;
            if self.shared.closed.get() {
                // Waiting calls see the channel closed.
                for waker in self.shared.waiters.take() {
                    waker.wake(); // coverage: unreachable (a waiting call borrows its channel, which so stays open)
                }
                return;
            }
            let commands: Vec<Command> = self.shared.commands.borrow_mut().drain(..).collect();
            let now = rt::now();
            for command in commands {
                match command {
                    Command::Need(keys) => {
                        if let Some(lookup) = self.cache.request(&keys, now, random()) {
                            self.send(lookup);
                        }
                    }
                    Command::Done(keys, result) => {
                        self.cache.response(&keys, result, now, random());
                    }
                }
            }
            if timed_out {
                self.cache.expire(now);
            }
            // Only a change wakes the waiting calls: they ask again on
            // every wake.
            if self.cache.generation() != self.published {
                self.publish();
            }
        }
    }

    /// Sends `lookup` on a task of its own.
    fn send(&self, lookup: Lookup) {
        let client = match &self.lookups {
            Ok(client) => client.clone(),
            Err(status) => {
                self.shared
                    .send(Command::Done(lookup.keys, Err(status.clone())));
                return;
            }
        };
        let shared = self.shared.clone();
        let timeout = self.timeout;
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
            shared.send(Command::Done(lookup.keys, result));
        })
        .detach();
    }

    /// Publishes the entries, with a channel for every target they name
    /// (made now if new; dropped when no longer named).
    fn publish(&mut self) {
        let named = self.cache.targets();
        let default = self.shared.default_target.as_deref();
        self.children.retain(|target, _| {
            named.contains(target.as_str()) || Some(target.as_str()) == default
        });
        for target in named {
            if !self.children.contains_key(target) {
                self.children
                    .insert(target.to_owned(), (self.connect)(target));
            }
        }
        self.version += 1;
        self.published = self.cache.generation();
        *self.shared.snapshot.borrow_mut() = Rc::new(Snapshot {
            version: self.version,
            entries: self.cache.views(),
            children: self.children.clone(),
        });
        for waker in self.shared.waiters.take() {
            waker.wake();
        }
    }
}

/// Uniform in `[0, 1)`.
fn random() -> f64 {
    (rt::random_u64() >> 11) as f64 / (1u64 << 53) as f64
}
