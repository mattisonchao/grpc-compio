//! Channelz data: what servers, channels, subchannels and sockets exist,
//! and their call, stream and message counts, for the channelz service
//! (`grpc-compio-channelz`) to report.
//!
//! A [`Channelz`] is the registry. It gives every entity a stable id, never
//! reused, and is `Send + Sync`, so one registry covers every core. Turn it
//! on for a server with [`Server::channelz`], and for a client channel with
//! [`Endpoint::channelz`]:
//!
//! ```no_run
//! use grpc_compio::channelz::Channelz;
//! use grpc_compio::client::Endpoint;
//! use grpc_compio::server::Server;
//!
//! let channelz = Channelz::new();
//! let server = Server::builder().channelz(&channelz);
//! let channel = Endpoint::from_static("http://[::1]:50051")
//!     .channelz(&channelz)
//!     .connect_lazy();
//! ```
//!
//! A server reports, on each core it serves on, its calls, its listening
//! socket and each connection (HTTP/2 or HTTP/3). A channel reports its
//! calls, state and trace from its first call on, a subchannel per address,
//! and each connection: addresses, TLS session, streams, messages,
//! keep-alives, the server's stream limit and its GOAWAY. Any other
//! [`GrpcService`](crate::client::GrpcService) can count its calls through
//! [`Channelz::track`] or [`TrackedChannel`]; custom transports and
//! balancers register with [`Channelz::server`] and [`Channelz::channel`].
//! Socket options and flow-control windows are not reported.
//!
//! Counting costs next to nothing, and nothing at all without channelz.
//! Each core keeps the counters of its own entities in plain `Cell`s, with
//! no atomics or locks on the call path. A reader on any thread asks the
//! owning core for a snapshot: each server or top channel has a small task
//! on its core that answers. Only registering and removing an entity (a
//! server, a channel, a connection) takes the registry's lock.
//!
//! [`Server::channelz`]: crate::server::Server::channelz
//! [`Endpoint::channelz`]: crate::client::Endpoint::channelz

mod counters;
mod node;
mod trace;
#[cfg(feature = "client")]
mod tracked;

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

pub use self::counters::{CallCounters, CallStats, SocketCounters, SocketStats};
pub use self::node::{ChannelNode, ServerNode, SocketNode};
use self::node::{Mailbox, Stats};
pub use self::trace::{ChannelTrace, Severity, TRACE_EVENTS, TraceChild, TraceEvent};
#[cfg(feature = "client")]
pub use self::tracked::TrackedChannel;
use crate::ConnectivityState;
#[cfg(feature = "client")]
use crate::client::Channel;
use crate::rt;

/// The page size when a request asks for none.
pub const DEFAULT_PAGE_SIZE: usize = 100;

/// How long a reader waits for a core to answer. A core that doesn't
/// answer in time (stopped, or blocked) has its entities left out.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(5);

/// The registry of channelz entities: see the [module](self) docs.
///
/// Cheap to clone; clones share the registry.
#[derive(Clone, Default)]
pub struct Channelz {
    shared: Arc<Shared>,
}

impl fmt::Debug for Channelz {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Channelz")
            .field("entities", &self.shared.lock().entries.len())
            .finish()
    }
}

struct Shared {
    next_id: AtomicU64,
    table: Mutex<Table>,
}

impl Default for Shared {
    fn default() -> Self {
        Shared {
            // Id 0 means "from the start" in page requests.
            next_id: AtomicU64::new(1),
            table: Mutex::default(),
        }
    }
}

impl Shared {
    fn lock(&self) -> MutexGuard<'_, Table> {
        self.table.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[derive(Default)]
struct Table {
    entries: BTreeMap<u64, Entry>,
    servers: BTreeSet<u64>,
    top_channels: BTreeSet<u64>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Server,
    Channel,
    Subchannel,
    Socket,
    ListenSocket,
}

/// What registering an entity records about it.
struct NewEntry {
    kind: Kind,
    parent: Option<u64>,
    name: String,
    target: String,
    local: Option<SocketAddr>,
    remote: Option<SocketAddr>,
    security: Option<Security>,
}

impl NewEntry {
    fn new(
        kind: Kind,
        parent: Option<u64>,
        name: String,
        target: String,
        local: Option<SocketAddr>,
        remote: Option<SocketAddr>,
    ) -> Self {
        NewEntry {
            kind,
            parent,
            name,
            target,
            local,
            remote,
            security: None,
        }
    }
}

/// The security of a socket: its TLS session.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Security {
    /// The negotiated cipher suite, by its standard name.
    pub cipher_suite: String,
    /// The certificate this end presented (DER), when known.
    pub local_certificate: Option<Vec<u8>>,
    /// The certificate the peer presented (DER), if it did.
    pub remote_certificate: Option<Vec<u8>>,
}

impl Security {
    /// A TLS session with `cipher_suite`.
    pub fn tls(
        cipher_suite: impl Into<String>,
        local_certificate: Option<Vec<u8>>,
        remote_certificate: Option<Vec<u8>>,
    ) -> Self {
        Security {
            cipher_suite: cipher_suite.into(),
            local_certificate,
            remote_certificate,
        }
    }
}

struct Entry {
    new: NewEntry,
    children: BTreeSet<u64>,
    mailbox: Arc<Mailbox>,
}

/// An entity's id and name, as other entities refer to it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct EntityRef {
    /// The entity's channelz id.
    pub id: u64,
    /// Its name; may be empty.
    pub name: String,
}

/// A server, as channelz reports it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ServerInfo {
    /// The server.
    pub id: EntityRef,
    /// Its calls.
    pub calls: CallStats,
    /// The sockets it listens on.
    pub listen_sockets: Vec<EntityRef>,
    /// Its recent events.
    pub trace: ChannelTrace,
}

/// A channel or subchannel, as channelz reports it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ChannelInfo {
    /// The channel.
    pub id: EntityRef,
    /// What it connects to.
    pub target: String,
    /// Its connectivity state.
    pub state: ConnectivityState,
    /// Its calls.
    pub calls: CallStats,
    /// Channels under it.
    pub channels: Vec<EntityRef>,
    /// Subchannels it balances over.
    pub subchannels: Vec<EntityRef>,
    /// Its connections.
    pub sockets: Vec<EntityRef>,
    /// Its recent events.
    pub trace: ChannelTrace,
}

/// A socket, as channelz reports it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SocketInfo {
    /// The socket.
    pub id: EntityRef,
    /// The local address, when known.
    pub local: Option<SocketAddr>,
    /// The remote address, when known (never for a listening socket).
    pub remote: Option<SocketAddr>,
    /// Its streams and messages.
    pub stats: SocketStats,
    /// Its TLS session, when it has one.
    pub security: Option<Security>,
}

/// One page of a listing.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Page<T> {
    /// The items, by ascending id.
    pub items: Vec<T>,
    /// Whether this is the last page.
    pub end: bool,
}

/// What a reader collects under the lock, before asking for stats.
struct Plan {
    id: u64,
    kind: Kind,
    name: String,
    target: String,
    local: Option<SocketAddr>,
    remote: Option<SocketAddr>,
    security: Option<Security>,
    children: Vec<(Kind, EntityRef)>,
    mailbox: Arc<Mailbox>,
}

impl Plan {
    fn of(table: &Table, id: u64) -> Option<Plan> {
        let entry = table.entries.get(&id)?;
        let children = entry
            .children
            .iter()
            .filter_map(|child| {
                let child_entry = table.entries.get(child)?;
                Some((
                    child_entry.new.kind,
                    EntityRef {
                        id: *child,
                        name: child_entry.new.name.clone(),
                    },
                ))
            })
            .collect();
        Some(Plan {
            id,
            kind: entry.new.kind,
            name: entry.new.name.clone(),
            target: entry.new.target.clone(),
            local: entry.new.local,
            remote: entry.new.remote,
            security: entry.new.security.clone(),
            children,
            mailbox: entry.mailbox.clone(),
        })
    }

    fn entity(&self) -> EntityRef {
        EntityRef {
            id: self.id,
            name: self.name.clone(),
        }
    }

    fn children(&self, kind: Kind) -> Vec<EntityRef> {
        self.children
            .iter()
            .filter(|(k, _)| *k == kind)
            .map(|(_, child)| child.clone())
            .collect()
    }

    fn server(&self, stats: Stats) -> Option<ServerInfo> {
        match (self.kind, stats) {
            (Kind::Server, Stats::Calls(calls, _, trace)) => Some(ServerInfo {
                id: self.entity(),
                calls,
                trace,
                listen_sockets: self.children(Kind::ListenSocket),
            }),
            _ => None,
        }
    }

    fn channel(&self, kind: Kind, stats: Stats) -> Option<ChannelInfo> {
        match stats {
            Stats::Calls(calls, state, trace) if self.kind == kind => Some(ChannelInfo {
                trace,
                id: self.entity(),
                target: self.target.clone(),
                state,
                calls,
                channels: self.children(Kind::Channel),
                subchannels: self.children(Kind::Subchannel),
                sockets: self.children(Kind::Socket),
            }),
            _ => None,
        }
    }

    fn socket(&self, stats: Stats) -> Option<SocketInfo> {
        match (self.kind, stats) {
            (Kind::Socket | Kind::ListenSocket, Stats::Socket(stats)) => Some(SocketInfo {
                id: self.entity(),
                local: self.local,
                remote: self.remote,
                security: self.security.clone(),
                stats,
            }),
            _ => None,
        }
    }
}

impl Channelz {
    /// An empty registry.
    pub fn new() -> Self {
        Self::default()
    }

    /// Registers a server served on this core. Must be called on a
    /// runtime: it starts the task that answers for the server's counters.
    pub fn server(&self, name: impl Into<String>) -> ServerNode {
        ServerNode::new(self, name.into())
    }

    /// Registers a top-level channel to `target`, on this core. Must be
    /// called on a runtime, as [`server`](Self::server).
    pub fn channel(&self, target: impl Into<String>) -> ChannelNode {
        ChannelNode::new(self, target.into())
    }

    #[cfg(feature = "client")]
    /// Wraps `channel` so that channelz counts its calls, as a top-level
    /// channel to `target` whose state follows
    /// [`Channel::state`]. Make calls on the result as on the
    /// channel. Must be called on a runtime.
    pub fn track(&self, target: impl Into<String>, channel: Channel) -> TrackedChannel<Channel> {
        let node = self.channel(target);
        let watched = channel.clone();
        node.state_from(move || watched.state(false));
        TrackedChannel::new(node, channel)
    }

    fn add(&self, new: NewEntry, mailbox: Arc<Mailbox>) -> u64 {
        let id = self.shared.next_id.fetch_add(1, Ordering::Relaxed);
        let mut table = self.shared.lock();
        match (new.kind, new.parent) {
            (Kind::Server, _) => {
                table.servers.insert(id);
            }
            (Kind::Channel, None) => {
                table.top_channels.insert(id);
            }
            _ => {}
        }
        if let Some(parent) = new.parent.and_then(|p| table.entries.get_mut(&p)) {
            parent.children.insert(id);
        }
        table.entries.insert(
            id,
            Entry {
                new,
                children: BTreeSet::new(),
                mailbox,
            },
        );
        id
    }

    fn set_security(&self, id: u64, security: Security) {
        if let Some(entry) = self.shared.lock().entries.get_mut(&id) {
            entry.new.security = Some(security);
        }
    }

    fn remove(&self, id: u64) {
        let mut table = self.shared.lock();
        let Some(entry) = table.entries.remove(&id) else {
            return;
        };
        table.servers.remove(&id);
        table.top_channels.remove(&id);
        if let Some(parent) = entry.new.parent.and_then(|p| table.entries.get_mut(&p)) {
            parent.children.remove(&id);
        }
    }

    /// Up to `max` (or [`DEFAULT_PAGE_SIZE`] when 0) ids of `set` from
    /// `start` on, and whether they are the last.
    fn page(set: &BTreeSet<u64>, start: u64, max: usize) -> (Vec<u64>, bool) {
        let max = if max == 0 { DEFAULT_PAGE_SIZE } else { max };
        let mut ids = set.range(start..);
        let page: Vec<u64> = ids.by_ref().take(max).copied().collect();
        (page, ids.next().is_none())
    }

    fn plans(&self, ids: impl IntoIterator<Item = u64>) -> Vec<Plan> {
        let table = self.shared.lock();
        ids.into_iter()
            .filter_map(|id| Plan::of(&table, id))
            .collect()
    }

    /// Asks each plan's core for its stats; plans whose entity is gone are
    /// left out.
    async fn resolve(plans: Vec<Plan>) -> Vec<(Plan, Stats)> {
        // One ask per scope, all sent before waiting on any.
        let mut asks: Vec<(Arc<Mailbox>, Vec<u64>)> = Vec::new();
        for plan in &plans {
            match asks.iter_mut().find(|(m, _)| Arc::ptr_eq(m, &plan.mailbox)) {
                Some((_, ids)) => ids.push(plan.id),
                None => asks.push((plan.mailbox.clone(), vec![plan.id])),
            }
        }
        let replies: Vec<_> = asks
            .into_iter()
            .map(|(mailbox, ids)| mailbox.ask(ids))
            .collect();
        let mut stats = HashMap::new();
        for reply in replies {
            if let Ok(answer) = rt::timeout(ANSWER_TIMEOUT, reply.wait()).await {
                stats.extend(answer);
            }
        }
        plans
            .into_iter()
            .filter_map(|plan| {
                let found = stats.remove(&plan.id)?;
                Some((plan, found))
            })
            .collect()
    }

    /// The top-level channels from id `start` on, at most `max` (or
    /// [`DEFAULT_PAGE_SIZE`] when 0).
    pub async fn top_channels(&self, start: u64, max: usize) -> Page<ChannelInfo> {
        let (ids, end) = Self::page(&self.shared.lock().top_channels, start, max);
        let items = Self::resolve(self.plans(ids))
            .await
            .into_iter()
            .filter_map(|(plan, stats)| plan.channel(Kind::Channel, stats))
            .collect();
        Page { items, end }
    }

    /// The servers from id `start` on, at most `max` (or
    /// [`DEFAULT_PAGE_SIZE`] when 0).
    pub async fn servers(&self, start: u64, max: usize) -> Page<ServerInfo> {
        let (ids, end) = Self::page(&self.shared.lock().servers, start, max);
        let items = Self::resolve(self.plans(ids))
            .await
            .into_iter()
            .filter_map(|(plan, stats)| plan.server(stats))
            .collect();
        Page { items, end }
    }

    async fn one(&self, id: u64) -> Option<(Plan, Stats)> {
        Self::resolve(self.plans([id])).await.pop()
    }

    /// The server with this id.
    pub async fn get_server(&self, id: u64) -> Option<ServerInfo> {
        let (plan, stats) = self.one(id).await?;
        plan.server(stats)
    }

    /// The channel with this id.
    pub async fn get_channel(&self, id: u64) -> Option<ChannelInfo> {
        let (plan, stats) = self.one(id).await?;
        plan.channel(Kind::Channel, stats)
    }

    /// The subchannel with this id.
    pub async fn get_subchannel(&self, id: u64) -> Option<ChannelInfo> {
        let (plan, stats) = self.one(id).await?;
        plan.channel(Kind::Subchannel, stats)
    }

    /// The socket with this id: a connection or a listening socket.
    pub async fn get_socket(&self, id: u64) -> Option<SocketInfo> {
        let (plan, stats) = self.one(id).await?;
        plan.socket(stats)
    }

    /// The connections of server `server` from socket id `start` on, at
    /// most `max` (or [`DEFAULT_PAGE_SIZE`] when 0); `None` when there is no
    /// such server.
    pub fn server_sockets(&self, server: u64, start: u64, max: usize) -> Option<Page<EntityRef>> {
        let max = if max == 0 { DEFAULT_PAGE_SIZE } else { max };
        let table = self.shared.lock();
        let entry = table.entries.get(&server)?;
        if entry.new.kind != Kind::Server {
            return None;
        }
        let mut sockets = entry.children.range(start..).filter_map(|id| {
            let child = table.entries.get(id)?;
            (child.new.kind == Kind::Socket).then(|| EntityRef {
                id: *id,
                name: child.new.name.clone(),
            })
        });
        let items: Vec<EntityRef> = sockets.by_ref().take(max).collect();
        let end = sockets.next().is_none();
        Some(Page { items, end })
    }
}

#[cfg(test)]
mod tests;
