use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::Duration;

use super::node::{ChannelNode, ServerNode};
use super::node::{Mailbox, Stats};
use super::trace::DEFAULT_MAX_TRACE_EVENT_MEMORY_PER_NODE;
#[cfg(feature = "client")]
use super::tracked::TrackedChannel;
use super::{ChannelInfo, EntityRef, Page, Security, ServerInfo, SocketInfo};
#[cfg(feature = "client")]
use crate::client::Channel;
use crate::rt;

/// The page size when a request asks for none.
pub const DEFAULT_PAGE_SIZE: usize = 100;

/// How long a reader waits for a slot to answer. A slot that doesn't
/// answer in time (stopped, or blocked) has its entities left out.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(5);

/// The registry of channelz entities: see the [module](super) docs.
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
    /// The memory each new node's trace may use.
    trace_memory: AtomicUsize,
    table: Mutex<Table>,
}

impl Default for Shared {
    fn default() -> Self {
        Shared {
            // Id 0 means "from the start" in page requests.
            next_id: AtomicU64::new(1),
            trace_memory: AtomicUsize::new(DEFAULT_MAX_TRACE_EVENT_MEMORY_PER_NODE),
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
pub(super) enum Kind {
    Server,
    Channel,
    Subchannel,
    Socket,
    ListenSocket,
}

/// What registering an entity records about it.
pub(super) struct NewEntry {
    kind: Kind,
    parent: Option<u64>,
    pub(super) name: String,
    target: String,
    local: Option<SocketAddr>,
    remote: Option<SocketAddr>,
    security: Option<Security>,
}

impl NewEntry {
    pub(super) fn new(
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

struct Entry {
    new: NewEntry,
    children: BTreeSet<u64>,
    mailbox: Arc<Mailbox>,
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

    /// How much memory, in bytes, the trace of each channel, subchannel and
    /// server may use, as gRPC C++'s
    /// `GRPC_ARG_MAX_CHANNEL_TRACE_EVENT_MEMORY_PER_NODE`: an event counts its
    /// own size and its text's, and the oldest events are dropped (still
    /// counted in `events_logged`) to make room. 0 turns tracing off.
    /// Default [`DEFAULT_MAX_TRACE_EVENT_MEMORY_PER_NODE`] (4096).
    ///
    /// Applies to the nodes registered after it, by this registry and its
    /// clones.
    pub fn max_trace_event_memory_per_node(self, bytes: usize) -> Self {
        self.shared.trace_memory.store(bytes, Ordering::Relaxed);
        self
    }

    /// The memory a new node's trace may use.
    pub(super) fn trace_memory(&self) -> usize {
        self.shared.trace_memory.load(Ordering::Relaxed)
    }

    /// Registers a server served on this slot. Must be called on a
    /// runtime: it starts the task that answers for the server's counters.
    pub fn server(&self, name: impl Into<String>) -> ServerNode {
        ServerNode::new(self, name.into())
    }

    /// Registers a top-level channel to `target`, on this slot. Must be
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

    pub(super) fn add(&self, new: NewEntry, mailbox: Arc<Mailbox>) -> u64 {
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

    pub(super) fn set_security(&self, id: u64, security: Security) {
        if let Some(entry) = self.shared.lock().entries.get_mut(&id) {
            entry.new.security = Some(security);
        } // coverage: unreachable (a node is registered while it lives, so its id is there)
    }

    pub(super) fn remove(&self, id: u64) {
        let mut table = self.shared.lock();
        let Some(entry) = table.entries.remove(&id) else {
            return; // coverage: unreachable (a node is removed once, while registered)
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

    /// Asks each plan's slot for its stats; plans whose entity is gone are
    /// left out.
    async fn resolve(plans: Vec<Plan>) -> Vec<(Plan, Stats)> {
        // One ask per scope, all sent before waiting on any.
        let mut asks: Vec<(Arc<Mailbox>, Vec<u64>)> = Vec::new();
        for plan in &plans {
            match asks.iter_mut().find(|(m, _)| Arc::ptr_eq(m, &plan.mailbox)) {
                Some((_, ids)) => ids.push(plan.id), // coverage: unreachable (each top-level entity has its own scope and mailbox)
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
    pub async fn server_info(&self, id: u64) -> Option<ServerInfo> {
        let (plan, stats) = self.one(id).await?;
        plan.server(stats)
    }

    /// The channel with this id.
    pub async fn channel_info(&self, id: u64) -> Option<ChannelInfo> {
        let (plan, stats) = self.one(id).await?;
        plan.channel(Kind::Channel, stats)
    }

    /// The subchannel with this id.
    pub async fn subchannel_info(&self, id: u64) -> Option<ChannelInfo> {
        let (plan, stats) = self.one(id).await?;
        plan.channel(Kind::Subchannel, stats)
    }

    /// The socket with this id: a connection or a listening socket.
    pub async fn socket_info(&self, id: u64) -> Option<SocketInfo> {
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
