//! The core-local side: the nodes that own channelz entities, and the pump
//! that answers other threads' requests for their counters.
//!
//! Each top-level entity (a server or a top channel) makes a scope. The
//! scope holds the counters of that entity and of everything under it, all
//! on one core. Its mailbox is the only thing other threads touch: a reader
//! posts the ids it wants and waits; the scope's pump task, on the owning
//! core, reads the counters and posts the answer. Nothing is published
//! unless someone asks.

use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::rc::{Rc, Weak};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::task::{Context, Poll, Waker};

use super::counters::{
    CallCounters, CallStats, Clock, ConnectivityState, SocketCounters, SocketStats,
};
use super::trace::{ChannelTrace, Severity, Trace, TraceChild};
use super::{Channelz, EntityRef, Kind, NewEntry, Security};
use crate::rt;

/// What a pump reports for one entity.
#[derive(Debug, Clone)]
pub(super) enum Stats {
    Calls(CallStats, ConnectivityState, ChannelTrace),
    Socket(SocketStats),
}

/// One reader's request: the ids it wants, and where to put the answer.
struct Ask {
    ids: Vec<u64>,
    reply: Arc<Reply>,
}

#[derive(Default)]
struct MailboxState {
    asks: Vec<Ask>,
    pump: Option<Waker>,
    closed: bool,
}

/// Where readers on any thread leave requests for one scope.
#[derive(Default)]
pub(super) struct Mailbox(Mutex<MailboxState>);

impl Mailbox {
    fn lock(&self) -> MutexGuard<'_, MailboxState> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Asks for the stats of `ids`. A closed scope answers at once, with
    /// nothing.
    pub(super) fn ask(&self, ids: Vec<u64>) -> Arc<Reply> {
        let reply = Arc::new(Reply::default());
        let mut state = self.lock();
        if state.closed {
            drop(state);
            reply.fill(HashMap::new());
            return reply;
        }
        state.asks.push(Ask {
            ids,
            reply: reply.clone(),
        });
        let pump = state.pump.take();
        drop(state);
        if let Some(pump) = pump {
            pump.wake();
        }
        reply
    }

    /// No more answers: answers what is waiting with nothing and stops the
    /// pump.
    fn close(&self) {
        let mut state = self.lock();
        state.closed = true;
        let asks = std::mem::take(&mut state.asks);
        let pump = state.pump.take();
        drop(state);
        for ask in asks {
            ask.reply.fill(HashMap::new());
        }
        if let Some(pump) = pump {
            pump.wake();
        }
    }

    /// The asks waiting, or `None` once closed.
    fn poll_asks(&self, cx: &mut Context<'_>) -> Poll<Option<Vec<Ask>>> {
        let mut state = self.lock();
        if state.closed {
            return Poll::Ready(None);
        }
        if state.asks.is_empty() {
            state.pump = Some(cx.waker().clone());
            return Poll::Pending;
        }
        Poll::Ready(Some(std::mem::take(&mut state.asks)))
    }
}

#[derive(Default)]
struct ReplyState {
    answer: Option<HashMap<u64, Stats>>,
    waker: Option<Waker>,
}

/// The answer to one ask, filled on the owning core.
#[derive(Default)]
pub(super) struct Reply(Mutex<ReplyState>);

impl Reply {
    fn fill(&self, answer: HashMap<u64, Stats>) {
        let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
        state.answer = Some(answer);
        let waker = state.waker.take();
        drop(state);
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    /// Waits for the answer.
    pub(super) async fn wait(&self) -> HashMap<u64, Stats> {
        poll_fn(|cx| {
            let mut state = self.0.lock().unwrap_or_else(PoisonError::into_inner);
            match state.answer.take() {
                Some(answer) => Poll::Ready(answer),
                None => {
                    state.waker = Some(cx.waker().clone());
                    Poll::Pending
                }
            }
        })
        .await
    }
}

/// How a scope reads one entity's counters.
enum Probe {
    Calls(Rc<CallCounters>, Rc<StateSource>, Rc<Trace>),
    Socket(Rc<SocketCounters>),
}

enum Source {
    Fixed(ConnectivityState),
    From(Box<dyn Fn() -> ConnectivityState>),
}

/// Where a channel's connectivity state comes from.
struct StateSource(RefCell<Source>);

impl StateSource {
    fn fixed(state: ConnectivityState) -> Rc<Self> {
        Rc::new(StateSource(RefCell::new(Source::Fixed(state))))
    }

    fn get(&self) -> ConnectivityState {
        match &*self.0.borrow() {
            Source::Fixed(state) => *state,
            Source::From(state) => state(),
        }
    }
}

/// The entities of one top-level entity, on its core.
struct Scope {
    channelz: Channelz,
    mailbox: Arc<Mailbox>,
    probes: RefCell<HashMap<u64, Probe>>,
}

impl Scope {
    /// A new scope, with its pump running on this core.
    fn start(channelz: &Channelz) -> Rc<Scope> {
        let scope = Rc::new(Scope {
            channelz: channelz.clone(),
            mailbox: Arc::default(),
            probes: RefCell::default(),
        });
        rt::spawn(pump(Rc::downgrade(&scope), scope.mailbox.clone())).detach();
        scope
    }

    fn read(&self, id: u64) -> Option<Stats> {
        Some(match self.probes.borrow().get(&id)? {
            Probe::Calls(calls, state, trace) => {
                Stats::Calls(calls.stats(), state.get(), trace.snapshot(&Clock::now()))
            }
            Probe::Socket(socket) => Stats::Socket(socket.stats()),
        })
    }
}

impl Drop for Scope {
    fn drop(&mut self) {
        self.mailbox.close();
    }
}

/// Answers a scope's asks until the scope is gone.
async fn pump(scope: Weak<Scope>, mailbox: Arc<Mailbox>) {
    // Closes the mailbox if the runtime drops this task first.
    struct CloseOnDrop(Arc<Mailbox>);
    impl Drop for CloseOnDrop {
        fn drop(&mut self) {
            self.0.close();
        }
    }
    let _close = CloseOnDrop(mailbox.clone());
    while let Some(asks) = poll_fn(|cx| mailbox.poll_asks(cx)).await {
        let Some(scope) = scope.upgrade() else {
            return;
        };
        for ask in asks {
            let answer = ask
                .ids
                .iter()
                .filter_map(|&id| Some((id, scope.read(id)?)))
                .collect();
            ask.reply.fill(answer);
        }
    }
}

/// One registered entity: removed from channelz when dropped.
struct Node {
    id: u64,
    name: String,
    scope: Rc<Scope>,
}

impl Node {
    fn add(scope: &Rc<Scope>, entry: NewEntry, probe: Probe) -> Node {
        let name = entry.name.clone();
        let id = scope.channelz.add(entry, scope.mailbox.clone());
        scope.probes.borrow_mut().insert(id, probe);
        Node {
            id,
            name,
            scope: scope.clone(),
        }
    }

    fn entity(&self) -> EntityRef {
        EntityRef {
            id: self.id,
            name: self.name.clone(),
        }
    }

    fn socket(&self, local: Option<SocketAddr>, remote: Option<SocketAddr>) -> SocketNode {
        let counters = Rc::new(SocketCounters::default());
        let name = remote.map(|remote| remote.to_string()).unwrap_or_default();
        let entry = NewEntry::new(
            Kind::Socket,
            Some(self.id),
            name,
            String::new(),
            local,
            remote,
        );
        SocketNode {
            node: Node::add(&self.scope, entry, Probe::Socket(counters.clone())),
            counters,
        }
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        self.scope.probes.borrow_mut().remove(&self.id);
        self.scope.channelz.remove(self.id);
    }
}

impl fmt::Debug for Node {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.id.to_string())
    }
}

/// A server, as channelz sees it. Made by [`Channelz::server`]; removed
/// from channelz when dropped.
///
/// [`Server::channelz`](crate::transport::Server::channelz) makes one for
/// each core a server serves on: applications only need this for servers
/// of their own.
pub struct ServerNode {
    node: Node,
    calls: Rc<CallCounters>,
    trace: Rc<Trace>,
}

impl fmt::Debug for ServerNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ServerNode")
            .field("id", &self.node.id)
            .finish_non_exhaustive()
    }
}

impl ServerNode {
    pub(super) fn new(channelz: &Channelz, name: String) -> Self {
        let scope = Scope::start(channelz);
        let calls = Rc::new(CallCounters::default());
        let trace = Rc::new(Trace::new());
        trace.add(Severity::Info, "Server created".into(), None);
        let entry = NewEntry::new(Kind::Server, None, name, String::new(), None, None);
        let probe = Probe::Calls(
            calls.clone(),
            StateSource::fixed(ConnectivityState::Ready),
            trace.clone(),
        );
        ServerNode {
            node: Node::add(&scope, entry, probe),
            calls,
            trace,
        }
    }

    /// The server's channelz id.
    pub fn id(&self) -> u64 {
        self.node.id
    }

    /// The server's call counters.
    pub fn calls(&self) -> &CallCounters {
        &self.calls
    }

    pub(crate) fn calls_rc(&self) -> &Rc<CallCounters> {
        &self.calls
    }

    /// Adds an event to the server's trace.
    pub fn trace(&self, severity: Severity, description: impl Into<String>) {
        self.trace.add(severity, description.into(), None);
    }

    /// Registers a socket the server listens on.
    pub fn listen_socket(&self, local: Option<SocketAddr>) -> SocketNode {
        let name = local.map(|local| local.to_string()).unwrap_or_default();
        let entry = NewEntry::new(
            Kind::ListenSocket,
            Some(self.node.id),
            name,
            String::new(),
            local,
            None,
        );
        let counters = Rc::new(SocketCounters::default());
        SocketNode {
            node: Node::add(&self.node.scope, entry, Probe::Socket(counters.clone())),
            counters,
        }
    }

    /// Registers a connection the server accepted.
    pub fn socket(&self, local: Option<SocketAddr>, remote: Option<SocketAddr>) -> SocketNode {
        self.node.socket(local, remote)
    }
}

fn state_name(state: ConnectivityState) -> &'static str {
    match state {
        ConnectivityState::Unknown => "UNKNOWN",
        ConnectivityState::Idle => "IDLE",
        ConnectivityState::Connecting => "CONNECTING",
        ConnectivityState::Ready => "READY",
        ConnectivityState::TransientFailure => "TRANSIENT_FAILURE",
        ConnectivityState::Shutdown => "SHUTDOWN",
    }
}

/// A channel or subchannel, as channelz sees it. Made by
/// [`Channelz::channel`] or [`ChannelNode::subchannel`]; removed from
/// channelz when dropped.
pub struct ChannelNode {
    node: Node,
    kind: Kind,
    calls: Rc<CallCounters>,
    state: Rc<StateSource>,
    trace: Rc<Trace>,
    /// The parent's trace, which hears of this one's removal.
    parent: Option<Rc<Trace>>,
}

impl fmt::Debug for ChannelNode {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChannelNode")
            .field("id", &self.node.id)
            .finish_non_exhaustive()
    }
}

impl ChannelNode {
    fn add(scope: &Rc<Scope>, kind: Kind, parent: Option<&ChannelNode>, target: String) -> Self {
        let calls = Rc::new(CallCounters::default());
        let state = StateSource::fixed(ConnectivityState::Idle);
        let trace = Rc::new(Trace::new());
        let what = if kind == Kind::Subchannel {
            "Subchannel"
        } else {
            "Channel"
        };
        trace.add(Severity::Info, format!("{what} created"), None);
        let entry = NewEntry::new(
            kind,
            parent.map(|p| p.node.id),
            target.clone(),
            target,
            None,
            None,
        );
        let probe = Probe::Calls(calls.clone(), state.clone(), trace.clone());
        let node = ChannelNode {
            node: Node::add(scope, entry, probe),
            kind,
            calls,
            state,
            trace,
            parent: parent.map(|p| p.trace.clone()),
        };
        if let Some(parent) = parent {
            let child = node.as_child();
            parent.trace.add(
                Severity::Info,
                format!("Child {} created", what.to_lowercase()),
                Some(child),
            );
        }
        node
    }

    fn as_child(&self) -> TraceChild {
        if self.kind == Kind::Subchannel {
            TraceChild::Subchannel(self.node.entity())
        } else {
            TraceChild::Channel(self.node.entity())
        }
    }

    pub(super) fn new(channelz: &Channelz, target: String) -> Self {
        ChannelNode::add(&Scope::start(channelz), Kind::Channel, None, target)
    }

    /// The channel's channelz id.
    pub fn id(&self) -> u64 {
        self.node.id
    }

    /// The channel's call counters.
    pub fn calls(&self) -> &CallCounters {
        &self.calls
    }

    pub(crate) fn calls_rc(&self) -> &Rc<CallCounters> {
        &self.calls
    }

    /// Sets the connectivity state channelz reports, and traces the change.
    pub fn set_state(&self, state: ConnectivityState) {
        let before = std::mem::replace(&mut *self.state.0.borrow_mut(), Source::Fixed(state));
        if matches!(before, Source::Fixed(old) if old == state) {
            return;
        }
        let severity = if state == ConnectivityState::TransientFailure {
            Severity::Warning
        } else {
            Severity::Info
        };
        self.trace.add(
            severity,
            format!("Connectivity state changed to {}", state_name(state)),
            None,
        );
    }

    /// Has channelz ask `state` for the connectivity state each time it
    /// reports it. `state` runs on this core.
    pub fn state_from(&self, state: impl Fn() -> ConnectivityState + 'static) {
        *self.state.0.borrow_mut() = Source::From(Box::new(state));
    }

    /// Adds an event to the channel's trace.
    pub fn trace(&self, severity: Severity, description: impl Into<String>) {
        self.trace.add(severity, description.into(), None);
    }

    /// Registers a subchannel this channel balances over.
    pub fn subchannel(&self, target: impl Into<String>) -> ChannelNode {
        ChannelNode::add(
            &self.node.scope,
            Kind::Subchannel,
            Some(self),
            target.into(),
        )
    }

    /// Registers a channel nested under this one.
    pub fn channel(&self, target: impl Into<String>) -> ChannelNode {
        ChannelNode::add(&self.node.scope, Kind::Channel, Some(self), target.into())
    }

    /// Registers a connection of this (sub)channel.
    pub fn socket(&self, local: Option<SocketAddr>, remote: Option<SocketAddr>) -> SocketNode {
        self.node.socket(local, remote)
    }
}

impl Drop for ChannelNode {
    fn drop(&mut self) {
        if let Some(parent) = &self.parent {
            let what = if self.kind == Kind::Subchannel {
                "subchannel"
            } else {
                "channel"
            };
            parent.add(
                Severity::Info,
                format!("Child {what} deleted"),
                Some(self.as_child()),
            );
        }
    }
}

/// A socket (a connection, or a listening socket), as channelz sees it.
/// Removed from channelz when dropped.
#[derive(Debug)]
pub struct SocketNode {
    node: Node,
    counters: Rc<SocketCounters>,
}

impl SocketNode {
    /// The socket's channelz id.
    pub fn id(&self) -> u64 {
        self.node.id
    }

    /// The socket's counters.
    pub fn counters(&self) -> &SocketCounters {
        &self.counters
    }

    pub(crate) fn counters_rc(&self) -> &Rc<SocketCounters> {
        &self.counters
    }

    /// Records the socket's security: its TLS session.
    pub fn set_security(&self, security: Security) {
        self.node
            .scope
            .channelz
            .set_security(self.node.id, security);
    }
}
