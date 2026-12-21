//! A node of a simulated [`Cluster`](super::Cluster): its handle for the
//! test, the context its factory sees, and what its process runs at every
//! boot.

use std::cell::{Cell, OnceCell, RefCell};
use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::pin::Pin;
use std::rc::Rc;
use std::time::Duration;

use compio_sim::machine::{self, Machine};
use compio_sim::net::Group;
use compio_sim::process::{self, Process};
use http::Uri;

use super::serving::serve_on;
use super::signal::{Changes, Signal};
use crate::client::{Channel, Endpoint};
use crate::rt::{self, Elapsed};
use crate::server::Router;

/// What a node's process runs at every boot.
pub(super) type Main = Box<dyn Fn() -> Pin<Box<dyn Future<Output = ()>>>>;

/// The state of a node, shared by its [`Node`] handles, its [`NodeCx`]s and
/// the tasks of its process.
pub(super) struct NodeState {
    index: usize,
    /// Every node's name, by index.
    names: Rc<[String]>,
    port: u16,
    cores: usize,
    machine: Machine,
    process: OnceCell<Process>,
    /// How many times the process has booted.
    boots: Cell<u32>,
    /// The cores of the current boot that are listening.
    listening: Cell<usize>,
    /// The cores of the current boot that are still serving.
    running: Cell<usize>,
    /// Stops the current boot's servers gracefully.
    stop: RefCell<Signal>,
    changes: Changes,
}

impl NodeState {
    pub(super) fn new(
        index: usize,
        names: Rc<[String]>,
        port: u16,
        cores: usize,
        machine: Machine,
    ) -> Self {
        Self {
            index,
            names,
            port,
            cores,
            machine,
            process: OnceCell::new(),
            boots: Cell::new(0),
            listening: Cell::new(0),
            running: Cell::new(0),
            stop: RefCell::default(),
            changes: Changes::default(),
        }
    }

    pub(super) fn set_process(&self, process: Process) {
        let _ = self.process.set(process);
    }

    fn name(&self) -> &str {
        &self.names[self.index]
    }

    fn uri_of(&self, name: &str) -> Uri {
        // Cluster names are checked when the cluster starts.
        Uri::try_from(format!("http://{name}:{}", self.port))
            .expect("a node's name and port make a URI")
    }

    pub(super) fn endpoint_of(&self, name: &str) -> Endpoint {
        Endpoint::try_from(self.uri_of(name)).expect("a node's URI makes an endpoint")
    }

    fn process(&self) -> Process {
        *self
            .process
            .get()
            .expect("a node's process starts with the cluster")
    }

    fn is_up(&self) -> bool {
        process::is_alive(self.process())
    }

    fn is_serving(&self) -> bool {
        self.is_up() && self.listening.get() == self.cores && self.running.get() == self.cores
    }
}

/// The `main` of a node's process: at every boot, `factory` builds a router
/// on each core, which serves on the node's port until the node shuts down.
pub(super) fn main<F, Fut>(state: Rc<NodeState>, factory: Rc<F>) -> Main
where
    F: Fn(NodeCx) -> Fut + 'static,
    Fut: Future<Output = Router> + 'static,
{
    Box::new(move || {
        let boot = state.boots.get();
        state.boots.set(boot + 1);
        state.listening.set(0);
        state.running.set(state.cores);
        let stop = Signal::default();
        *state.stop.borrow_mut() = stop.clone();
        state.changes.notify();
        let (state, factory) = (state.clone(), factory.clone());
        Box::pin(async move {
            let others: Vec<_> = (1..state.cores)
                .map(|core| {
                    let serving =
                        serve_core(state.clone(), factory.clone(), core, boot, stop.clone());
                    process::spawn_on_core(core, serving)
                })
                .collect();
            serve_core(state, factory, 0, boot, stop).await;
            for core in others {
                // A core that panicked has failed the simulation already.
                let _ = core.await;
            }
        })
    })
}

/// Builds core `core`'s router for boot `boot` and serves it on the node's
/// port until `stop`.
async fn serve_core<F, Fut>(
    state: Rc<NodeState>,
    factory: Rc<F>,
    core: usize,
    boot: u32,
    stop: Signal,
) where
    F: Fn(NodeCx) -> Fut,
    Fut: Future<Output = Router>,
{
    let current = |state: &NodeState| state.boots.get() == boot + 1;
    let router = factory(NodeCx {
        state: state.clone(),
        core,
        boot,
    })
    .await;
    let who = format!("node {} (core {core})", state.name());
    let listening = || {
        if current(&state) {
            state.listening.set(state.listening.get() + 1);
            state.changes.notify();
        }
    };
    let stopped = || {
        if current(&state) {
            state.running.set(state.running.get() - 1);
            state.changes.notify();
        }
    };
    let reuse_port = state.cores > 1;
    serve_on(
        &who,
        state.port,
        reuse_port,
        router,
        stop.wait(),
        listening,
        stopped,
    )
    .await;
}

/// A node of a [`Cluster`](super::Cluster): a simulated process, with one
/// core or more, on a machine of its own, serving gRPC on the cluster's
/// port. A cheap handle; clones refer to the same node.
///
/// The machine is named like the node, `<cluster>-<index>`, and that name
/// resolves to it.
#[derive(Clone)]
pub struct Node(pub(super) Rc<NodeState>);

impl fmt::Debug for Node {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Node")
            .field("name", &self.name())
            .field("addr", &self.addr())
            .field("boots", &self.boots())
            .finish()
    }
}

impl Node {
    /// The node's index in its cluster, from 0.
    pub fn index(&self) -> usize {
        self.0.index
    }

    /// The node's name, which is also its machine's: `<cluster>-<index>`.
    pub fn name(&self) -> &str {
        self.0.name()
    }

    /// The address the node serves on: its machine's address and the
    /// cluster's port.
    pub fn addr(&self) -> SocketAddr {
        SocketAddr::new(self.0.machine.ip(), self.0.port)
    }

    /// `http://<name>:<port>`, which resolves to [`addr`](Self::addr).
    pub fn uri(&self) -> Uri {
        self.0.uri_of(self.name())
    }

    /// A channel to this node alone. It connects on its first call.
    pub fn channel(&self) -> Channel {
        self.0.endpoint_of(self.name()).connect_lazy()
    }

    /// The node's machine.
    pub fn machine(&self) -> Machine {
        self.0.machine
    }

    /// The node's process.
    pub fn process(&self) -> Process {
        self.0.process()
    }

    /// How many times the node's process has booted: 1 once the cluster has
    /// started, one more per restart.
    pub fn boots(&self) -> u32 {
        self.0.boots.get()
    }

    /// Whether the node's process is up. It may still be building its
    /// routers or binding; [`is_serving`](Self::is_serving) says when it
    /// serves.
    pub fn is_up(&self) -> bool {
        self.0.is_up()
    }

    /// Whether the node is up and every one of its cores is listening and
    /// serving.
    pub fn is_serving(&self) -> bool {
        self.0.is_serving()
    }

    /// Waits until the node [is serving](Self::is_serving). It waits for as
    /// long as the node is down, so restart it first.
    pub async fn serving(&self) {
        let state = self.0.clone();
        self.0.changes.until(move || state.is_serving()).await;
    }

    /// Crashes the node's process: its tasks are dropped and its sockets
    /// close as the operating system closes a dead process's sockets. The
    /// machine and its disk stay up. It stays down until
    /// [`restart`](Self::restart).
    pub fn kill(&self) {
        process::kill(self.process());
    }

    /// Crashes the node's process if it is up, then boots it again: the
    /// cluster's factory builds fresh routers. Does nothing until the
    /// machine is powered on if it is off. [`serving`](Self::serving) waits
    /// for the new boot to serve.
    pub fn restart(&self) {
        process::restart(self.process());
    }

    /// Cuts the machine's power: the process dies, the machine's sockets
    /// vanish without a FIN or a reset (peers keep half-open connections),
    /// and its disk loses what wasn't synced. It stays off until
    /// [`power_on`](Self::power_on).
    pub fn power_off(&self) {
        machine::kill(self.machine());
    }

    /// Powers the machine on and boots the node, if the machine is off.
    pub fn power_on(&self) {
        if !machine::is_up(self.machine()) {
            machine::reboot(self.machine());
        }
    }

    /// Replaces the machine's disk with an empty one, as when a failed
    /// machine is swapped for a new one: the power goes off first, and the
    /// machine stays off until [`power_on`](Self::power_on).
    pub fn wipe(&self) {
        machine::wipe(self.machine());
    }

    /// Shuts the node down gracefully, then keeps it down: its servers stop
    /// accepting, send GOAWAY and wait for the calls in flight to end, for
    /// up to `grace`. Then the process stops, whatever is left, as a crash
    /// would. Returns [`Elapsed`] if calls were still in flight after
    /// `grace`.
    ///
    /// [`restart`](Self::restart) boots it again.
    pub async fn shutdown(&self, grace: Duration) -> Result<(), Elapsed> {
        if !self.is_up() {
            return Ok(());
        }
        self.0.stop.borrow().fire();
        let state = self.0.clone();
        let drained = rt::timeout(
            grace,
            self.0.changes.until(move || state.running.get() == 0),
        )
        .await;
        self.kill();
        drained
    }
}

impl From<&Node> for Group {
    fn from(node: &Node) -> Self {
        node.machine().into()
    }
}

impl From<Node> for Group {
    fn from(node: Node) -> Self {
        node.machine().into()
    }
}

impl From<&Node> for Machine {
    fn from(node: &Node) -> Self {
        node.machine()
    }
}

impl From<Node> for Machine {
    fn from(node: Node) -> Self {
        node.machine()
    }
}

impl From<&Node> for SocketAddr {
    fn from(node: &Node) -> Self {
        node.addr()
    }
}

impl From<Node> for SocketAddr {
    fn from(node: Node) -> Self {
        node.addr()
    }
}

/// What a [`Cluster`](super::Cluster)'s factory knows about the node it
/// builds a router for. The factory runs at every boot of the node, once
/// per core.
#[derive(Clone)]
pub struct NodeCx {
    state: Rc<NodeState>,
    core: usize,
    boot: u32,
}

impl fmt::Debug for NodeCx {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NodeCx")
            .field("name", &self.name())
            .field("core", &self.core)
            .field("boot", &self.boot)
            .finish()
    }
}

impl NodeCx {
    /// The node's index in its cluster, from 0.
    pub fn index(&self) -> usize {
        self.state.index
    }

    /// The node's name, `<cluster>-<index>`.
    pub fn name(&self) -> &str {
        self.state.name()
    }

    /// The address the node serves on.
    pub fn addr(&self) -> SocketAddr {
        SocketAddr::new(self.state.machine.ip(), self.state.port)
    }

    /// The names of every node of the cluster, this one included, by index.
    pub fn peers(&self) -> &[String] {
        &self.state.names
    }

    /// `http://<name>:<port>` of node `index`, or `None` past the last node.
    pub fn peer_uri(&self, index: usize) -> Option<Uri> {
        self.state
            .names
            .get(index)
            .map(|name| self.state.uri_of(name))
    }

    /// The core the router is for, from 0.
    pub fn core(&self) -> usize {
        self.core
    }

    /// Which boot of the node this is: 0 for the first, one more per
    /// restart. The node's memory is fresh at every boot; its disk keeps
    /// what was synced.
    pub fn boot(&self) -> u32 {
        self.boot
    }

    /// The node's machine.
    pub fn machine(&self) -> Machine {
        self.state.machine
    }
}
