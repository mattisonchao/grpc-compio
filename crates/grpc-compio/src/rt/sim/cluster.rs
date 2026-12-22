//! [`Cluster`]: gRPC server nodes on simulated machines.

use std::cell::RefCell;
use std::fmt;
use std::future::Future;
use std::ops::Index;
use std::rc::Rc;
use std::time::Duration;

use compio_sim::machine::{self, Machine};
use compio_sim::net::{self, Group};
use compio_sim::process::{self, Role};

use super::client::Client;
use super::node::{self, Node, NodeCx, NodeState};
use crate::client::Channel;
use crate::server::Router;

/// compio-sim's limits: datacenters in a simulation, machines in one.
const MAX_DATACENTERS: u32 = 256;
const MAX_MACHINES_PER_DATACENTER: usize = 254;

/// Why a [`Cluster`] couldn't start.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub enum ClusterError {
    /// The cluster was started outside a compio-sim simulation.
    #[error("a simulated cluster starts only inside a compio-sim simulation")]
    NotSimulated,
    /// [`ClusterBuilder::nodes`] was 0.
    #[error("a cluster needs at least one node")]
    NoNodes,
    /// [`ClusterBuilder::slots`] was 0.
    #[error("a node needs at least one slot")]
    NoSlots,
    /// [`ClusterBuilder::port`] was 0: clients need a known port.
    #[error("the nodes need a port to serve on, not 0")]
    NoPort,
    /// [`ClusterBuilder::datacenters`] was 0 or more than compio-sim's 256.
    #[error("a cluster needs between 1 and 256 datacenters, not {0}")]
    Datacenters(u32),
    /// More nodes per datacenter than compio-sim's 254 machines.
    #[error("{nodes} nodes over {datacenters} datacenters put more than 254 machines in one")]
    TooManyNodes {
        /// The nodes asked for.
        nodes: usize,
        /// The datacenters asked for.
        datacenters: u32,
    },
    /// [`ClusterBuilder::name`] can't name machines and DNS hosts.
    #[error("{0:?} can't name nodes: use ASCII letters, digits and '-', starting with a letter")]
    InvalidName(String),
    /// Machines with the cluster's names exist already in this simulation,
    /// such as another cluster's of the same name.
    #[error("{0}-0 names a machine already: give each cluster a name of its own")]
    NameTaken(String),
}

/// Builds a [`Cluster`]: what [`Cluster::builder`] returns.
#[derive(Debug, Clone)]
#[must_use = "a builder does nothing until `start` is called"]
pub struct ClusterBuilder {
    nodes: usize,
    name: String,
    port: u16,
    slots: usize,
    datacenters: u32,
}

impl Default for ClusterBuilder {
    fn default() -> Self {
        Self {
            nodes: 3,
            name: "node".to_owned(),
            port: 50051,
            slots: 1,
            datacenters: 1,
        }
    }
}

impl ClusterBuilder {
    /// How many nodes the cluster has. Defaults to 3.
    pub fn nodes(mut self, nodes: usize) -> Self {
        self.nodes = nodes;
        self
    }

    /// The prefix of the nodes' names: node `i` and its machine are
    /// `<name>-<i>`, and that name resolves to the machine. Defaults to
    /// `node`.
    pub fn name(mut self, name: impl Into<String>) -> Self {
        self.name = name.into();
        self
    }

    /// The port every node serves on. Defaults to 50051.
    pub fn port(mut self, port: u16) -> Self {
        self.port = port;
        self
    }

    /// The slots of each node's process. Defaults to 1. With more, each
    /// slot builds its own router and serves it on the node's port with
    /// `SO_REUSEPORT`, as `PerSlotServer` does.
    pub fn slots(mut self, slots: usize) -> Self {
        self.slots = slots;
        self
    }

    /// Spreads the nodes over this many new datacenters, round-robin: node
    /// `i` goes to datacenter `i % datacenters`. Defaults to 1.
    pub fn datacenters(mut self, datacenters: u32) -> Self {
        self.datacenters = datacenters;
        self
    }

    fn check(&self) -> Result<(), ClusterError> {
        if !compio_sim::is_simulation() {
            return Err(ClusterError::NotSimulated);
        }
        if self.nodes == 0 {
            return Err(ClusterError::NoNodes);
        }
        if self.slots == 0 {
            return Err(ClusterError::NoSlots);
        }
        if self.port == 0 {
            return Err(ClusterError::NoPort);
        }
        if self.datacenters == 0 || self.datacenters > MAX_DATACENTERS {
            return Err(ClusterError::Datacenters(self.datacenters));
        }
        if self.nodes.div_ceil(self.datacenters as usize) > MAX_MACHINES_PER_DATACENTER {
            return Err(ClusterError::TooManyNodes {
                nodes: self.nodes,
                datacenters: self.datacenters,
            });
        }
        let mut chars = self.name.chars();
        let valid = chars.next().is_some_and(|c| c.is_ascii_alphabetic())
            && chars.all(|c| c.is_ascii_alphanumeric() || c == '-');
        if !valid {
            return Err(ClusterError::InvalidName(self.name.clone()));
        }
        Ok(())
    }

    /// Starts the cluster, and returns once every node serves.
    ///
    /// Each node is a process on a machine of its own. At every boot of a
    /// node, `factory` runs on each of its slots and builds the router that
    /// slot serves, so a restarted node starts from fresh memory (its disk
    /// keeps what was synced). The [`NodeCx`] says which node, slot and
    /// boot the router is for.
    ///
    /// Call it from the test body, outside any simulated process.
    pub async fn start<F, Fut>(self, factory: F) -> Result<Cluster, ClusterError>
    where
        F: Fn(NodeCx) -> Fut + 'static,
        Fut: Future<Output = Router> + 'static,
    {
        self.check()?;
        // A second cluster of the same name would share its DNS names.
        let first = format!("{}-0", self.name);
        if crate::rt::lookup_host(&first, self.port).await.is_ok() {
            return Err(ClusterError::NameTaken(self.name));
        }
        let datacenters: Vec<_> = (0..self.datacenters)
            .map(|_| machine::add_datacenter())
            .collect();
        let names: Rc<[String]> = (0..self.nodes)
            .map(|i| format!("{}-{i}", self.name))
            .collect();
        let factory = Rc::new(factory);
        let nodes: Vec<Node> = names
            .iter()
            .enumerate()
            .map(|(index, name)| {
                let datacenter = datacenters[index % datacenters.len()];
                let machine = machine::add(name.clone(), datacenter);
                let state = Rc::new(NodeState::new(
                    index,
                    names.clone(),
                    self.port,
                    self.slots,
                    machine,
                ));
                let main = node::main(state.clone(), factory.clone());
                let process = process::Builder::new(name.clone())
                    .machine(machine)
                    .cores(self.slots)
                    .spawn(main);
                state.set_process(process);
                Node(state)
            })
            .collect();
        for node in &nodes {
            node.serving().await;
        }
        Ok(Cluster {
            name: self.name,
            port: self.port,
            nodes,
            clients: Rc::default(),
        })
    }
}

/// gRPC server nodes, each a simulated process on a machine of its own,
/// started with [`Cluster::builder`].
///
/// The test drives the faults: crash, restart, power loss, a wiped disk or
/// a graceful shutdown on a [`Node`]; partitions and latency between
/// nodes, clients and the test body here. `cluster[i]` is node `i`.
///
/// It lives for one simulation: build it in the test body.
pub struct Cluster {
    name: String,
    port: u16,
    nodes: Vec<Node>,
    clients: Rc<RefCell<Vec<Machine>>>,
}

impl fmt::Debug for Cluster {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Cluster")
            .field("name", &self.name)
            .field("port", &self.port)
            .field("nodes", &self.nodes)
            .finish()
    }
}

impl Index<usize> for Cluster {
    type Output = Node;

    fn index(&self, index: usize) -> &Node {
        &self.nodes[index]
    }
}

impl Cluster {
    /// A builder with the defaults: 3 nodes named `node-0` to `node-2`,
    /// one slot each, serving on port 50051, in one datacenter.
    pub fn builder() -> ClusterBuilder {
        ClusterBuilder::default()
    }

    /// The number of nodes.
    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    /// Whether the cluster has no nodes; never, as a cluster has at least
    /// one.
    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// Node `index`, or `None` past the last. `cluster[index]` panics
    /// instead.
    pub fn node(&self, index: usize) -> Option<&Node> {
        self.nodes.get(index)
    }

    /// Every node, by index.
    pub fn nodes(&self) -> &[Node] {
        &self.nodes
    }

    /// The port the nodes serve on.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// A channel to node `index` alone, or `None` past the last node. It
    /// connects on its first call.
    pub fn channel(&self, index: usize) -> Option<Channel> {
        self.node(index).map(Node::channel)
    }

    /// A channel to every node, round-robin: calls take the ready nodes in
    /// turn.
    pub fn channel_all(&self) -> Channel {
        Channel::balance_list(
            self.nodes
                .iter()
                .map(|node| node.0.endpoint_of(node.name())),
        )
    }

    /// Cuts the network between `a` and `b`, both ways: nodes (`&cluster[i]`),
    /// [clients](Client), machines or any `compio_sim::net::Group`. TCP
    /// waits, as retransmissions would, until the partition heals.
    pub fn partition(&self, a: impl Into<Group>, b: impl Into<Group>) {
        net::partition(a, b);
    }

    /// Restores the network between `a` and `b`; what the partition held
    /// arrives, in order.
    pub fn heal(&self, a: impl Into<Group>, b: impl Into<Group>) {
        net::heal(a, b);
    }

    /// Cuts `node` off from every other machine and from the test body.
    pub fn isolate(&self, node: &Node) {
        net::partition(node, Group::all());
    }

    /// Cuts `node` off from the clients: the test body and the
    /// [clients spawned so far](Self::spawn_client). The nodes still reach
    /// it.
    pub fn isolate_from_clients(&self, node: &Node) {
        let clients = Group::outside().and(self.clients.borrow().clone());
        net::partition(node, clients);
    }

    /// Adds `extra` latency to every packet between `a` and `b`, both ways,
    /// until [`heal_all`](Self::heal_all).
    pub fn add_latency(&self, a: impl Into<Group>, b: impl Into<Group>, extra: Duration) {
        net::add_latency(a, b, extra);
    }

    /// Ends every network fault: partitions heal, latency goes.
    pub fn heal_all(&self) {
        net::heal_all();
    }

    /// Runs `future` once, as a client in a process of its own on a new
    /// machine named `name`, so the network can be cut between it and the
    /// nodes. The process is a tester: compio-sim's fault workloads don't
    /// kill it.
    ///
    /// Build its channels inside `future`, so their connections belong to
    /// the client's machine.
    pub fn spawn_client<T: 'static>(
        &self,
        name: impl Into<String>,
        future: impl Future<Output = T> + 'static,
    ) -> Client<T> {
        let client = Client::spawn(process::Builder::new(name).role(Role::Tester), future);
        self.clients.borrow_mut().push(client.machine());
        client
    }
}
