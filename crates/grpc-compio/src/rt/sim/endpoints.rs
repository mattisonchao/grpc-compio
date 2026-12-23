//! [`Endpoints`]: a fake resolver whose endpoints a test changes mid-run.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::net::SocketAddr;
use std::rc::Rc;

use super::signal::Changes;
use crate::Status;
use crate::client::__internal::{NameResolver, ResolvedEndpoint, ResolverUpdate};
use crate::client::lb::Policy;
use crate::client::service_config::{ServiceConfig, ServiceConfigError};
use crate::client::{Channel, Endpoint};

/// What the resolver answers.
#[derive(Default)]
struct State {
    /// The endpoints, by address, with their weights, in the order added.
    endpoints: RefCell<Vec<(SocketAddr, u32)>>,
    /// Set by [`Endpoints::fail`]: resolutions fail with it until the
    /// endpoints change again.
    failure: RefCell<Option<String>>,
    /// Counts changes, so each resolver sees each one once.
    version: Cell<u64>,
    changes: Changes,
}

/// A fake resolver for simulated tests: the endpoints a channel balances
/// over, which the test sets, adds to, removes from, reweights or fails
/// while calls run. Every change reaches every channel built from it.
/// Clones share the endpoints.
///
/// ```
/// use grpc_compio::rt::sim::{Cluster, Endpoints};
/// use grpc_compio::rt;
/// # use grpc_compio::server::Server;
/// # use grpc_compio::server::{Call, NamedService, Service};
/// # use grpc_compio::Status;
/// # struct Kv;
/// # impl NamedService for Kv { const NAME: &'static str = "kv.Kv"; }
/// # impl Service for Kv { async fn call(&self, _: Call) -> Status { Status::ok("") } }
///
/// # fn main() {
/// rt::test(|| async {
///     let cluster = Cluster::builder()
///         .nodes(3)
///         .start(|_| async { Server::builder().add_service(Kv) })
///         .await
///         .unwrap();
///     let endpoints = Endpoints::new();
///     endpoints.set([(&cluster[0], 1), (&cluster[1], 1)]);
///     let _channel = endpoints
///         .channel(r#"{"loadBalancingConfig": [{"round_robin": {}}]}"#)
///         .unwrap();
///     // Mid-run: node 2 joins, node 0 leaves.
///     endpoints.add(&cluster[2], 1);
///     endpoints.remove(&cluster[0]);
/// });
/// # }
/// ```
///
/// Weights reach the policies that read endpoint weights, such as
/// `ring_hash`; `weighted_round_robin` weighs endpoints by their load
/// reports instead, as in gRPC.
#[derive(Clone, Default)]
pub struct Endpoints(Rc<State>);

impl fmt::Debug for Endpoints {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Endpoints")
            .field("endpoints", &self.0.endpoints.borrow())
            .field("failure", &self.0.failure.borrow())
            .finish()
    }
}

impl Endpoints {
    /// No endpoints yet.
    pub fn new() -> Self {
        Self::default()
    }

    fn changed(&self) {
        self.0.version.set(self.0.version.get() + 1);
        self.0.changes.notify();
    }

    fn edit<T>(&self, f: impl FnOnce(&mut Vec<(SocketAddr, u32)>) -> T) -> T {
        let result = f(&mut self.0.endpoints.borrow_mut());
        self.0.failure.take();
        self.changed();
        result
    }

    /// Replaces the endpoints: each a cluster `Node` or an address, with
    /// its weight.
    pub fn set<A: Into<SocketAddr>>(&self, endpoints: impl IntoIterator<Item = (A, u32)>) {
        let endpoints: Vec<_> = endpoints.into_iter().map(|(a, w)| (a.into(), w)).collect();
        self.edit(|list| *list = endpoints);
    }

    /// Adds an endpoint, or reweights it if it is there already.
    pub fn add(&self, endpoint: impl Into<SocketAddr>, weight: u32) {
        let addr = endpoint.into();
        self.edit(|list| match list.iter_mut().find(|(a, _)| *a == addr) {
            Some(entry) => entry.1 = weight,
            None => list.push((addr, weight)),
        });
    }

    /// Removes an endpoint. `false` if it wasn't there.
    pub fn remove(&self, endpoint: impl Into<SocketAddr>) -> bool {
        let addr = endpoint.into();
        self.edit(|list| {
            let before = list.len();
            list.retain(|(a, _)| *a != addr);
            list.len() != before
        })
    }

    /// Gives an endpoint a new weight. `false` if it isn't there.
    pub fn reweight(&self, endpoint: impl Into<SocketAddr>, weight: u32) -> bool {
        let addr = endpoint.into();
        self.edit(|list| match list.iter_mut().find(|(a, _)| *a == addr) {
            Some(entry) => {
                entry.1 = weight;
                true
            }
            None => false,
        })
    }

    /// Makes resolutions fail `UNAVAILABLE` with `message`, as a resolver
    /// that lost its source does, until the endpoints change again. The
    /// channels keep the endpoints they had.
    pub fn fail(&self, message: impl Into<String>) {
        *self.0.failure.borrow_mut() = Some(message.into());
        self.changed();
    }

    /// The endpoints now, with their weights.
    pub fn current(&self) -> Vec<(SocketAddr, u32)> {
        self.0.endpoints.borrow().clone()
    }

    /// A resolver that follows these endpoints, for
    /// `Channel::balance_with` and the like.
    pub fn resolver(&self) -> EndpointsResolver {
        EndpointsResolver {
            endpoints: self.clone(),
            seen: None,
        }
    }

    /// A channel over these endpoints, with the load-balancing policy of
    /// `config`, a service config such as
    /// `{"loadBalancingConfig": [{"round_robin": {}}]}`.
    pub fn channel(&self, config: &str) -> Result<Channel, ServiceConfigError> {
        let config: ServiceConfig = config.parse()?;
        let policy = Policy::from_service_config(&config)?;
        let template = Endpoint::from_static("http://sim-endpoints");
        Ok(Channel::balance_with(template, self.resolver(), policy))
    }
}

/// The resolver of [`Endpoints::resolver`]: it answers with the endpoints
/// at once, then at every change.
#[derive(Debug)]
pub struct EndpointsResolver {
    endpoints: Endpoints,
    /// The version last answered.
    seen: Option<u64>,
}

impl NameResolver for EndpointsResolver {
    async fn next(&mut self) -> Result<ResolverUpdate, Status> {
        let state = self.endpoints.0.clone();
        let seen = self.seen;
        state
            .changes
            .until(|| seen != Some(state.version.get()))
            .await;
        self.seen = Some(state.version.get());
        if let Some(message) = state.failure.borrow().clone() {
            return Err(Status::unavailable(message));
        }
        let endpoints: Vec<_> = state
            .endpoints
            .borrow()
            .iter()
            .map(|&(addr, weight)| {
                let mut endpoint = ResolvedEndpoint::new([addr]);
                endpoint.weight = weight;
                endpoint
            })
            .collect();
        Ok(ResolverUpdate::new(endpoints))
    }

    fn resolve_now(&mut self) {
        // Nothing to ask: every change is answered as it happens.
    }
}
