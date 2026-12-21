//! Name resolution: where the servers behind a balanced channel are.
//!
//! A [`Resolver`] (or the simpler [`NameResolver`]) reports the
//! [`ResolvedEndpoint`]s a channel balances across, in [`ResolverUpdate`]s.
//! [`StaticResolver`], [`DnsResolver`] and [`ManualResolver`] are built in.
//! A channel target names its resolver by scheme ([`TargetUri`]); the
//! [`ResolverRegistry`] maps schemes to [`ResolverBuilder`]s.

use crate::util::later;
use std::cell::RefCell;
use std::fmt;
use std::future::{Future, poll_fn};
#[cfg(feature = "dns-records")]
use std::net::IpAddr;
use std::net::SocketAddr;
use std::rc::Rc;
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

use super::config_selector::ConfigSelector;
use super::lb::Attributes;
pub use super::registry::{
    BoxResolver, DEFAULT_PORT, Resolution, ResolverBuilder, ResolverRegistry, TargetUri,
};
use crate::{Status, rt};

mod dns;
#[cfg(feature = "dns-records")]
pub(crate) mod dns_records;
mod manual;

pub use self::dns::*;
pub use self::manual::*;

/// Produces the addresses of the servers a balanced channel spreads calls
/// across, and updates to them.
///
/// A channel made with [`Channel::balance_with`](super::Channel::balance_with)
/// calls [`next`](Resolver::next) in a loop on its own task and hands each list to its load-balancing policy, which connects to
/// new addresses and drops the ones that are gone. Implement it to find
/// servers in a registry such as Kubernetes or Consul.
///
/// The channel may drop a pending `next` to call
/// [`resolve_now`](Resolver::resolve_now), so `next` must be cancel safe:
/// dropping it must not lose an update.
pub trait Resolver: 'static {
    /// Waits for the next address list. The first call returns as soon as
    /// one is known. An error fails calls with `Unavailable` until a list
    /// arrives; an empty list does too.
    fn next(&mut self) -> impl Future<Output = Result<Vec<SocketAddr>, std::io::Error>>;

    /// A connection failed: look again soon if the resolver can. The next
    /// call to [`next`](Resolver::next) follows. Does nothing by default.
    fn resolve_now(&mut self) {}
}

/// A fixed list of addresses.
///
/// ```
/// # use grpc_compio::client::resolver::StaticResolver;
/// let resolver = StaticResolver::new([
///     "10.0.0.1:50051".parse().unwrap(),
///     "10.0.0.2:50051".parse().unwrap(),
/// ]);
/// ```
#[derive(Debug, Clone)]
pub struct StaticResolver {
    addresses: Option<Vec<SocketAddr>>,
}

impl StaticResolver {
    /// A resolver that produces `addresses` once.
    pub fn new(addresses: impl IntoIterator<Item = SocketAddr>) -> Self {
        StaticResolver {
            addresses: Some(addresses.into_iter().collect()),
        }
    }
}

impl Resolver for StaticResolver {
    async fn next(&mut self) -> Result<Vec<SocketAddr>, std::io::Error> {
        match self.addresses.take() {
            Some(addresses) => Ok(addresses),
            None => std::future::pending().await,
        }
    }
}

/// What a [`NameResolver`] found: the endpoints, and optionally a service
/// config and a config selector for the channel.
#[derive(Clone, Default)]
#[non_exhaustive]
pub struct ResolverUpdate {
    /// The endpoints. An empty list fails calls until one arrives.
    pub endpoints: Vec<ResolvedEndpoint>,
    /// A service config, as JSON. The channel uses all of it, as gRPC C++
    /// does: its load-balancing policy (looked up in the channel's
    /// [`Registry`](super::lb::Registry)), its method configs (timeouts,
    /// retry and hedging policies, wait-for-ready, message limits) and its
    /// retry throttling. Without one, the channel's own config applies. An
    /// invalid config is ignored in favour of the last valid one (with the
    /// config selector that came with it), or fails calls if there was none.
    pub service_config: Option<String>,
    /// What chooses each call's config, if the resolver has one (xDS does).
    pub config_selector: Option<Rc<dyn ConfigSelector>>,
    /// What the resolver says for the channel's policy rather than for one
    /// endpoint, such as the grpclb balancers
    /// ([`GrpclbBalancers`](super::lb::GrpclbBalancers)) of gRFC A26. The
    /// policy gets them in [`Update::attributes`](super::lb::Update::attributes).
    pub attributes: Attributes,
}

impl ResolverUpdate {
    /// An update with these endpoints and nothing else.
    pub fn new(endpoints: impl IntoIterator<Item = ResolvedEndpoint>) -> Self {
        ResolverUpdate {
            endpoints: endpoints.into_iter().collect(),
            ..Self::default()
        }
    }

    /// With this service config, in JSON.
    pub fn with_service_config(mut self, json: impl Into<String>) -> Self {
        self.service_config = Some(json.into());
        self
    }

    /// With this config selector.
    pub fn with_config_selector(mut self, selector: Rc<dyn ConfigSelector>) -> Self {
        self.config_selector = Some(selector);
        self
    }

    /// With `value` among its attributes, replacing one of the same type.
    pub fn with_attribute<T: 'static>(mut self, value: T) -> Self {
        self.attributes = self.attributes.with(value);
        self
    }
}

impl fmt::Debug for ResolverUpdate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResolverUpdate")
            .field("endpoints", &self.endpoints)
            .field("service_config", &self.service_config)
            .field("config_selector", &self.config_selector.is_some())
            .field("attributes", &self.attributes)
            .finish()
    }
}

/// One server, as a [`NameResolver`] found it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ResolvedEndpoint {
    /// Its addresses: one connection to the endpoint, at whichever answers
    /// first. Its subchannel races them with Happy Eyeballs (gRFC A61):
    /// families interleaved, the next attempt 250 ms after the last. The
    /// set identifies the endpoint: the same addresses in a new order keep
    /// its connection.
    pub addresses: Vec<SocketAddr>,
    /// Its weight (xDS: locality weight times endpoint weight).
    pub weight: u32,
    /// What ring_hash hashes it by; its first address by default.
    pub hash_key: Option<Rc<str>>,
    /// Its hierarchical path, for `priority` and `weighted_target` (xDS:
    /// the priority and locality it is in).
    pub path: Vec<Rc<str>>,
    /// What else policies should know of it, by type. Two the channel
    /// reads too: a `transport::TransportSecurity` (`tls`
    /// feature) secures the endpoint's connections with it, and a
    /// [`Proxy`](crate::client::Proxy) tunnels them through that proxy with
    /// `CONNECT` to the endpoint's address (gRFC A86).
    pub attributes: Attributes,
}

impl ResolvedEndpoint {
    /// An endpoint at `addresses`, of weight 1, with no path or attributes.
    pub fn new(addresses: impl IntoIterator<Item = SocketAddr>) -> Self {
        ResolvedEndpoint {
            addresses: addresses.into_iter().collect(),
            weight: 1,
            hash_key: None,
            path: Vec::new(),
            attributes: Attributes::default(),
        }
    }

    /// With this weight.
    pub fn with_weight(mut self, weight: u32) -> Self {
        self.weight = weight;
        self
    }

    /// With this hash key.
    pub fn with_hash_key(mut self, key: impl Into<Rc<str>>) -> Self {
        self.hash_key = Some(key.into());
        self
    }

    /// Under this hierarchical path.
    pub fn with_path(mut self, path: impl IntoIterator<Item = impl Into<Rc<str>>>) -> Self {
        self.path = path.into_iter().map(Into::into).collect();
        self
    }

    /// With `value` among its attributes.
    pub fn with_attribute<T: 'static>(mut self, value: T) -> Self {
        self.attributes = self.attributes.with(value);
        self
    }
}

/// Produces the endpoints a balanced channel spreads calls across, with
/// what policies need to know of them, and updates to them.
///
/// The richer form of [`Resolver`]: every `Resolver` is a `NameResolver`
/// whose endpoints have one address each. The channel calls
/// [`next`](NameResolver::next) in a loop on its own task; an error fails
/// calls with its status until endpoints arrive, but keeps the endpoints,
/// service config and config selector the channel has. `next` must be
/// cancel safe.
pub trait NameResolver: 'static {
    /// Waits for the next update. The first call returns as soon as one is
    /// known.
    fn next(&mut self) -> impl Future<Output = Result<ResolverUpdate, Status>>;

    /// A connection failed: look again soon if the resolver can.
    fn resolve_now(&mut self) {}
}

impl<R: Resolver> NameResolver for R {
    async fn next(&mut self) -> Result<ResolverUpdate, Status> {
        match Resolver::next(self).await {
            Ok(addresses) => Ok(ResolverUpdate::new(
                addresses.into_iter().map(|a| ResolvedEndpoint::new([a])),
            )),
            Err(e) => Err(Status::unavailable(format!("name resolver error: {e}"))),
        }
    }

    fn resolve_now(&mut self) {
        Resolver::resolve_now(self);
    }
}
