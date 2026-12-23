//! Name resolution: where the servers behind a balanced channel are.
//!
//! A [`Resolver`] reports the addresses a channel balances across.
//! [`StaticResolver`], [`DnsResolver`] and [`ManualResolver`] are built in.
//! A channel target names its resolver by scheme; the [`ResolverRegistry`]
//! maps schemes to resolvers.

use crate::util::later;
use std::fmt;
use std::future::Future;
#[cfg(feature = "dns-records")]
use std::net::IpAddr;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::{Duration, Instant};

use super::config_selector::ConfigSelector;
use super::lb::Attributes;
pub use super::registry::{BoxResolver, DEFAULT_PORT, Resolution, ResolverRegistry};
use crate::{Status, rt};

mod dns;
#[cfg(feature = "dns-records")]
pub(crate) mod dns_records;
#[cfg(any(test, feature = "test-util"))]
mod manual;
pub(super) mod update;

pub use self::dns::*;
#[cfg(any(test, feature = "test-util"))]
pub use self::manual::*;
pub(crate) use self::update::{NameResolver, ResolvedEndpoint, ResolverUpdate};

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
