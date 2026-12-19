//! Name resolution: where the servers behind a balanced channel are.

use std::future::Future;
use std::net::SocketAddr;
use std::time::{Duration, Instant};

use crate::rt;
use crate::transport::Error;

/// How often [`DnsResolver`] looks its name up again: gRPC's 30 s.
const DEFAULT_REFRESH: Duration = Duration::from_secs(30);

/// The shortest time between two lookups when the channel asks for one
/// after a connection failed, so a flapping server can't flood DNS.
const MIN_RERESOLVE: Duration = Duration::from_secs(1);

/// The longest wait after failed lookups.
const MAX_RETRY: Duration = Duration::from_secs(30);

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
    fn next(&mut self) -> impl Future<Output = Result<Vec<SocketAddr>, Error>>;

    /// A connection failed: look again soon if the resolver can. The next
    /// call to [`next`](Resolver::next) follows. Does nothing by default.
    fn resolve_now(&mut self) {}
}

/// A fixed list of addresses.
///
/// ```
/// # use grpc_compio::client::StaticResolver;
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
    async fn next(&mut self) -> Result<Vec<SocketAddr>, Error> {
        match self.addresses.take() {
            Some(addresses) => Ok(addresses),
            None => std::future::pending().await,
        }
    }
}

/// Looks a host name up in DNS, again every 30 s and soon after a
/// connection fails.
///
/// ```
/// # use grpc_compio::client::DnsResolver;
/// let resolver = DnsResolver::new("my-service.default.svc", 50051);
/// ```
#[derive(Debug, Clone)]
pub struct DnsResolver {
    host: String,
    port: u16,
    refresh: Duration,
    /// When the next lookup is due; `None` for now.
    due: Option<Instant>,
    /// When the last lookup finished.
    last: Option<Instant>,
    /// Lookups that failed in a row.
    failures: u32,
}

impl DnsResolver {
    /// A resolver for `host`, with `port` on every address it finds.
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        DnsResolver {
            host: host.into(),
            port,
            refresh: DEFAULT_REFRESH,
            due: None,
            last: None,
            failures: 0,
        }
    }

    /// How often to look the name up again. Default 30 s.
    pub fn refresh_interval(mut self, interval: Duration) -> Self {
        self.refresh = interval;
        self
    }

    /// The wait before retrying after `failures` failed lookups in a row:
    /// 1 s, doubling up to 30 s.
    fn retry_after(failures: u32) -> Duration {
        MIN_RERESOLVE
            .saturating_mul(1 << failures.saturating_sub(1).min(5))
            .min(MAX_RETRY)
    }
}

impl Resolver for DnsResolver {
    async fn next(&mut self) -> Result<Vec<SocketAddr>, Error> {
        if let Some(due) = self.due {
            rt::sleep_until(due).await;
        }
        let host = self.host.trim_start_matches('[').trim_end_matches(']');
        let result = rt::lookup_host(host, self.port).await;
        let now = rt::now();
        self.last = Some(now);
        match result {
            Ok(addresses) => {
                self.failures = 0;
                self.due = Some(now + self.refresh);
                Ok(addresses)
            }
            Err(e) => {
                self.failures = self.failures.saturating_add(1);
                self.due = Some(now + Self::retry_after(self.failures));
                Err(Error::Io(e))
            }
        }
    }

    fn resolve_now(&mut self) {
        let now = rt::now();
        let earliest = match self.last {
            Some(last) => (last + MIN_RERESOLVE).max(now),
            None => now,
        };
        self.due = Some(match self.due {
            Some(due) => due.min(earliest),
            None => earliest,
        });
    }
}
