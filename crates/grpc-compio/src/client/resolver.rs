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

#[cfg(feature = "dns-records")]
pub(crate) mod dns_records;

/// The shortest time between two lookups the channel asks for, as gRPC
/// C++'s `GRPC_ARG_DNS_MIN_TIME_BETWEEN_RESOLUTIONS_MS` and grpc-go's
/// DNS resolver: 30 s, so a flapping server can't drive DNS harder.
const DEFAULT_MIN_TIME_BETWEEN_RESOLUTIONS: Duration = Duration::from_secs(30);

/// The first wait after a failed lookup; it doubles with each failure.
const FIRST_RETRY: Duration = Duration::from_secs(1);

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

/// Looks a host name up in DNS: once when the channel starts, then again
/// when the channel asks (a connection failed, or a server sent GOAWAY),
/// at most once every 30 s, as gRPC C++ and grpc-go do. A failed lookup is
/// retried on its own, after 1 s, doubling up to 30 s.
///
/// It doesn't poll: [`refresh_interval`](DnsResolver::refresh_interval)
/// turns periodic lookups on.
///
/// ```
/// # use grpc_compio::client::resolver::DnsResolver;
/// let resolver = DnsResolver::new("my-service.default.svc", 50051);
/// ```
#[derive(Debug, Clone)]
pub struct DnsResolver {
    host: String,
    port: u16,
    refresh: Option<Duration>,
    min_between: Duration,
    /// When the next lookup is due.
    due: Due,
    /// When the last lookup finished.
    last: Option<Instant>,
    /// Lookups that failed in a row.
    failures: u32,
    /// The DNS servers to ask through grpc-compio's own DNS client, as a
    /// `dns://<server>/` target names one; `None` for `getaddrinfo`.
    #[cfg(feature = "dns-records")]
    dns: Option<dns_records::DnsConfig>,
    /// Whether to look up the grpclb SRV records too.
    #[cfg(feature = "dns-records")]
    srv: bool,
}

/// When [`DnsResolver`] looks its name up next.
#[derive(Debug, Clone, Copy)]
enum Due {
    Now,
    At(Instant),
    /// When the channel asks.
    WhenAsked,
}

impl DnsResolver {
    /// A resolver for `host`, with `port` on every address it finds.
    pub fn new(host: impl Into<String>, port: u16) -> Self {
        DnsResolver {
            host: host.into(),
            port,
            refresh: None,
            min_between: DEFAULT_MIN_TIME_BETWEEN_RESOLUTIONS,
            due: Due::Now,
            last: None,
            failures: 0,
            #[cfg(feature = "dns-records")]
            dns: None,
            #[cfg(feature = "dns-records")]
            srv: false,
        }
    }

    /// Looks the name up again every `interval` after a lookup that
    /// worked, besides when the channel asks. Default `None`: only when
    /// the channel asks, as gRPC C++ and grpc-go.
    pub fn refresh_interval(mut self, interval: impl Into<Option<Duration>>) -> Self {
        self.refresh = interval.into();
        self
    }

    /// The shortest time from one lookup to the next the channel asks for.
    /// Default 30 s, as gRPC C++'s
    /// `GRPC_ARG_DNS_MIN_TIME_BETWEEN_RESOLUTIONS_MS`. Retries after a
    /// failed lookup follow their own backoff.
    pub fn min_time_between_resolutions(mut self, min: Duration) -> Self {
        self.min_between = min;
        self
    }

    /// Also looks up the host's grpclb balancers (gRFC A5): the targets of
    /// its `_grpclb._tcp.<host>` SRV records, each at its addresses (A and
    /// AAAA) with the record's port, in the order DNS gave them, handed to the
    /// policy as a [`GrpclbBalancers`](super::lb::GrpclbBalancers) attribute
    /// of the update. Priority and weight are ignored, as A5 says. Default
    /// false, as gRPC C++'s `GRPC_ARG_DNS_ENABLE_SRV_QUERIES`.
    ///
    /// The SRV lookup runs beside the address lookup, with grpc-compio's own
    /// DNS client: it asks the servers in `/etc/resolv.conf` (or the one a
    /// `dns://<server>/` target names), 5 s per try and 30 s at most. A
    /// failed or empty SRV lookup isn't an error: the update has the host's
    /// addresses only, as in gRPC C++. Balancers found when the address
    /// lookup fails make an update with no endpoints. An IP address or
    /// `localhost` is never looked up.
    #[cfg(feature = "dns-records")]
    pub fn srv_queries(mut self, enabled: bool) -> Self {
        self.srv = enabled;
        self
    }

    /// Asks the DNS server at `server` instead of the system's resolver,
    /// with grpc-compio's own DNS client (A and AAAA records), for a
    /// `dns://<server>/host` target. The system's search list, `ndots`,
    /// host table and lookup order still apply, as in gRPC C++.
    #[cfg(feature = "dns-records")]
    pub(crate) fn nameservers(mut self, server: SocketAddr) -> Self {
        self.dns = Some(dns_records::DnsConfig::server(server).with_system_names());
        self
    }

    /// `host`'s addresses, and its grpclb balancers if asked for, looked up
    /// together.
    #[cfg(feature = "dns-records")]
    async fn resolve(&self, host: &str) -> (std::io::Result<Vec<SocketAddr>>, Attributes) {
        if !self.srv || host.parse::<IpAddr>().is_ok() || host.eq_ignore_ascii_case("localhost") {
            return (self.lookup(host).await, Attributes::new());
        }
        let system;
        let config = match &self.dns {
            Some(config) => config,
            // coverage: unreachable (untested: SRV lookups with the system DNS config; tests pin a config to stay off the host's DNS (#185))
            None => {
                system = dns_records::DnsConfig::system();
                &system
            }
        };
        let balancers = Box::pin(dns_records::grpclb_balancers(config, host));
        let (addresses, balancers) = dns_records::join(self.lookup(host), balancers).await;
        let attributes = match balancers.is_empty() {
            true => Attributes::new(),
            false => Attributes::new().with(super::lb::GrpclbBalancers::new(balancers)),
        };
        (addresses, attributes)
    }

    /// `host`'s addresses; no attributes.
    #[cfg(not(feature = "dns-records"))]
    async fn resolve(&self, host: &str) -> (std::io::Result<Vec<SocketAddr>>, Attributes) {
        (self.lookup(host).await, Attributes::new())
    }

    /// `host`'s addresses with this resolver's port.
    async fn lookup(&self, host: &str) -> std::io::Result<Vec<SocketAddr>> {
        #[cfg(feature = "dns-records")]
        if let Some(config) = &self.dns {
            // Boxed: the DNS client's future is large, and would grow every
            // resolver future that holds a `DnsResolver::next`.
            return Box::pin(dns_records::lookup_ip(config, host, self.port)).await;
        }
        rt::lookup_host(host, self.port).await
    }

    /// The wait before retrying after `failures` failed lookups in a row:
    /// 1 s, doubling up to 30 s.
    fn retry_after(failures: u32) -> Duration {
        FIRST_RETRY
            .saturating_mul(1 << failures.saturating_sub(1).min(5))
            .min(MAX_RETRY)
    }

    /// Waits until a lookup is due, looks the name up and schedules the next:
    /// the addresses, and the attributes for the policy (the grpclb
    /// balancers, if asked for and found). Balancers alone count as found.
    async fn lookup_when_due(&mut self) -> Result<(Vec<SocketAddr>, Attributes), std::io::Error> {
        match self.due {
            Due::Now => {}
            Due::At(due) => rt::sleep_until(due).await,
            // Dropped when the channel asks; `resolve_now` sets a time.
            Due::WhenAsked => std::future::pending().await,
        }
        let host = self.host.trim_start_matches('[').trim_end_matches(']');
        let (result, attributes) = self.resolve(host).await;
        let result = match result {
            Err(_) if !attributes.is_empty() => Ok(Vec::new()),
            other => other,
        };
        let now = rt::now();
        self.last = Some(now);
        match result {
            Ok(addresses) => {
                self.failures = 0;
                self.due = match self.refresh {
                    Some(refresh) => Due::At(later(now, refresh)),
                    None => Due::WhenAsked,
                };
                Ok((addresses, attributes))
            }
            Err(e) => {
                self.failures = self.failures.saturating_add(1);
                self.due = Due::At(now + Self::retry_after(self.failures));
                Err(e)
            }
        }
    }
}

/// A [`NameResolver`], not a [`Resolver`]: its updates can carry more than
/// addresses (with the `dns-records` feature, the grpclb balancers of an
/// SRV lookup).
impl NameResolver for DnsResolver {
    async fn next(&mut self) -> Result<ResolverUpdate, Status> {
        match self.lookup_when_due().await {
            Ok((addresses, attributes)) => {
                let mut update =
                    ResolverUpdate::new(addresses.into_iter().map(|a| ResolvedEndpoint::new([a])));
                update.attributes = attributes;
                Ok(update)
            }
            Err(e) => Err(Status::unavailable(format!("name resolver error: {e}"))),
        }
    }

    fn resolve_now(&mut self) {
        let now = rt::now();
        let earliest = match self.last {
            Some(last) => later(last, self.min_between).max(now),
            None => now,
        };
        self.due = match self.due {
            Due::Now => Due::Now,
            Due::At(due) => Due::At(due.min(earliest)),
            Due::WhenAsked => Due::At(earliest),
        };
    }
}

/// A resolver fed by hand: a test (or the application) pushes address lists
/// and errors, and the channel reacts as it would to any resolver.
///
/// Clones share one resolver: give one clone to
/// [`Channel::balance_with`](super::Channel::balance_with) and keep another
/// to push with. Only the latest push is kept until the channel takes it,
/// as each resolver result replaces the one before. It belongs to the core
/// that made it.
///
/// ```
/// # use grpc_compio::client::{Channel, Endpoint};
/// # use grpc_compio::client::lb::Policy;
/// # use grpc_compio::client::resolver::ManualResolver;
/// let resolver = ManualResolver::new();
/// let channel = Channel::balance_with(
///     Endpoint::from_static("http://my-service:50051"),
///     resolver.clone(),
///     Policy::RoundRobin,
/// );
/// resolver.update(["10.0.0.1:50051".parse().unwrap()]);
/// // Later: the name can't be resolved any more.
/// resolver.fail("no such host");
/// ```
#[derive(Clone, Default)]
pub struct ManualResolver {
    shared: Rc<RefCell<ManualState>>,
}

#[derive(Default)]
struct ManualState {
    /// The latest push the channel hasn't taken yet.
    pending: Option<Result<Vec<SocketAddr>, String>>,
    waker: Option<Waker>,
    /// How many times the channel asked to resolve again.
    resolve_now: usize,
}

impl ManualResolver {
    /// A resolver with nothing to say yet: calls on its channel wait for
    /// the first [`update`](Self::update), or fail at their deadline.
    pub fn new() -> Self {
        Self::default()
    }

    /// Hands the channel a new address list. An empty list fails calls with
    /// `Unavailable`, as from a resolver that found nothing.
    pub fn update(&self, addresses: impl IntoIterator<Item = SocketAddr>) {
        self.push(Ok(addresses.into_iter().collect()));
    }

    /// Reports a resolution error. A channel with no addresses yet fails
    /// calls with `Unavailable` and this message; one with addresses keeps
    /// using them.
    pub fn fail(&self, error: impl Into<String>) {
        self.push(Err(error.into()));
    }

    /// How many times the channel has asked to resolve again (after a
    /// connection failed or was lost).
    pub fn resolve_now_count(&self) -> usize {
        self.shared.borrow().resolve_now
    }

    fn push(&self, result: Result<Vec<SocketAddr>, String>) {
        let waker = {
            let mut state = self.shared.borrow_mut();
            state.pending = Some(result);
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

impl fmt::Debug for ManualResolver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.shared.borrow();
        f.debug_struct("ManualResolver")
            .field("pending", &state.pending)
            .field("resolve_now", &state.resolve_now)
            .finish()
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

impl Resolver for ManualResolver {
    async fn next(&mut self) -> Result<Vec<SocketAddr>, std::io::Error> {
        // Cancel safe: a push stays in the shared state until taken here.
        poll_fn(|cx| {
            let mut state = self.shared.borrow_mut();
            match state.pending.take() {
                Some(result) => Poll::Ready(result.map_err(std::io::Error::other)),
                None => {
                    state.waker = Some(cx.waker().clone());
                    Poll::Pending
                }
            }
        })
        .await
    }

    fn resolve_now(&mut self) {
        self.shared.borrow_mut().resolve_now += 1;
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
