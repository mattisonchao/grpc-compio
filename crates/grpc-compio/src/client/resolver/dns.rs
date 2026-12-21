use super::*;

/// The shortest time between two lookups the channel asks for, as gRPC
/// C++'s `GRPC_ARG_DNS_MIN_TIME_BETWEEN_RESOLUTIONS_MS` and grpc-go's
/// DNS resolver: 30 s, so a flapping server can't drive DNS harder.
pub(super) const DEFAULT_MIN_TIME_BETWEEN_RESOLUTIONS: Duration = Duration::from_secs(30);

/// The first wait after a failed lookup; it doubles with each failure.
pub(super) const FIRST_RETRY: Duration = Duration::from_secs(1);

/// The longest wait after failed lookups.
pub(super) const MAX_RETRY: Duration = Duration::from_secs(30);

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
    pub(super) host: String,
    pub(super) port: u16,
    pub(super) refresh: Option<Duration>,
    pub(super) min_between: Duration,
    /// When the next lookup is due.
    pub(super) due: Due,
    /// When the last lookup finished.
    pub(super) last: Option<Instant>,
    /// Lookups that failed in a row.
    pub(super) failures: u32,
    /// The DNS servers to ask through grpc-compio's own DNS client, as a
    /// `dns://<server>/` target names one; `None` for `getaddrinfo`.
    #[cfg(feature = "dns-records")]
    pub(super) dns: Option<dns_records::DnsConfig>,
    /// Whether to look up the grpclb SRV records too.
    #[cfg(feature = "dns-records")]
    pub(super) srv: bool,
}

/// When [`DnsResolver`] looks its name up next.
#[derive(Debug, Clone, Copy)]
pub(super) enum Due {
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
    /// policy as a [`GrpclbBalancers`](super::super::lb::GrpclbBalancers) attribute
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
    pub(super) async fn resolve(
        &self,
        host: &str,
    ) -> (std::io::Result<Vec<SocketAddr>>, Attributes) {
        if !self.srv || host.parse::<IpAddr>().is_ok() || host.eq_ignore_ascii_case("localhost") {
            return (self.lookup(host).await, Attributes::new());
        }
        let system;
        let config = match &self.dns {
            Some(config) => config,
            None => {
                system = dns_records::DnsConfig::system();
                &system
            }
        };
        let balancers = Box::pin(dns_records::grpclb_balancers(config, host));
        let (addresses, balancers) = dns_records::join(self.lookup(host), balancers).await;
        let attributes = match balancers.is_empty() {
            true => Attributes::new(),
            false => Attributes::new().with(super::super::lb::GrpclbBalancers::new(balancers)),
        };
        (addresses, attributes)
    }

    /// `host`'s addresses; no attributes.
    #[cfg(not(feature = "dns-records"))]
    pub(super) async fn resolve(
        &self,
        host: &str,
    ) -> (std::io::Result<Vec<SocketAddr>>, Attributes) {
        (self.lookup(host).await, Attributes::new())
    }

    /// `host`'s addresses with this resolver's port.
    pub(super) async fn lookup(&self, host: &str) -> std::io::Result<Vec<SocketAddr>> {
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
    pub(super) fn retry_after(failures: u32) -> Duration {
        FIRST_RETRY
            .saturating_mul(1 << failures.saturating_sub(1).min(5))
            .min(MAX_RETRY)
    }

    /// Waits until a lookup is due, looks the name up and schedules the next:
    /// the addresses, and the attributes for the policy (the grpclb
    /// balancers, if asked for and found). Balancers alone count as found.
    pub(super) async fn lookup_when_due(
        &mut self,
    ) -> Result<(Vec<SocketAddr>, Attributes), std::io::Error> {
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
