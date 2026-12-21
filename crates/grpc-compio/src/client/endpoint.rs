//! `Endpoint`: where and how to connect, as tonic's.

use std::io;
use std::net::{IpAddr, SocketAddr};
#[cfg(unix)]
use std::path::PathBuf;
use std::time::Duration;

use bytes::Bytes;
use http::uri::{Authority, Scheme};
use http::{HeaderValue, Uri};

use super::Channel;
use super::owner::backoff::BackoffConfig;
use crate::metrics::{MetricsRecorder, MetricsScope};
use crate::rt;
use crate::transport::Error;
use crate::transport::header_limits::HeaderLimits;
use crate::transport::tcp::TcpOptions;

const DEFAULT_KEEP_ALIVE_TIMEOUT: Duration = Duration::from_secs(20);

/// HTTP/2 keep-alive settings (gRFC A8).
#[derive(Debug, Clone, Copy)]
pub(crate) struct KeepAlive {
    pub(crate) interval: Duration,
    pub(crate) timeout: Duration,
    pub(crate) while_idle: bool,
    pub(crate) max_pings_without_data: u32,
}

/// TLS and a handshaker on one endpoint: a connection is secured once.
fn both_secured() -> Error {
    Error::Config(
        "an endpoint secures its connections with TLS or with a handshaker, not both".to_owned(),
    )
}

/// How many keep-alive PINGs a client sends with no data in between, as
/// gRPC C++'s `GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA`.
const DEFAULT_MAX_PINGS_WITHOUT_DATA: u32 = 2;

/// The user agent grpc-compio names itself by: gRPC's
/// `grpc-<implementation>/<version>`.
const SURFACE_USER_AGENT: &str = concat!("grpc-compio/", env!("CARGO_PKG_VERSION"));

/// A part of the user agent, checked as a header value.
fn user_agent_part(part: &str) -> Result<String, Error> {
    HeaderValue::try_from(part)
        .map_err(|e| Error::InvalidUri(format!("invalid user agent {part:?}: {e}")))?;
    Ok(part.to_owned())
}

/// An endpoint's metrics recorder.
#[derive(Clone)]
struct RecorderSetting(std::sync::Arc<dyn MetricsRecorder>);

impl std::fmt::Debug for RecorderSetting {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("MetricsRecorder")
    }
}

/// How an endpoint is dialed.
#[derive(Debug, Clone)]
pub(crate) enum Target {
    /// TCP to the URI's host and port.
    Tcp,
    /// The Unix domain socket at a path.
    #[cfg(unix)]
    Unix(PathBuf),
    /// The abstract Unix socket with this name (no leading NUL).
    #[cfg(any(target_os = "linux", target_os = "android"))]
    UnixAbstract(Vec<u8>),
    /// A vsock context and port.
    #[cfg(target_os = "linux")]
    Vsock { cid: u32, port: u32 },
    /// The in-process listener with this id, on the current thread.
    #[cfg(feature = "server")]
    InProcess(u64),
    /// Whatever the application's connector opens.
    Custom(super::connector::ConnectorSource),
    /// Nothing: every dial fails, with this reason.
    #[cfg(feature = "tls")]
    Unusable(&'static str),
}

/// A server to connect to, and the connection's settings.
///
/// ```
/// # use std::time::Duration;
/// # use grpc_compio::client::Endpoint;
/// let endpoint = Endpoint::from_static("http://127.0.0.1:50051")
///     .connect_timeout(Duration::from_secs(5))
///     .timeout(Duration::from_secs(10));
/// ```
#[derive(Debug, Clone)]
pub struct Endpoint {
    uri: Uri,
    /// The `:authority` calls carry instead of the URI's.
    authority: Option<Authority>,
    target: Target,
    connect_timeout: Option<Duration>,
    timeout: Option<Duration>,
    /// The most calls in flight on a channel at once.
    concurrency_limit: Option<usize>,
    /// The most calls a channel starts per period.
    rate_limit: Option<(u64, Duration)>,
    keep_alive_interval: Option<Duration>,
    keep_alive_timeout: Duration,
    keep_alive_while_idle: bool,
    max_pings_without_data: u32,
    stream_window: u32,
    connection_window: u32,
    adaptive_window: bool,
    max_frame_size: Option<u32>,
    max_local_error_reset_streams: Option<usize>,
    header_limits: HeaderLimits,
    header_table_size: Option<u32>,
    encoder_header_table_size: Option<u32>,
    max_connections: usize,
    tcp: TcpOptions,
    /// Happy Eyeballs' connection attempt delay (gRFC A61).
    happy_eyeballs_delay: Duration,
    /// The service whose health each connection checks (gRFC A17).
    health_check_service: Option<std::sync::Arc<str>>,
    proxy: super::proxy::ProxySetting,
    backoff: BackoffConfig,
    idle_timeout: Option<Duration>,
    service_config: Option<super::service_config::ServiceConfig>,
    per_call_buffer: usize,
    channel_buffer: usize,
    /// The `user-agent` calls carry, joined from the three settings below;
    /// `None` when they are all empty.
    user_agent: Option<HeaderValue>,
    user_agent_prefix: String,
    user_agent_suffix: String,
    surface_user_agent: bool,
    /// The `:scheme` calls send in place of the one TLS implies.
    scheme: Option<Scheme>,
    channelz: Option<crate::channelz::Channelz>,
    /// The observers every call on the endpoint's channels has.
    observers: super::observe::EndpointObservers,
    /// Writes each attempt's trace context into its metadata.
    trace_propagator: Option<crate::service::Propagator>,
    /// Where the channel's policies record their metrics (gRFC A78).
    metrics_recorder: Option<RecorderSetting>,
    /// The `grpc.target` they record, instead of the channel's URI.
    metrics_target: Option<std::sync::Arc<str>>,
    #[cfg(feature = "tls")]
    tls: Option<crate::transport::tls::ClientTls>,
    /// `tls_handshake_timeout`.
    #[cfg(feature = "tls")]
    tls_handshake_timeout: Option<Duration>,
    /// `Some(true)`: HTTP/3 only; `Some(false)`: h2 only; `None`: h2, moving
    /// to HTTP/3 when the server advertises it.
    #[cfg(feature = "http3")]
    http3: Option<bool>,
    /// Whether the built-in `dns:` resolver also looks up grpclb SRV records.
    #[cfg(feature = "dns-records")]
    dns_srv_queries: bool,
    /// Secures each connection in place of TLS.
    handshaker: Option<crate::transport::handshake::ClientHandshakerSource>,
    /// The QUIC idle timeout and congestion controller.
    #[cfg(feature = "http3")]
    http3_quic: crate::transport::http3::QuicTuning,
    /// Whether HTTP/3 sends safe calls in 0-RTT early data.
    #[cfg(feature = "http3")]
    http3_early_data: bool,
    /// The server turned this endpoint's early data down: the next dial
    /// waits for its handshake, so it doesn't spend a stale session on
    /// early data again.
    #[cfg(feature = "http3")]
    early_turned_down: std::sync::Arc<std::sync::atomic::AtomicBool>,
    /// Local credentials: dial only peers on this machine.
    local: bool,
    /// Metadata every call carries.
    call_credentials: crate::credentials::CallCredentialsList,
    /// Steers each connection to one server core with `CONNECT core-K`
    /// (a core-aware channel's per-core connections).
    steer: Option<super::steering::SteerTo>,
}

impl Endpoint {
    fn new(uri: Uri) -> Result<Self, Error> {
        if matches!(uri.scheme_str(), Some("unix" | "unix-abstract" | "vsock")) {
            return Self::from_shared(uri.to_string());
        }
        if uri.authority().is_none() {
            return Err(Error::InvalidUri(format!("{uri}: no host")));
        }
        match uri.scheme_str() {
            Some("http") | None => {}
            #[cfg(feature = "tls")]
            Some("https") => {}
            Some(other) => {
                return Err(Error::InvalidUri(format!(
                    "{uri}: scheme {other} is not supported yet"
                )));
            }
        }
        Ok(Self::with_target(uri, Target::Tcp))
    }

    fn with_target(uri: Uri, target: Target) -> Self {
        Endpoint {
            uri,
            authority: None,
            target,
            connect_timeout: None,
            timeout: None,
            concurrency_limit: None,
            rate_limit: None,
            keep_alive_interval: None,
            keep_alive_timeout: DEFAULT_KEEP_ALIVE_TIMEOUT,
            keep_alive_while_idle: false,
            max_pings_without_data: DEFAULT_MAX_PINGS_WITHOUT_DATA,
            stream_window: 1024 * 1024,
            connection_window: 16 * 1024 * 1024,
            adaptive_window: false,
            max_frame_size: None,
            max_local_error_reset_streams: None,
            header_limits: HeaderLimits::default(),
            header_table_size: None,
            encoder_header_table_size: None,
            user_agent: Some(HeaderValue::from_static(SURFACE_USER_AGENT)),
            user_agent_prefix: String::new(),
            user_agent_suffix: String::new(),
            surface_user_agent: true,
            scheme: None,
            max_connections: 1,
            tcp: TcpOptions::default(),
            happy_eyeballs_delay: super::owner::happy_eyeballs::CONNECTION_ATTEMPT_DELAY,
            health_check_service: None,
            proxy: super::proxy::ProxySetting::Env,
            backoff: BackoffConfig::default(),
            idle_timeout: Some(super::idle::DEFAULT_IDLE_TIMEOUT),
            service_config: None,
            per_call_buffer: super::replay::DEFAULT_PER_CALL_LIMIT,
            channel_buffer: super::replay::DEFAULT_PER_CHANNEL_LIMIT,
            channelz: None,
            observers: Default::default(),
            trace_propagator: None,
            metrics_recorder: None,
            metrics_target: None,
            #[cfg(feature = "tls")]
            tls: None,
            #[cfg(feature = "tls")]
            tls_handshake_timeout: None,
            #[cfg(feature = "http3")]
            http3: None,
            #[cfg(feature = "dns-records")]
            dns_srv_queries: false,
            handshaker: None,
            #[cfg(feature = "http3")]
            http3_quic: Default::default(),
            #[cfg(feature = "http3")]
            http3_early_data: false,
            #[cfg(feature = "http3")]
            early_turned_down: Default::default(),
            local: false,
            call_credentials: Default::default(),
            steer: None,
        }
    }

    /// A Unix socket endpoint from what follows `unix:`: `path`, or
    /// `//absolute_path`.
    #[cfg(unix)]
    fn unix(rest: &[u8]) -> Result<Self, Error> {
        let invalid =
            |why: &str| Error::InvalidUri(format!("unix:{}: {why}", String::from_utf8_lossy(rest)));
        let path = match rest.strip_prefix(b"//") {
            Some(path) if path.starts_with(b"/") => path,
            Some(_) => return Err(invalid("unix:// takes an absolute path")),
            None => rest,
        };
        if path.is_empty() {
            return Err(invalid("no path"));
        }
        let path = std::str::from_utf8(path).map_err(|_| invalid("the path is not UTF-8"))?;
        Ok(Self::with_target(
            Uri::from_static("http://localhost"),
            Target::Unix(PathBuf::from(path)),
        ))
    }

    /// The endpoint of the in-process listener `id`.
    #[cfg(feature = "server")]
    pub(crate) fn in_process(id: u64) -> Self {
        Self::with_target(Uri::from_static("http://in-process"), Target::InProcess(id))
    }

    #[cfg(not(unix))]
    fn unix(_rest: &[u8]) -> Result<Self, Error> {
        Err(Error::InvalidUri(
            "Unix domain sockets are not supported on this platform".into(),
        ))
    }

    /// An abstract Unix socket endpoint from what follows `unix-abstract:`:
    /// the name, without the leading NUL.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    fn unix_abstract(name: &[u8]) -> Result<Self, Error> {
        if name.is_empty() {
            return Err(Error::InvalidUri("unix-abstract:: no name".into()));
        }
        Ok(Self::with_target(
            Uri::from_static("http://localhost"),
            Target::UnixAbstract(name.to_vec()),
        ))
    }

    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    fn unix_abstract(_name: &[u8]) -> Result<Self, Error> {
        Err(Error::InvalidUri(
            "abstract Unix sockets are Linux only".into(),
        ))
    }

    /// A vsock endpoint from what follows `vsock:`: `cid:port`.
    #[cfg(target_os = "linux")]
    fn vsock(rest: &[u8]) -> Result<Self, Error> {
        let (cid, port) = parse_vsock(rest)?;
        Ok(Self::with_target(
            Uri::from_static("http://localhost"),
            Target::Vsock { cid, port },
        ))
    }

    #[cfg(not(target_os = "linux"))]
    fn vsock(rest: &[u8]) -> Result<Self, Error> {
        parse_vsock(rest)?;
        Err(Error::InvalidUri("vsock is Linux only".into()))
    }

    /// An endpoint from a static string such as `http://host:port`, or
    /// `unix:/path` for a Unix domain socket.
    ///
    /// # Panics
    ///
    /// If the string isn't a valid endpoint URI.
    pub fn from_static(s: &'static str) -> Self {
        Self::from_shared(s).expect("a valid endpoint URI")
    }

    /// An endpoint from a string such as `http://host:port`.
    ///
    /// On Unix, `unix:path` and `unix://absolute_path` (as gRPC names them)
    /// dial a Unix domain socket. On Linux, `unix-abstract:name` dials the
    /// abstract Unix socket `name` (the kernel's leading NUL left out), and
    /// `vsock:cid:port` dials vsock. Calls on these carry `localhost` as
    /// their authority.
    pub fn from_shared(s: impl Into<Bytes>) -> Result<Self, Error> {
        let s: Bytes = s.into();
        if let Some(rest) = s.strip_prefix(b"unix:") {
            return Self::unix(rest);
        }
        if let Some(name) = s.strip_prefix(b"unix-abstract:") {
            return Self::unix_abstract(name);
        }
        if let Some(rest) = s.strip_prefix(b"vsock:") {
            return Self::vsock(rest);
        }
        let uri = Uri::from_maybe_shared(s).map_err(|e| Error::InvalidUri(e.to_string()))?;
        Self::new(uri)
    }

    /// The URI of the server: for a Unix socket, the URI calls carry
    /// (`http://localhost`).
    pub fn uri(&self) -> &Uri {
        &self.uri
    }

    /// Sets the `:authority` every call carries, in place of the one the
    /// URI gives (its `host:port`): for a server behind a proxy or ingress
    /// that routes by virtual host. As gRPC's default authority channel
    /// argument and tonic's `Endpoint::origin`.
    /// [`Request::set_authority`](crate::Request::set_authority) overrides
    /// it for one call.
    ///
    /// Only the header changes. Connections still go to the URI's host, and
    /// over TLS the server name sent and checked is still
    /// `ClientTlsConfig::domain_name`, else the URI's host: set
    /// `domain_name` too when the server's certificate names the
    /// authority. Call credentials name the service by this authority.
    ///
    /// ```
    /// # use grpc_compio::client::Endpoint;
    /// let endpoint = Endpoint::from_static("http://10.0.0.7:8080")
    ///     .authority("api.example.com".parse().expect("a valid authority"));
    /// ```
    #[doc(alias = "origin")]
    #[doc(alias = "default_authority")]
    pub fn authority(mut self, authority: Authority) -> Self {
        self.authority = Some(authority);
        self
    }

    /// The `:authority` calls carry: the one set by
    /// [`authority`](Self::authority), else the URI's.
    pub(crate) fn authority_value(&self) -> Option<&Authority> {
        self.authority.as_ref().or_else(|| self.uri.authority())
    }

    /// The service config the channel's calls follow: each call's timeout,
    /// wait-for-ready, message size limits, and retry or hedging policy
    /// come from its method's config, and its `retryThrottling` limits the
    /// retries of all of them. It is the channel's default: a service config
    /// from the resolver ([`ResolverUpdate::service_config`](super::resolver::ResolverUpdate::service_config))
    /// takes its place while the resolver gives one, and so does a resolver's
    /// own [`ConfigSelector`](super::ConfigSelector) for choosing each call's
    /// config. [`Channel::set_config_selector`](super::Channel::set_config_selector)
    /// replaces it as well.
    ///
    /// ```
    /// # use grpc_compio::client::Endpoint;
    /// use grpc_compio::client::service_config::ServiceConfig;
    ///
    /// let config = r#"{"methodConfig": [{
    ///     "name": [{"service": "echo.Echo"}],
    ///     "retryPolicy": {"maxAttempts": 3, "initialBackoff": "0.1s",
    ///         "maxBackoff": "1s", "backoffMultiplier": 2,
    ///         "retryableStatusCodes": ["UNAVAILABLE"]}
    /// }]}"#.parse::<ServiceConfig>()?;
    /// let endpoint = Endpoint::from_static("http://127.0.0.1:50051").service_config(config);
    /// # Ok::<(), grpc_compio::client::service_config::ServiceConfigError>(())
    /// ```
    pub fn service_config(mut self, config: super::service_config::ServiceConfig) -> Self {
        self.service_config = Some(config);
        self
    }

    /// How many request bytes a call keeps so that a retry or hedged attempt
    /// can send them again (`per_call`, default 256 KiB), and how many all
    /// of the channel's calls keep together (`per_channel`, default 16 MiB).
    /// A call that sends more commits to the attempt it has, and is not
    /// retried after that. Each message counts with its 5-byte prefix.
    pub fn retry_buffer_size(mut self, per_call: usize, per_channel: usize) -> Self {
        self.per_call_buffer = per_call;
        self.channel_buffer = per_channel;
        self
    }

    /// How long the channel may go without calls before it goes idle: it
    /// closes its connections, and the next call (or
    /// [`Channel::state`](super::Channel::state) with `try_to_connect`)
    /// connects again. A call that runs longer keeps the channel awake.
    /// Default 30 minutes, as gRPC's; `None` never goes idle.
    ///
    /// The name resolver keeps running while the channel is idle.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use grpc_compio::client::Endpoint;
    /// let endpoint = Endpoint::from_static("http://127.0.0.1:50051")
    ///     .idle_timeout(Duration::from_secs(300));
    /// ```
    pub fn idle_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.idle_timeout = timeout.into();
        self
    }

    /// How long to wait before dialing again after a dial fails, as gRPC's
    /// connection backoff: `base_delay` after the first failure, then
    /// `multiplier` times longer after each next one, up to `max_delay`.
    /// Each wait is spread by ±20 % so that clients don't retry in step.
    /// Default 1 s, 1.6 and 120 s. A dial that works starts over at
    /// `base_delay`.
    ///
    /// A `base_delay` under 1 ms counts as 1 ms, a multiplier under 1 (or
    /// not finite) as 1, and a `max_delay` under `base_delay` as
    /// `base_delay`.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use grpc_compio::client::Endpoint;
    /// let endpoint = Endpoint::from_static("http://127.0.0.1:50051").connect_backoff(
    ///     Duration::from_millis(100),
    ///     2.0,
    ///     Duration::from_secs(5),
    /// );
    /// ```
    pub fn connect_backoff(
        mut self,
        base_delay: Duration,
        multiplier: f64,
        max_delay: Duration,
    ) -> Self {
        let multiplier = if multiplier.is_finite() {
            multiplier.max(1.0)
        } else {
            1.0
        };
        let base_delay = base_delay.max(Duration::from_millis(1));
        self.backoff = BackoffConfig {
            initial: base_delay,
            multiplier,
            max: max_delay.max(base_delay),
            ..BackoffConfig::default()
        };
        self
    }

    pub(crate) fn backoff_value(&self) -> BackoffConfig {
        self.backoff
    }

    /// Checks the health of `service` on each connection, as a service
    /// config's `healthCheckConfig.serviceName` asks (gRFC A17; see
    /// [`ServiceConfig::health_check_service_name`](super::service_config::ServiceConfig::health_check_service_name)):
    /// `""` checks the server's overall health, `None` (the default)
    /// nothing.
    ///
    /// A balanced channel ([`Policy::RoundRobin`](super::lb::Policy::RoundRobin)
    /// or a custom picker) opens a `grpc.health.v1.Health/Watch` stream on
    /// each connection once it is up, and sends calls to an address only
    /// while its server reports the service `SERVING`. Until the first
    /// answer the address counts as connecting; any other status makes it a
    /// transient failure, which [`Channel::state`](super::Channel::state)
    /// reports when no address is healthy. A server without the health
    /// service (`UNIMPLEMENTED`) counts as healthy. `pick_first` channels
    /// don't check health, as in gRPC.
    ///
    /// ```
    /// # use grpc_compio::client::Endpoint;
    /// # use grpc_compio::client::service_config::ServiceConfig;
    /// let config = r#"{"healthCheckConfig": {"serviceName": "echo.Echo"}}"#
    ///     .parse::<ServiceConfig>()?;
    /// let endpoint = Endpoint::from_static("http://127.0.0.1:50051")
    ///     .health_check_service(config.health_check_service_name());
    /// # Ok::<(), grpc_compio::client::service_config::ServiceConfigError>(())
    /// ```
    pub fn health_check_service<'a>(mut self, service: impl Into<Option<&'a str>>) -> Self {
        self.health_check_service = service.into().map(Into::into);
        self
    }

    pub(crate) fn health_check_service_value(&self) -> Option<&str> {
        self.health_check_service.as_deref()
    }

    /// The same endpoint without health checking.
    pub(crate) fn without_health_check(mut self) -> Self {
        self.health_check_service = None;
        self
    }

    /// How long each dial may take, whatever the backoff.
    ///
    /// Unset (the default, or `None`), as gRPC's connection backoff: each dial may
    /// take the longer of 20 s and the wait the next failure would back off
    /// for ([`connect_backoff`](Self::connect_backoff)), so dials get longer
    /// as the backoff grows, up to its `max_delay` (120 s by default). Over
    /// TCP, one dial covers the Happy Eyeballs race of all the addresses.
    pub fn connect_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.connect_timeout = timeout.into();
        self
    }

    /// A default deadline for every call, as tonic's. A shorter
    /// `Request::set_timeout` wins. Default (and `None`): no deadline.
    pub fn timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.timeout = timeout.into();
        self
    }

    /// At most `limit` calls in flight at once on a channel made from this
    /// endpoint (and its clones), as tonic's. A call past the limit waits,
    /// first come first served, until one ends; one still waiting at its
    /// deadline fails `DeadlineExceeded` without being sent. A call is in
    /// flight from when it opens until its status arrives or it is dropped.
    /// `0` counts as `1`. Default: no limit.
    ///
    /// The limit is per channel, on its core: each core's channel has its
    /// own. A [`CoreAwareChannel`](super::CoreAwareChannel) holds one limit
    /// over all of its connections. Calls wait before the channel's
    /// [layers](super::Channel::layer).
    ///
    /// ```
    /// use grpc_compio::client::Endpoint;
    ///
    /// let channel = Endpoint::from_static("http://[::1]:50051")
    ///     .concurrency_limit(64)
    ///     .connect_lazy();
    /// # drop(channel);
    /// ```
    pub fn concurrency_limit(mut self, limit: usize) -> Self {
        self.concurrency_limit = Some(limit);
        self
    }

    /// At most `limit` calls started per period of `per` on a channel made
    /// from this endpoint (and its clones), as tonic's: a period starts with
    /// the first call after the last period ended, and a call past the
    /// limit waits for the next one. One still waiting at its deadline
    /// fails `DeadlineExceeded` without being sent. `0` counts as `1`; a
    /// zero `per` limits nothing. Default: no limit.
    ///
    /// With [`concurrency_limit`](Self::concurrency_limit) too, a call
    /// takes its place under that limit first, as tonic stacks them.
    ///
    /// ```
    /// use std::time::Duration;
    /// use grpc_compio::client::Endpoint;
    ///
    /// // 100 calls a second.
    /// let channel = Endpoint::from_static("http://[::1]:50051")
    ///     .rate_limit(100, Duration::from_secs(1))
    ///     .connect_lazy();
    /// # drop(channel);
    /// ```
    pub fn rate_limit(mut self, limit: u64, per: Duration) -> Self {
        self.rate_limit = Some((limit, per));
        self
    }

    /// Sends an HTTP/2 PING after `interval` without reading anything.
    /// Default (and `None`): off. The server's setting is
    /// [`Server::http2_keepalive_interval`](crate::server::Server::http2_keepalive_interval).
    #[doc(alias = "http2_keepalive_interval")]
    pub fn http2_keep_alive_interval(mut self, interval: impl Into<Option<Duration>>) -> Self {
        self.keep_alive_interval = interval.into();
        self
    }

    /// How long to wait for a PING's answer before closing the connection.
    /// Default (and `None`) 20 s. The server's setting is
    /// [`Server::http2_keepalive_timeout`](crate::server::Server::http2_keepalive_timeout).
    #[doc(alias = "http2_keepalive_timeout")]
    pub fn keep_alive_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.keep_alive_timeout = timeout.into().unwrap_or(DEFAULT_KEEP_ALIVE_TIMEOUT);
        self
    }

    /// Also send keep-alive PINGs while no call is open. Default off.
    pub fn keep_alive_while_idle(mut self, enabled: bool) -> Self {
        self.keep_alive_while_idle = enabled;
        self
    }

    /// How many keep-alive PINGs a connection sends with no request
    /// headers or data sent in between. After that it sends none until a
    /// call sends something, as gRPC C++'s
    /// `GRPC_ARG_HTTP2_MAX_PINGS_WITHOUT_DATA`. Default 2; `None` and 0 mean
    /// no limit.
    ///
    /// With [`keep_alive_while_idle`](Self::keep_alive_while_idle), the
    /// default stops an idle connection's PINGs after two (servers that
    /// enforce gRFC A8 count more as abuse); pass `None` to keep pinging.
    pub fn http2_max_pings_without_data(mut self, max: impl Into<Option<u32>>) -> Self {
        self.max_pings_without_data = max.into().unwrap_or(0);
        self
    }

    /// The `:scheme` calls send, as gRPC C++'s `GRPC_ARG_HTTP2_SCHEME`, for a
    /// server or proxy that expects another than the connection's. `None`
    /// (the default) sends `https` over TLS and `http` without it. HTTP/3
    /// calls send it too (`https` by default). It changes only the
    /// pseudo-header: whether the connection uses TLS is unchanged.
    pub fn http2_scheme(mut self, scheme: impl Into<Option<Scheme>>) -> Self {
        self.scheme = scheme.into();
        self
    }

    /// How many HTTP/2 connections a channel may open to one address when
    /// the server limits the streams of each, as `maxConnectionsPerSubchannel`
    /// does in gRPC's connection scaling (gRFC A105). Default 1; at most
    /// [`MAX_CONNECTIONS_PER_ADDRESS`](Self::MAX_CONNECTIONS_PER_ADDRESS); 0 and `None` count as 1.
    ///
    /// A call goes on the first connection with a stream to spare under the
    /// server's `SETTINGS_MAX_CONCURRENT_STREAMS`. When every one is at its
    /// limit, the channel opens another, up to this many; past that, or if
    /// the dial fails, the call waits on the least busy connection for a
    /// stream to end. Extra connections live on the channel's core, like the
    /// first one, and close when the channel does. In a balanced channel the
    /// limit applies to each address. In a
    /// [`CoreAwareChannel`](super::CoreAwareChannel) it applies per address,
    /// and per core for steered connections: each server core it steers to
    /// gets up to this many.
    pub fn max_connections_per_address(mut self, max: impl Into<Option<usize>>) -> Self {
        self.max_connections = max
            .into()
            .unwrap_or(1)
            .clamp(1, Self::MAX_CONNECTIONS_PER_ADDRESS);
        self
    }

    /// The most connections [`max_connections_per_address`](Self::max_connections_per_address) allows.
    pub const MAX_CONNECTIONS_PER_ADDRESS: usize = 10;

    /// Sets `TCP_NODELAY` on each connection (on by default): gRPC sends
    /// small frames it wants delivered now, and without it they wait on
    /// delayed ACKs.
    pub fn tcp_nodelay(mut self, enabled: bool) -> Self {
        self.tcp.nodelay = enabled;
        self
    }

    /// Sends writes of at least `threshold` bytes zero-copy (io_uring
    /// `SEND_ZC`), as gRPC C++'s `GRPC_ARG_TCP_TX_ZEROCOPY_ENABLED` with
    /// its send-bytes threshold (C++ uses 16 KiB). `None`, the default,
    /// sends every write the ordinary way.
    ///
    /// Each such write is copied once into a buffer the kernel then sends
    /// from without copying it again; the buffer lives until the server
    /// acknowledges the data. That saves CPU on large messages over a real
    /// network, and gains nothing over loopback, where the kernel copies
    /// anyway. A few such buffers per connection may wait for
    /// acknowledgement at once; past that, the next large write waits.
    ///
    /// Applies on io_uring (Linux 6.0 or later for `SEND_ZC`; earlier
    /// kernels send the ordinary way) to the channel's TCP connections. Not
    /// to HTTP/3, Unix sockets or connectors of your own.
    pub fn tcp_tx_zerocopy(mut self, threshold: impl Into<Option<usize>>) -> Self {
        self.tcp.tx_zerocopy = threshold.into();
        self
    }

    /// Sets TCP keep-alive on each connection (off by default), so the
    /// channel finds a server that vanished without a word, a killed node
    /// or a network partition, even when no call is open and HTTP/2
    /// keep-alive PINGs are off.
    ///
    /// `idle` is the time without traffic before the first probe
    /// (`TCP_KEEPIDLE`; whole seconds on most systems); `None` turns
    /// keep-alive off. The interval and retry count, set with
    /// [`tcp_keepalive_interval`](Self::tcp_keepalive_interval) and
    /// [`tcp_keepalive_retries`](Self::tcp_keepalive_retries), keep the
    /// operating system's values when unset.
    pub fn tcp_keepalive(mut self, idle: impl Into<Option<Duration>>) -> Self {
        self.tcp.set_keepalive_time(idle.into());
        self
    }

    /// The time between TCP keep-alive probes (`TCP_KEEPINTVL`), once
    /// [`tcp_keepalive`](Self::tcp_keepalive) turns it on. `None` keeps the
    /// operating system's value.
    pub fn tcp_keepalive_interval(mut self, interval: impl Into<Option<Duration>>) -> Self {
        self.tcp.set_keepalive_interval(interval.into());
        self
    }

    /// How many unanswered TCP keep-alive probes drop the connection
    /// (`TCP_KEEPCNT`), once [`tcp_keepalive`](Self::tcp_keepalive) turns it
    /// on. `None` keeps the operating system's value.
    pub fn tcp_keepalive_retries(mut self, retries: impl Into<Option<u32>>) -> Self {
        self.tcp.set_keepalive_retries(retries.into());
        self
    }

    /// The local (source) address of each connection: the socket binds to
    /// `address`, with a port the system picks, before it connects. `None`
    /// (the default) lets the system choose. As tonic's
    /// `Endpoint::local_address`.
    ///
    /// The address applies to the target's addresses of its family only:
    /// with an IPv4 local address, IPv6 addresses are dialed from the
    /// system's choice of source, and the other way round. It binds the UDP
    /// socket of an HTTP/3 connection too. A
    /// [`connector`](Self::connector) dials as it likes, so it doesn't
    /// apply there.
    ///
    /// ```
    /// use std::net::{IpAddr, Ipv4Addr};
    ///
    /// use grpc_compio::client::Endpoint;
    ///
    /// let endpoint = Endpoint::from_static("http://10.0.0.7:50051")
    ///     .local_address(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
    /// # drop(endpoint);
    /// ```
    pub fn local_address(mut self, address: impl Into<Option<IpAddr>>) -> Self {
        self.tcp.local_address = address.into();
        self
    }

    /// How long a connection attempt runs alone before the next address is
    /// tried alongside it (Happy Eyeballs, RFC 8305 and gRFC A61): when the
    /// endpoint's target resolves to several addresses, and between the
    /// addresses of a balanced channel's `pick_first` policy. 250 ms by
    /// default. As gRPC C++'s connection attempt delay
    /// (`grpc.happy_eyeballs_connection_attempt_delay_ms`), it is clamped
    /// to between 100 ms and 2 s.
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use grpc_compio::client::Endpoint;
    ///
    /// let endpoint = Endpoint::from_static("http://backend.example:50051")
    ///     .happy_eyeballs_delay(Duration::from_millis(100));
    /// # drop(endpoint);
    /// ```
    pub fn happy_eyeballs_delay(mut self, delay: Duration) -> Self {
        self.happy_eyeballs_delay = delay.clamp(
            Self::MIN_HAPPY_EYEBALLS_DELAY,
            Self::MAX_HAPPY_EYEBALLS_DELAY,
        );
        self
    }

    const MIN_HAPPY_EYEBALLS_DELAY: Duration = Duration::from_millis(100);
    const MAX_HAPPY_EYEBALLS_DELAY: Duration = Duration::from_secs(2);

    /// The Happy Eyeballs connection attempt delay.
    pub(crate) fn happy_eyeballs_delay_value(&self) -> Duration {
        self.happy_eyeballs_delay
    }

    /// Whether `TCP_NODELAY` is set on each connection
    /// ([`tcp_nodelay`](Self::tcp_nodelay)).
    pub fn get_tcp_nodelay(&self) -> bool {
        self.tcp.nodelay
    }

    /// The [`connect_timeout`](Self::connect_timeout) set, if any.
    pub fn get_connect_timeout(&self) -> Option<Duration> {
        self.connect_timeout
    }

    /// The TCP keep-alive idle time ([`tcp_keepalive`](Self::tcp_keepalive)):
    /// `None` while keep-alive is off.
    pub fn get_tcp_keepalive(&self) -> Option<Duration> {
        self.tcp.keepalive_time()
    }

    /// The [`tcp_keepalive_interval`](Self::tcp_keepalive_interval) set, if
    /// any.
    pub fn get_tcp_keepalive_interval(&self) -> Option<Duration> {
        self.tcp.keepalive_interval()
    }

    /// The [`tcp_keepalive_retries`](Self::tcp_keepalive_retries) set, if
    /// any.
    pub fn get_tcp_keepalive_retries(&self) -> Option<u32> {
        self.tcp.keepalive_retries()
    }

    /// The `TCP_USER_TIMEOUT` each connection gets
    /// ([`tcp_user_timeout`](Self::tcp_user_timeout)): the one set, else the
    /// [`keep_alive_timeout`](Self::keep_alive_timeout) while keep-alive
    /// PINGs are on (gRFC A18). `None` when neither applies.
    pub fn get_tcp_user_timeout(&self) -> Option<Duration> {
        self.tcp_options().user_timeout()
    }

    /// Sets `TCP_USER_TIMEOUT` on each connection (gRFC A18): how long data
    /// the channel sent may go unacknowledged before the kernel drops the
    /// connection, so a server that stopped acknowledging (a killed node, a
    /// network that drops packets) is found without waiting for keep-alive.
    /// Whole milliseconds.
    ///
    /// Unset, it is the [`keep_alive_timeout`](Self::keep_alive_timeout)
    /// (20 s by default) while keep-alive PINGs are on
    /// ([`http2_keep_alive_interval`](Self::http2_keep_alive_interval), off
    /// by default), else left unset, as in gRPC C++. `None` leaves the
    /// option unset.
    ///
    /// Linux only: elsewhere the setting does nothing.
    pub fn tcp_user_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.tcp.set_user_timeout(timeout.into());
        self
    }

    /// The TCP options set on each connection, with the user timeout that
    /// follows the keep-alive (gRFC A18).
    pub(crate) fn tcp_options(&self) -> TcpOptions {
        let mut tcp = self.tcp;
        tcp.set_keepalive_user_timeout(self.keep_alive().map(|keep_alive| keep_alive.timeout));
        tcp
    }

    /// Reports channels made from this endpoint to `channelz`: the channel,
    /// with its calls, state and trace; a subchannel for each address, with
    /// its own; and each connection, with its streams and messages. A
    /// balanced channel takes this setting from its first endpoint (or its
    /// template). Without it, the channel counts nothing.
    pub fn channelz(mut self, channelz: &crate::channelz::Channelz) -> Self {
        self.channelz = Some(channelz.clone());
        self
    }

    pub(crate) fn channelz_value(&self) -> Option<&crate::channelz::Channelz> {
        self.channelz.as_ref()
    }

    /// Has `observer` see every call on the channels made from this
    /// endpoint, after the observers added before it: for metrics, tracing
    /// and logging. See [`Channel::observer`](super::Channel::observer),
    /// which adds an observer to one channel. A balanced channel takes this
    /// setting from its first endpoint (or its template).
    ///
    /// The endpoint is `Send`, so `observer` must be too: channels on every
    /// core share it. An observer that isn't `Send` goes on each core's
    /// channel with [`Channel::observer`](super::Channel::observer).
    pub fn observer(mut self, observer: impl crate::service::CallObserver + Send + Sync) -> Self {
        self.observers.push(observer);
        self
    }

    pub(crate) fn observers_value(&self) -> &super::observe::EndpointObservers {
        &self.observers
    }

    /// Has the channels made from this endpoint write each call attempt's
    /// trace context into its request metadata with `propagator`, for
    /// distributed tracing (gRFC A72): it runs once per attempt, retries
    /// and hedges included, inside the attempt's `grpc.client.attempt`
    /// span. `grpc-compio-otel`'s `OtelPropagator` sends OpenTelemetry's
    /// context as W3C `traceparent` or `grpc-trace-bin`. A balanced channel
    /// takes this setting from its first endpoint (or its template).
    pub fn trace_propagator(mut self, propagator: impl crate::service::TracePropagator) -> Self {
        self.trace_propagator = Some(crate::service::Propagator::new(propagator));
        self
    }

    pub(crate) fn trace_propagator_value(&self) -> Option<&crate::service::Propagator> {
        self.trace_propagator.as_ref()
    }

    /// This endpoint without its observers: for the channels a channel
    /// that observes its calls itself opens underneath.
    pub(crate) fn without_observers(mut self) -> Self {
        self.observers = Default::default();
        self
    }

    /// This endpoint without its concurrency and rate limits: for the
    /// channels under a core-aware channel, which keeps the limits itself.
    pub(crate) fn without_limits(mut self) -> Self {
        self.concurrency_limit = None;
        self.rate_limit = None;
        self
    }

    /// Has the load-balancing policies of channels made from this endpoint
    /// record their metrics into `recorder` (gRFC A78's pick_first and
    /// weighted_round_robin metrics; see [`metrics`](crate::metrics)). A
    /// balanced channel takes this setting from its first endpoint (or its
    /// template). Their `grpc.target` is the
    /// [`metrics_target`](Self::metrics_target), by default the target
    /// [`Channel::from_target`](super::Channel::from_target) was given, or
    /// else the endpoint's URI.
    ///
    /// ```
    /// use std::sync::Arc;
    ///
    /// use grpc_compio::client::Endpoint;
    /// use grpc_compio::metrics::{MetricDescriptor, MetricsRecorder};
    ///
    /// struct Log;
    ///
    /// impl MetricsRecorder for Log {
    ///     fn add_counter(&self, m: &MetricDescriptor, v: u64, labels: &[&str], _: &[&str]) {
    ///         println!("{} {labels:?} += {v}", m.name);
    ///     }
    ///     fn record_histogram(&self, m: &MetricDescriptor, v: f64, labels: &[&str], _: &[&str]) {
    ///         println!("{} {labels:?}: {v}", m.name);
    ///     }
    ///     fn record_gauge(&self, m: &MetricDescriptor, v: i64, labels: &[&str], _: &[&str]) {
    ///         println!("{} {labels:?} = {v}", m.name);
    ///     }
    /// }
    ///
    /// let endpoint = Endpoint::from_static("http://[::1]:50051")
    ///     .metrics_recorder(Arc::new(Log))
    ///     .metrics_target("dns:///[::1]:50051");
    /// ```
    pub fn metrics_recorder(mut self, recorder: std::sync::Arc<dyn MetricsRecorder>) -> Self {
        self.metrics_recorder = Some(RecorderSetting(recorder));
        self
    }

    /// The `grpc.target` the channel's policies record their metrics with
    /// (see [`metrics_recorder`](Self::metrics_recorder)): the channel's
    /// target, as `dns:///example.com:443` or `xds:///service`.
    pub fn metrics_target(mut self, target: impl Into<String>) -> Self {
        self.metrics_target = Some(std::sync::Arc::from(target.into()));
        self
    }

    /// What the channel's policies and subchannels record into: the
    /// endpoint's recorder and the globally registered ones enabled for the
    /// channel, with `target` (the channel's) unless a metrics target was
    /// set.
    pub(crate) fn metrics_scope(&self, target: &str) -> MetricsScope {
        let own = self
            .metrics_recorder
            .as_ref()
            .map(|RecorderSetting(recorder)| recorder.clone());
        let authority = match self.authority_value() {
            Some(authority) => authority.as_str(),
            None => self.uri().authority().map_or("", |a| a.as_str()), // coverage: unreachable (every endpoint has an authority value)
        };
        let target = self.metrics_target.as_deref().unwrap_or(target);
        MetricsScope::for_channel(own, target, authority)
    }

    /// The HTTP/2 window of each stream. Default 1 MiB.
    pub fn initial_stream_window_size(mut self, size: impl Into<Option<u32>>) -> Self {
        if let Some(size) = size.into() {
            self.stream_window = size;
        }
        self
    }

    /// Sizes the HTTP/2 windows to the connection's bandwidth-delay
    /// product: stream windows start at the configured size (1 MiB by
    /// default) and grow, up to 16 MiB, while the server sends faster than
    /// they allow; the connection window likewise grows past its configured
    /// size if the estimate does. Windows never shrink below what is
    /// configured, so a fast local link loses nothing. Off by default.
    pub fn http2_adaptive_window(mut self, enabled: impl Into<Option<bool>>) -> Self {
        self.adaptive_window = enabled.into().unwrap_or(false);
        self
    }

    pub(crate) fn adaptive_window(&self) -> bool {
        self.adaptive_window
    }

    /// The HTTP/2 window of the connection. Default 16 MiB.
    pub fn initial_connection_window_size(mut self, size: impl Into<Option<u32>>) -> Self {
        if let Some(size) = size.into() {
            self.connection_window = size;
        }
        self
    }

    /// The largest HTTP/2 frame the channel accepts, announced in
    /// `SETTINGS_MAX_FRAME_SIZE`: a server that sends a bigger one loses
    /// the connection (`FRAME_SIZE_ERROR`). Default 16 KiB, HTTP/2's; a
    /// size outside HTTP/2's range (16 KiB to 16 MiB - 1) is moved into it.
    pub fn max_frame_size(mut self, size: impl Into<Option<u32>>) -> Self {
        self.max_frame_size = size.into().map(crate::transport::legal_frame_size);
        self
    }

    /// The most streams the channel may reset because the server broke the
    /// protocol on them (invalid frames, for one): past it, the channel
    /// sends `GOAWAY` with `ENHANCE_YOUR_CALM` and closes the connection,
    /// as the server's `http2_max_local_error_reset_streams` does for clients.
    /// Default (`None`): h2's, 1024. There is no setting for no limit.
    pub fn http2_max_local_error_reset_streams(mut self, max: impl Into<Option<usize>>) -> Self {
        self.max_local_error_reset_streams = max.into();
        self
    }

    /// The most response metadata the channel takes: the size of a header
    /// block (the response headers, or the trailers), counted as HTTP/2
    /// counts a header list (each name and value plus 32 bytes). Announced
    /// in `SETTINGS_MAX_HEADER_LIST_SIZE` (on HTTP/3,
    /// `SETTINGS_MAX_FIELD_SECTION_SIZE`); a call that receives more fails
    /// with `RESOURCE_EXHAUSTED`. Past four times the limit over HTTP/2, h2
    /// resets the stream itself, and past 16 times it closes the connection. This is gRPC C++'s hard limit
    /// (`GRPC_ARG_ABSOLUTE_MAX_METADATA_SIZE`). Default 16 KiB, or 1.25
    /// times a larger
    /// [`http2_soft_max_header_list_size`](Self::http2_soft_max_header_list_size).
    ///
    /// Request metadata too big for what the server announced fails the
    /// call with `RESOURCE_EXHAUSTED` before it goes out.
    pub fn http2_max_header_list_size(mut self, size: impl Into<Option<u32>>) -> Self {
        self.header_limits.set_hard(size.into());
        self
    }

    /// Response metadata above this size fails the call at random with
    /// `RESOURCE_EXHAUSTED`, more often the closer it comes to
    /// [`http2_max_header_list_size`](Self::http2_max_header_list_size).
    /// This is gRPC C++'s soft limit (`GRPC_ARG_MAX_METADATA_SIZE`).
    /// Default 8 KiB, or 0.8 times a larger hard limit; never above the
    /// hard limit.
    pub fn http2_soft_max_header_list_size(mut self, size: impl Into<Option<u32>>) -> Self {
        self.header_limits.set_soft(size.into());
        self
    }

    /// The HPACK table the server may use to compress the headers it sends
    /// the channel, announced in `SETTINGS_HEADER_TABLE_SIZE`. Default 4096
    /// bytes, HTTP/2's. HTTP/2 only.
    pub fn http2_header_table_size(mut self, size: impl Into<Option<u32>>) -> Self {
        self.header_table_size = size.into();
        self
    }

    /// The largest HPACK table the channel uses to compress the headers it
    /// sends, whatever the server offers (gRPC C++'s
    /// `GRPC_ARG_HTTP2_HPACK_TABLE_SIZE_ENCODER`); 0 sends every header in
    /// full. Default: the table the server offers (4096 bytes unless it
    /// says). HTTP/2 only.
    pub fn http2_encoder_header_table_size(mut self, size: impl Into<Option<u32>>) -> Self {
        self.encoder_header_table_size = size.into();
        self
    }

    pub(crate) fn max_frame_size_value(&self) -> Option<u32> {
        self.max_frame_size
    }

    pub(crate) fn max_local_error_reset_streams_value(&self) -> Option<usize> {
        self.max_local_error_reset_streams
    }

    pub(crate) fn header_limits(&self) -> HeaderLimits {
        self.header_limits
    }

    pub(crate) fn header_table_size_value(&self) -> Option<u32> {
        self.header_table_size
    }

    pub(crate) fn encoder_header_table_size(&self) -> Option<u32> {
        self.encoder_header_table_size
    }

    /// A user agent, sent before grpc-compio's own, as gRPC C++'s
    /// `grpc.primary_user_agent`.
    pub fn user_agent(mut self, user_agent: impl AsRef<str>) -> Result<Self, Error> {
        self.user_agent_prefix = user_agent_part(user_agent.as_ref())?;
        self.build_user_agent();
        Ok(self)
    }

    /// A user agent, sent after grpc-compio's own, as gRPC C++'s
    /// `grpc.secondary_user_agent`. Calls carry
    /// `<user_agent> grpc-compio/<version> <suffix>`, leaving out the empty
    /// parts.
    pub fn user_agent_suffix(mut self, suffix: impl AsRef<str>) -> Result<Self, Error> {
        self.user_agent_suffix = user_agent_part(suffix.as_ref())?;
        self.build_user_agent();
        Ok(self)
    }

    /// Whether the user agent names grpc-compio (`grpc-compio/<version>`), as
    /// gRPC C++'s `grpc.surface_user_agent`. Default true. With `false` and
    /// no [`user_agent`](Self::user_agent) or
    /// [`user_agent_suffix`](Self::user_agent_suffix), calls carry only the
    /// `user-agent` their own metadata has, if any.
    pub fn surface_user_agent(mut self, send: bool) -> Self {
        self.surface_user_agent = send;
        self.build_user_agent();
        self
    }

    /// Joins the user agent's non-empty parts.
    fn build_user_agent(&mut self) {
        let surface = if self.surface_user_agent {
            SURFACE_USER_AGENT
        } else {
            ""
        };
        let parts = [
            self.user_agent_prefix.as_str(),
            surface,
            self.user_agent_suffix.as_str(),
        ];
        let joined = parts
            .into_iter()
            .filter(|part| !part.is_empty())
            .collect::<Vec<_>>()
            .join(" ");
        // Each part is a valid header value, so their join is too.
        self.user_agent = HeaderValue::try_from(joined)
            .ok()
            .filter(|value| !value.is_empty());
    }

    /// Dials with TLS, using `config`.
    ///
    /// The server must select HTTP/2 with ALPN, as grpc-go requires. (Or
    /// select none, with
    /// [`ClientTlsConfig::assume_http2`](crate::transport::ClientTlsConfig::assume_http2).) An
    /// `https` endpoint needs this; an `http` one with it uses TLS too.
    ///
    /// # Errors
    ///
    /// [`Error::Tls`] if there is no CA certificate, a certificate or key
    /// doesn't parse, or the server name is invalid.
    /// [`Error::Config`] if the endpoint has a
    /// [`handshaker`](Self::handshaker_with).
    #[cfg(feature = "tls")]
    pub fn tls_config(mut self, config: crate::transport::ClientTlsConfig) -> Result<Self, Error> {
        if self.handshaker.is_some() {
            return Err(both_secured());
        }
        self.tls = Some(config.build(self.uri.host().unwrap_or_default())?);
        Ok(self)
    }

    /// Dials with TLS that was built already, replacing any
    /// [`tls_config`](Self::tls_config): for transport security that comes
    /// with the endpoint from elsewhere, as xDS gives it per endpoint
    /// (gRFC A29). Building happens once, in
    /// [`TransportSecurity::new`](crate::transport::TransportSecurity::new);
    /// this only names the server.
    ///
    /// # Errors
    ///
    /// [`Error::Tls`] if the server name is invalid.
    /// [`Error::Config`] if the endpoint has a
    /// [`handshaker`](Self::handshaker_with).
    #[cfg(feature = "tls")]
    pub fn transport_security(
        mut self,
        security: &crate::transport::TransportSecurity,
    ) -> Result<Self, Error> {
        if self.handshaker.is_some() {
            return Err(both_secured());
        }
        self.tls = Some(security.for_host(self.uri.host().unwrap_or_default())?);
        Ok(self)
    }

    /// How long the TLS handshake of a new connection may take, on its own:
    /// a server that doesn't finish it in time fails the dial, which backs
    /// off as any failed dial does. Default (and `None`): no limit but the
    /// dial's [`connect_timeout`](Self::connect_timeout), which covers the
    /// TCP connect and the handshake together, as in gRPC C++. HTTP/3's
    /// handshake has its own limit (see [`http3`](Self::http3)).
    #[cfg(feature = "tls")]
    pub fn tls_handshake_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.tls_handshake_timeout = timeout.into();
        self
    }

    /// The [`tls_handshake_timeout`](Self::tls_handshake_timeout) set, if any.
    #[cfg(feature = "tls")]
    pub fn get_tls_handshake_timeout(&self) -> Option<Duration> {
        self.tls_handshake_timeout
    }

    /// The TLS to dial with, if any.
    #[cfg(feature = "tls")]
    pub(crate) fn tls(&self) -> Option<&crate::transport::tls::ClientTls> {
        self.tls.as_ref()
    }

    /// Whether calls go over TLS: an `https` endpoint, or one with a TLS
    /// config.
    pub(crate) fn is_tls(&self) -> bool {
        #[cfg(feature = "tls")]
        if self.tls.is_some() {
            return true;
        }
        self.uri.scheme_str() == Some("https")
    }

    /// Secures each connection this endpoint dials with a handshaker that
    /// `make` makes on the core that dials, once for each connection: the
    /// way to use transport security other than TLS, such as ALTS. See
    /// [`ClientHandshaker`](crate::transport::ClientHandshaker).
    ///
    /// The handshake runs where TLS would, after dialing (and any proxy
    /// tunnel) and within the connect timeout. Call credentials go by the
    /// handshaker's [`AUTH_INFO`](crate::transport::ClientHandshaker::AUTH_INFO).
    /// HTTP/3 doesn't run over a handshaker: [`http3(true)`](Self::http3)
    /// fails every dial, and the endpoint never moves to HTTP/3.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] if the endpoint uses TLS: an `https` URI, or a
    /// [`tls_config`](Self::tls_config). A connection is secured once.
    pub fn handshaker_with<H, F>(mut self, make: F) -> Result<Self, Error>
    where
        H: crate::transport::ClientHandshaker,
        F: Fn() -> H + Send + Sync + 'static,
    {
        if self.is_tls() {
            return Err(both_secured());
        }
        self.handshaker = Some(crate::transport::handshake::ClientHandshakerSource::client(
            make,
        ));
        Ok(self)
    }

    /// The handshaker that secures each connection, if any.
    pub(crate) fn handshaker(
        &self,
    ) -> Option<&crate::transport::handshake::ClientHandshakerSource> {
        self.handshaker.as_ref()
    }

    /// Makes calls over HTTP/3 (QUIC) instead of HTTP/2.
    ///
    /// HTTP/3 runs over TLS only: set the client's TLS with
    /// [`tls_config`](Self::tls_config), as for HTTP/2 over TLS; the server
    /// must select `h3` with ALPN. Requests go with the `https` scheme, unless
    /// [`http2_scheme`](Self::http2_scheme) sets another. The
    /// windows apply to QUIC, and QUIC pings keep the connection alive:
    /// every keep-alive interval, or without one every 15 s (or half the
    /// [idle timeout](Self::http3_idle_timeout), if shorter), since QUIC
    /// closes a connection that is quiet for its idle timeout.
    ///
    /// Without this setting, an `https` endpoint starts on HTTP/2 and moves
    /// to HTTP/3 when the server advertises it (`alt-svc: h3=":port"`, as a
    /// grpc-compio server serving both does): new connections to that server
    /// go over HTTP/3, for as long as the advertisement lasts. Calls already
    /// running stay on their connection. If QUIC fails (UDP blocked, no
    /// handshake in half the connect timeout, at most 3 s), the client stays on
    /// HTTP/2 and tries HTTP/3 again after a backoff, from 1 s doubling up
    /// to 5 min. `http3(false)` keeps the endpoint on HTTP/2.
    #[cfg(feature = "http3")]
    pub fn http3(mut self, enabled: bool) -> Self {
        self.http3 = Some(enabled);
        self
    }

    /// Also looks up the target's grpclb balancers in DNS, for the built-in
    /// `dns:` resolver of a channel made with
    /// [`Channel::from_target_with`](super::Channel::from_target_with): the
    /// `_grpclb._tcp.<host>` SRV records, each target's addresses, handed to
    /// the policy as [`GrpclbBalancers`](super::lb::GrpclbBalancers) (gRFC
    /// A5). Default false, as gRPC C++'s `GRPC_ARG_DNS_ENABLE_SRV_QUERIES`.
    /// See [`DnsResolver::srv_queries`](super::resolver::DnsResolver::srv_queries).
    /// A resolver registered for `dns` in place of the built-in one doesn't
    /// see it.
    #[cfg(feature = "dns-records")]
    pub fn dns_srv_queries(mut self, enabled: bool) -> Self {
        self.dns_srv_queries = enabled;
        self
    }

    /// Whether the built-in `dns:` resolver looks up grpclb SRV records.
    #[cfg(feature = "dns-records")]
    pub(crate) fn has_dns_srv_queries(&self) -> bool {
        self.dns_srv_queries
    }

    /// How long an HTTP/3 (QUIC) connection may stay quiet before it
    /// closes: no packet either way, keep-alive PINGs included. Default
    /// 30 s; `None`, zero, or more than a year never closes a quiet
    /// connection. QUIC uses the lower of the client's and the server's
    /// timeouts. The client pings to keep its connections from going idle
    /// (see [`http3`](Self::http3)).
    #[cfg(feature = "http3")]
    pub fn http3_idle_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.http3_quic.idle_timeout = timeout.into();
        self
    }

    /// The congestion controller of the HTTP/3 (QUIC) connections, for
    /// what the client sends. Default [`CongestionControl::Cubic`](crate::transport::CongestionControl::Cubic).
    #[cfg(feature = "http3")]
    pub fn http3_congestion_control(
        mut self,
        control: crate::transport::CongestionControl,
    ) -> Self {
        self.http3_quic.congestion = control;
        self
    }

    /// Sends calls safe to repeat in HTTP/3 0-RTT early data when the
    /// client resumes a TLS session with the server (from an earlier
    /// connection of this endpoint), saving the handshake's round trip.
    /// Off by default; the server must take early data too
    /// ([`Server::http3_early_data`](crate::server::Server::http3_early_data)).
    ///
    /// An attacker can replay early data, so only a call marked
    /// [idempotent](crate::Request::set_idempotent) goes out before the
    /// handshake completes: generated clients mark the methods whose proto
    /// `idempotency_level` is `NO_SIDE_EFFECTS` or `IDEMPOTENT`. Every
    /// other call waits for the handshake. If the server turns the early
    /// data down, the calls sent in it are retried once after the
    /// handshake, as a refused stream is. Only an endpoint with one address
    /// dials in 0-RTT: with several, the dials race (Happy Eyeballs), and an
    /// early one would win whether its address answers or not.
    #[cfg(feature = "http3")]
    pub fn http3_early_data(mut self, enabled: bool) -> Self {
        self.http3_early_data = enabled;
        self
    }

    /// Whether HTTP/3 sends safe calls in 0-RTT early data.
    #[cfg(feature = "http3")]
    pub(crate) fn early_data(&self) -> bool {
        self.http3_early_data
    }

    /// Whether this dial may send early data: not the one right after the
    /// server turned it down.
    #[cfg(feature = "http3")]
    pub(crate) fn dial_early(&self) -> bool {
        use std::sync::atomic::Ordering;
        self.http3_early_data && !self.early_turned_down.swap(false, Ordering::Relaxed)
    }

    /// Tells the next dial the server turned the early data down.
    #[cfg(feature = "http3")]
    pub(crate) fn early_turned_down(&self) -> std::sync::Arc<std::sync::atomic::AtomicBool> {
        self.early_turned_down.clone()
    }

    /// The QUIC settings of this endpoint's HTTP/3 connections.
    #[cfg(feature = "http3")]
    pub(crate) fn http3_quic(&self) -> crate::transport::http3::QuicTuning {
        self.http3_quic
    }

    /// Whether calls go over HTTP/3 only.
    #[cfg(feature = "http3")]
    pub(crate) fn is_http3(&self) -> bool {
        self.http3 == Some(true)
    }

    /// The server's authority (`host:port`), the key of what it advertised,
    /// when this endpoint may move to HTTP/3 on its advertisement.
    #[cfg(feature = "http3")]
    pub(crate) fn discovery_key(&self) -> Option<String> {
        if self.http3.is_some() || !self.is_tls() || !matches!(self.target, Target::Tcp) {
            return None;
        }
        Some(self.uri.authority()?.to_string())
    }

    /// Adds call credentials: metadata, such as a
    /// [`BearerToken`](crate::credentials::BearerToken), that every call on
    /// the endpoint's channels carries. Call again to add more (composite
    /// call credentials); they are asked in the order they were added.
    ///
    /// Credentials that need transport security (the default) are sent only
    /// over TLS, or local credentials on a Unix socket or in-process
    /// transport. Elsewhere calls fail with `Unauthenticated` before they
    /// open. A balanced channel uses its first endpoint's (or its
    /// template's) call credentials for every call.
    ///
    /// Each channel made from the endpoint gets its own clone. For
    /// credentials that can't be cloned or sent to another thread, use
    /// [`call_credentials_with`](Self::call_credentials_with).
    pub fn call_credentials<C>(mut self, credentials: C) -> Self
    where
        C: crate::credentials::CallCredentials + Clone + Send + Sync,
    {
        self.call_credentials.push(credentials);
        self
    }

    /// Adds call credentials that `make` makes for each channel, on the
    /// channel's core, when the channel is created: credentials that hold
    /// per-core state (an `Rc`, a channel to a token service) need not be
    /// `Send`. Otherwise as [`call_credentials`](Self::call_credentials).
    pub fn call_credentials_with<C, F>(mut self, make: F) -> Self
    where
        C: crate::credentials::CallCredentials,
        F: Fn() -> C + Send + Sync + 'static,
    {
        self.call_credentials.push_with(make);
        self
    }

    /// Secures connections as `credentials` say, and adds their call
    /// credentials, if any: see
    /// [`ChannelCredentials`](crate::credentials::ChannelCredentials).
    /// Replaces an earlier [`tls_config`](Self::tls_config),
    /// [`handshaker`](Self::handshaker_with) or local setting; call
    /// credentials add to those already set.
    ///
    /// # Errors
    ///
    /// [`Error::Tls`] as [`tls_config`](Self::tls_config).
    pub fn credentials(
        mut self,
        credentials: crate::credentials::ChannelCredentials,
    ) -> Result<Self, Error> {
        use crate::credentials::ChannelKind;
        #[cfg(feature = "tls")]
        {
            self.tls = None;
        }
        self.local = false;
        self.handshaker = None;
        match credentials.kind {
            ChannelKind::Insecure => {}
            #[cfg(feature = "tls")]
            ChannelKind::Tls(config) => self = self.tls_config(*config)?,
            ChannelKind::Local => self.local = true,
        }
        self.call_credentials.extend(&credentials.calls);
        Ok(self)
    }

    /// An endpoint whose every dial fails: for settings that can't be
    /// applied, where falling back to weaker ones would be wrong.
    #[cfg(feature = "tls")]
    pub(crate) fn unusable(mut self) -> Self {
        self.target = Target::Unusable("its transport security cannot be applied");
        self
    }

    /// Whether only peers on this machine may be dialed.
    pub(crate) fn is_local_only(&self) -> bool {
        self.local
    }

    /// How well the endpoint's connections are protected: as its
    /// handshaker says when it has one; privacy and integrity over TLS, or
    /// with local credentials over a Unix socket or in-process; none
    /// otherwise.
    pub(crate) fn security_level(&self) -> crate::credentials::SecurityLevel {
        use crate::credentials::SecurityLevel;
        if let Some(handshaker) = &self.handshaker {
            return handshaker.auth_info().security_level();
        }
        let on_machine = !matches!(self.target, Target::Tcp | Target::Custom(_));
        // A TLS config, not the `https` scheme: without a config the dial
        // fails, and nothing is private.
        #[cfg(feature = "tls")]
        let tls = self.tls.is_some();
        #[cfg(not(feature = "tls"))]
        let tls = false;
        if tls || (self.local && on_machine) {
            SecurityLevel::PrivacyAndIntegrity
        } else {
            SecurityLevel::NoSecurity
        }
    }

    /// What a channel to this endpoint needs to apply its call credentials.
    pub(crate) fn call_credentials_binding(&self) -> std::rc::Rc<crate::credentials::Binding> {
        let authority = self.authority_value().map_or("", Authority::as_str);
        crate::credentials::Binding::new(
            &self.call_credentials,
            authority,
            self.security_level(),
            self.timeout,
        )
    }

    /// Connects now, returning a channel once the connection is up.
    pub async fn connect(&self) -> Result<Channel, Error> {
        let channel = self.connect_lazy();
        channel.ready().await.map_err(Error::Connect)?;
        Ok(channel)
    }

    /// A channel that connects when the first call needs it.
    pub fn connect_lazy(&self) -> Channel {
        Channel::new(self.clone())
    }

    /// Dials with `connector` instead of grpc-compio's own TCP, Unix socket
    /// or in-process dialing: see [`Connector`](super::Connector). TLS (with
    /// a [`tls_config`](Self::tls_config)) and HTTP/2 run over the streams
    /// it opens; the URI still names the server (its authority goes in
    /// every call, its host is the TLS server name). The endpoint's proxy
    /// and TCP options don't apply. HTTP/3 needs UDP and doesn't run over a
    /// connector: [`http3(true)`](Self::http3) fails every dial, and the
    /// endpoint never moves to HTTP/3 on a server's advertisement.
    ///
    /// The connector stays on this thread: channels made from the endpoint
    /// on another thread fail their calls with `UNAVAILABLE`. For channels
    /// on several cores, use [`connector_with`](Self::connector_with).
    pub fn connector<C: super::Connector>(mut self, connector: C) -> Self {
        self.target = Target::Custom(super::connector::ConnectorSource::local(connector));
        self
    }

    /// Dials with a connector that `make` makes on the core that dials,
    /// once for each connection attempt: for channels on several cores,
    /// since only `make` needs to be `Send`. Otherwise as
    /// [`connector`](Self::connector).
    pub fn connector_with<C, F>(mut self, make: F) -> Self
    where
        C: super::Connector,
        F: Fn() -> C + Send + Sync + 'static,
    {
        self.target = Target::Custom(super::connector::ConnectorSource::make(make));
        self
    }

    /// Connects now with `connector`, as [`connector`](Self::connector) and
    /// [`connect`](Self::connect).
    pub async fn connect_with_connector<C: super::Connector>(
        &self,
        connector: C,
    ) -> Result<Channel, Error> {
        self.clone().connector(connector).connect().await
    }

    /// A channel that dials with `connector` when the first call needs it,
    /// as [`connector`](Self::connector) and
    /// [`connect_lazy`](Self::connect_lazy).
    pub fn connect_with_connector_lazy<C: super::Connector>(&self, connector: C) -> Channel {
        self.clone().connector(connector).connect_lazy()
    }

    pub(crate) async fn resolve(&self) -> io::Result<Vec<SocketAddr>> {
        let host = self.uri.host().unwrap_or_default();
        let host = host.trim_start_matches('[').trim_end_matches(']');
        let default_port = if self.is_tls() { 443 } else { 80 };
        let port = self.uri.port_u16().unwrap_or(default_port);
        if let Ok(ip) = host.parse::<IpAddr>() {
            return Ok(vec![SocketAddr::new(ip, port)]);
        }
        rt::lookup_host(host, port).await
    }

    /// Connects through the HTTP CONNECT proxy `proxy` (gRFC A1), whatever
    /// the environment says.
    ///
    /// Without this, a TCP endpoint follows the environment, as gRPC does:
    /// the proxy in `grpc_proxy`, else `https_proxy`, else `http_proxy`
    /// (each also in upper case), unless `no_grpc_proxy` (else `no_proxy`)
    /// lists the endpoint's host. That list takes `*`, domains (which also
    /// cover their subdomains), IP addresses and `ip/prefix` ranges, each
    /// with an optional `:port`.
    ///
    /// Through a proxy, the client sends `CONNECT host:port` for the
    /// endpoint (with `Proxy-Authorization: Basic` when the proxy has a
    /// user), lets the proxy resolve the name, and then runs TLS, when the
    /// endpoint has it, and HTTP/2 through the tunnel. A channel whose
    /// resolver found the address asks for that address instead. HTTP/3,
    /// Unix socket and in-process endpoints never use a proxy.
    ///
    /// `None` connects directly, never through a proxy, whatever the
    /// environment says.
    pub fn proxy(mut self, proxy: impl Into<Option<super::Proxy>>) -> Self {
        self.proxy = match proxy.into() {
            Some(proxy) => super::proxy::ProxySetting::Explicit(proxy),
            None => super::proxy::ProxySetting::Off,
        };
        self
    }

    pub(crate) fn proxy_setting(&self) -> &super::proxy::ProxySetting {
        &self.proxy
    }

    pub(crate) fn target(&self) -> &Target {
        &self.target
    }

    /// The connect timeout set, if any.
    pub(crate) fn connect_timeout_setting(&self) -> Option<Duration> {
        self.connect_timeout
    }

    /// The connect timeout set, else the shortest one gRPC gives a dial.
    #[cfg(feature = "http3")]
    pub(crate) fn connect_timeout_value(&self) -> Duration {
        self.connect_timeout
            .unwrap_or(super::owner::backoff::MIN_CONNECT_TIMEOUT)
    }

    pub(crate) fn timeout_value(&self) -> Option<Duration> {
        self.timeout
    }

    /// The limits on the calls of a channel made from this endpoint.
    pub(crate) fn call_limits(&self) -> super::limit::CallLimits {
        super::limit::CallLimits::new(self.concurrency_limit, self.rate_limit)
    }

    pub(crate) fn idle_timeout_value(&self) -> Option<Duration> {
        self.idle_timeout
    }

    pub(crate) fn service_config_value(&self) -> Option<&super::service_config::ServiceConfig> {
        self.service_config.as_ref()
    }

    /// The replay buffer limits: per call, and for all the channel's calls.
    pub(crate) fn buffer_limits(&self) -> (usize, usize) {
        (self.per_call_buffer, self.channel_buffer)
    }

    pub(crate) fn keep_alive(&self) -> Option<KeepAlive> {
        self.keep_alive_interval.map(|interval| KeepAlive {
            interval,
            timeout: self.keep_alive_timeout,
            while_idle: self.keep_alive_while_idle,
            max_pings_without_data: self.max_pings_without_data,
        })
    }

    /// Steers each connection to one server core (`CONNECT core-K`).
    pub(crate) fn steer(mut self, to: super::steering::SteerTo) -> Self {
        self.steer = Some(to);
        self
    }

    pub(crate) fn steering(&self) -> Option<&super::steering::SteerTo> {
        self.steer.as_ref()
    }

    pub(crate) fn max_connections_value(&self) -> usize {
        self.max_connections
    }

    pub(crate) fn stream_window(&self) -> u32 {
        self.stream_window
    }

    pub(crate) fn connection_window(&self) -> u32 {
        self.connection_window
    }

    pub(crate) fn scheme_value(&self) -> Option<&Scheme> {
        self.scheme.as_ref()
    }

    pub(crate) fn user_agent_value(&self) -> Option<HeaderValue> {
        self.user_agent.clone()
    }
}

impl TryFrom<&'static str> for Endpoint {
    type Error = Error;

    fn try_from(s: &'static str) -> Result<Self, Error> {
        Self::from_shared(s)
    }
}

impl TryFrom<String> for Endpoint {
    type Error = Error;

    fn try_from(s: String) -> Result<Self, Error> {
        Self::from_shared(s)
    }
}

impl TryFrom<Uri> for Endpoint {
    type Error = Error;

    fn try_from(uri: Uri) -> Result<Self, Error> {
        Self::new(uri)
    }
}

/// The `cid:port` of a vsock target (what follows `vsock:`), both decimal.
pub(crate) fn parse_vsock(rest: &[u8]) -> Result<(u32, u32), Error> {
    let invalid = || {
        Error::InvalidUri(format!(
            "vsock:{}: want vsock:cid:port",
            String::from_utf8_lossy(rest)
        ))
    };
    let text = std::str::from_utf8(rest).map_err(|_| invalid())?;
    let (cid, port) = text.split_once(':').ok_or_else(invalid)?;
    let number = |s: &str| s.parse::<u32>().map_err(|_| invalid());
    Ok((number(cid)?, number(port)?))
}
