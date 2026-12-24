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
    /// Steers each connection to one server slot with `CONNECT slot-K`
    /// (a slot-aware channel's per-slot connections).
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
}

#[allow(
    unknown_lints,
    clippy::try_from_instead_of_from_str,
    reason = "public API, as tonic's Endpoint: a FromStr would be a new API"
)]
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

mod calls;
mod connect;
mod http2_settings;
mod http3_settings;
mod security;
mod tcp;
mod telemetry;
