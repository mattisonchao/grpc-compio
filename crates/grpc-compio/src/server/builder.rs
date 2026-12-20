//! The server: builder, router, accepting connections and serving their
//! calls.

use crate::util::later;
use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::{Duration, Instant};

use http::{HeaderMap, HeaderValue, StatusCode};
use tracing::Instrument;

use super::call::Budget;
use super::listener::{Listener, ListenerOptions};
use super::load::{CoreLoad, LoadShed};
use super::owner::queue::ConcurrencyLimit;
use super::shutdown::Watch;
use super::stop::CallStop;
use super::stream::ServerStream;
use crate::channelz::SocketNode;
use crate::codec::DEFAULT_MAX_RECV_MESSAGE_SIZE;
use crate::request::{CallArrived, ConnectInfo, ParentCall};
use crate::routing::{Core, Placement, Router as RouteRouter};
#[cfg(compio_sim)]
use crate::rt::sim::fault::Act;
use crate::server::redirect::CoreRouting;
use crate::server::{
    Call, CallFilter, CallHandle, CallState, DynService, NamedService, Outcome, Routes, Service,
    drive, head, trailers_only,
};
use crate::service::{
    CallObserver, CallType, Layer, Next, Observer, OverloadEvent, ServerLayers, panic_message,
};
use crate::trace::CallTrace;
use crate::transport::Error;
use crate::transport::header_limits::{self, HeaderLimits};
use crate::transport::tcp::TcpOptions;
use crate::{Status, rt};

/// How long a client has to start HTTP/2 on a new connection: grpc-go's
/// `connectionTimeout`.
/// TLS and a handshaker on one server: a connection is secured once.
#[cfg(feature = "tls")]
fn both_secured() -> Error {
    Error::Config(
        "a server secures its connections with TLS or with a handshaker, not both".to_owned(),
    )
}

const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(120);
const DEFAULT_KEEPALIVE_TIMEOUT: Duration = Duration::from_secs(20);

/// How long a connection goes without reading anything before the server
/// pings it, by default.
const DEFAULT_KEEPALIVE_INTERVAL: Duration = Duration::from_secs(2 * 60 * 60);

/// The least time between a client's pings, as grpc-go's and gRPC C++'s
/// servers default to.
const DEFAULT_KEEPALIVE_MIN_TIME: Duration = Duration::from_secs(5 * 60);

/// Server settings, copied into every connection.
#[derive(Debug, Clone)]
pub(super) struct Config {
    pub(super) initial_stream_window_size: u32,
    pub(super) initial_connection_window_size: u32,
    pub(super) adaptive_window: bool,
    pub(super) max_concurrent_streams: Option<u32>,
    pub(super) max_frame_size: Option<u32>,
    pub(super) header_limits: HeaderLimits,
    pub(super) header_table_size: Option<u32>,
    pub(super) encoder_header_table_size: Option<u32>,
    pub(super) timeout: Option<Duration>,
    pub(super) handshake_timeout: Duration,
    pub(super) keepalive_interval: Option<Duration>,
    pub(super) keepalive_timeout: Duration,
    /// Set on each TCP connection of a listener the server binds itself.
    pub(super) tcp: TcpOptions,
    /// How often clients may ping (gRFC A8); `None` lets them ping at will.
    pub(super) keepalive_min_time: Option<Duration>,
    pub(super) keepalive_permit_without_stream: bool,
    pub(super) max_connection_idle: Option<Duration>,
    pub(super) max_connection_age: Option<Duration>,
    pub(super) max_connection_age_grace: Option<Duration>,
    /// How long calls in flight get once a shutdown starts; `None` for as
    /// long as they need.
    pub(super) shutdown_grace: Option<Duration>,
    /// The most connections served at once on each core.
    pub(super) max_connections: Option<usize>,
    /// The most calls running at once on one connection.
    pub(super) concurrency_limit: Option<usize>,
    /// The most calls waiting on one connection; `None` for as many as run.
    pub(super) max_queued_per_connection: Option<usize>,
    /// When each core sheds calls.
    pub(super) load_shed: LoadShed,
    /// The compression level of responses that set none.
    pub(super) default_compression_level: Option<crate::codec::CompressionLevel>,
    /// What h2 responses advertise in `alt-svc`: HTTP/3, when served too.
    pub(super) alt_svc: Option<HeaderValue>,
    #[cfg(feature = "tls")]
    pub(super) tls: Option<crate::transport::tls::ServerTls>,
    /// Secures each connection in place of TLS.
    pub(super) handshaker: Option<crate::transport::handshake::ServerHandshakerSource>,
    /// Local credentials: only peers on this machine.
    pub(super) local_only: bool,
    /// Whether HTTP/3 connection IDs name this server's core, so a
    /// reuseport program can steer datagrams to it.
    #[cfg(feature = "http3")]
    pub(super) http3_steering: bool,
    /// The core HTTP/3 connection IDs name, when `serve_per_core_http3`
    /// runs the server (else the core from `Server::core`).
    #[cfg(feature = "http3")]
    pub(super) http3_core: Option<crate::routing::CoreId>,
    /// Decides per connection how to serve it.
    pub(super) gate: Option<Gate>,
    /// Looks at each request before it is checked as gRPC.
    pub(super) adapter: Option<super::adapter::Adapter>,
    /// Whether plaintext connections may speak HTTP/1.1.
    #[cfg(feature = "http1")]
    pub(super) accept_http1: bool,
    /// Which core-routing settings were given, checked before serving.
    pub(super) routing: RoutingSettings,
    /// The recorder [`Server::metrics_recorder`] names.
    pub(super) metrics_recorder: Option<Recorder>,
    /// Where connections record their metrics (gRFC A118): set when the
    /// server starts serving.
    pub(super) metrics: crate::metrics::MetricsScope,
}

/// A metrics recorder, in a config that is `Debug`.
#[derive(Clone)]
pub(super) struct Recorder(pub(super) std::sync::Arc<dyn crate::metrics::MetricsRecorder>);

impl fmt::Debug for Recorder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("MetricsRecorder")
    }
}

/// Which of [`Server::core`] and [`Server::route_by`] a server was given.
#[derive(Debug, Clone, Copy, Default)]
pub(super) struct RoutingSettings {
    core: bool,
    route_by: bool,
}

/// A connection gate, in a config that is `Debug` and `Clone`.
#[derive(Clone)]
pub(super) struct Gate(pub(super) Rc<dyn super::gate::ConnectionGate>);

impl fmt::Debug for Gate {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("ConnectionGate")
    }
}

/// The server-wide [`CallFilter`].
#[derive(Clone)]
pub(super) struct Filter(Rc<dyn CallFilter>);

impl fmt::Debug for Filter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("CallFilter")
    }
}

impl Config {
    /// Builds the scope connections record into: the server's recorder
    /// and the globally registered ones that take servers.
    pub(super) fn start_metrics(&mut self) {
        let own = self.metrics_recorder.as_ref().map(|r| r.0.clone());
        self.metrics = crate::metrics::MetricsScope::for_server(own);
    }

    /// Each connection's concurrency limit, if it has one.
    pub(super) fn concurrency_limit(&self) -> Option<ConcurrencyLimit> {
        let running = self.concurrency_limit?;
        Some(ConcurrencyLimit {
            running,
            queued: self.max_queued_per_connection.unwrap_or(running),
        })
    }
}

impl Default for Config {
    fn default() -> Self {
        Config {
            // A held stream holds at most one stream
            // window, and the connection window covers about 15 of them.
            initial_stream_window_size: 1024 * 1024,
            initial_connection_window_size: 16 * 1024 * 1024,
            adaptive_window: false,
            max_concurrent_streams: None,
            max_frame_size: None,
            header_limits: HeaderLimits::default(),
            header_table_size: None,
            encoder_header_table_size: None,
            timeout: None,
            handshake_timeout: DEFAULT_HANDSHAKE_TIMEOUT,
            // As gRPC C++ and grpc-go: a ping after 2 h without reading, so a
            // client that vanished doesn't hold its connection forever.
            keepalive_interval: Some(DEFAULT_KEEPALIVE_INTERVAL),
            keepalive_timeout: DEFAULT_KEEPALIVE_TIMEOUT,
            tcp: TcpOptions::default(),
            keepalive_min_time: Some(DEFAULT_KEEPALIVE_MIN_TIME),
            keepalive_permit_without_stream: false,
            max_connection_idle: None,
            max_connection_age: None,
            max_connection_age_grace: None,
            shutdown_grace: None,
            max_connections: None,
            concurrency_limit: None,
            max_queued_per_connection: None,
            load_shed: LoadShed::new(),
            default_compression_level: None,
            alt_svc: None,
            #[cfg(feature = "tls")]
            tls: None,
            local_only: false,
            handshaker: None,
            gate: None,
            #[cfg(feature = "http3")]
            http3_steering: true,
            #[cfg(feature = "http3")]
            http3_core: None,
            adapter: None,
            #[cfg(feature = "http1")]
            accept_http1: false,
            routing: RoutingSettings::default(),
            metrics_recorder: None,
            metrics: crate::metrics::MetricsScope::disabled(),
        }
    }
}

/// A gRPC server builder, as tonic's `transport::Server`.
///
/// ```no_run
/// # use grpc_compio::server::Server;
/// # async fn run<S>(svc: S) -> Result<(), grpc_compio::transport::Error>
/// # where S: grpc_compio::server::Service + grpc_compio::server::NamedService {
/// Server::builder()
///     .add_service(svc)
///     .serve("[::1]:50051".parse().unwrap())
///     .await
/// # }
/// ```
#[derive(Debug, Clone, Default)]
pub struct Server {
    config: Config,
    observer: Observer,
    layers: ServerLayers,
    authz: crate::authz::Policies,
    call_filter: Option<Filter>,
    /// Reads each call's trace context from its metadata.
    propagator: Option<crate::service::Propagator>,
    pub(super) core: CoreRouting,
    handler_panics: HandlerPanics,
}

/// What the server does when a handler panics: see
/// [`Server::handler_panics`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub enum HandlerPanics {
    /// The call ends `Unknown` ("Unexpected error in RPC handling"), the
    /// panic is logged, and the server goes on serving, as gRPC C++ does
    /// with an exception. The default.
    #[default]
    Answer,
    /// The call ends `Unknown` as with [`Answer`](Self::Answer), then the
    /// panic resumes on the serving core: its `serve` future panics with
    /// it. Run `serve` as the core's main future and the core stops, with
    /// its runtime and every connection on it. For applications whose state
    /// a panic may leave half-updated.
    Propagate,
}

impl Server {
    /// A builder with the default settings.
    pub fn builder() -> Self {
        Server::default()
    }

    /// The HTTP/2 window of each stream. Default 1 MiB.
    pub fn initial_stream_window_size(mut self, size: impl Into<Option<u32>>) -> Self {
        if let Some(size) = size.into() {
            self.config.initial_stream_window_size = size;
        }
        self
    }

    /// The HTTP/2 window of each connection. Default 16 MiB.
    pub fn initial_connection_window_size(mut self, size: impl Into<Option<u32>>) -> Self {
        if let Some(size) = size.into() {
            self.config.initial_connection_window_size = size;
        }
        self
    }

    /// Sizes the HTTP/2 windows to each connection's bandwidth-delay
    /// product: stream windows start at the configured size (1 MiB by
    /// default) and grow, up to 16 MiB, while the client sends faster than
    /// they allow; the connection window likewise grows past its configured
    /// size if the estimate does. Windows never shrink below what is
    /// configured, so a fast local link loses nothing. Off by default.
    pub fn http2_adaptive_window(mut self, enabled: impl Into<Option<bool>>) -> Self {
        self.config.adaptive_window = enabled.into().unwrap_or(false);
        self
    }

    /// Whether the HTTP/3 connection IDs this server issues name its core
    /// (from [`core`](Self::core), or the core
    /// [`serve_per_core_http3`](crate::server::serve_per_core_http3)
    /// runs it on). On Linux, the per-core UDP sockets of
    /// `serve_per_core_http3` and
    /// [`bind_http3_per_core`](crate::server::bind_http3_per_core) carry a
    /// program that sends each datagram to the core its connection ID names,
    /// so a connection stays on its core when the client's address changes
    /// (NAT rebinding), and a steering client can pick its core. On by
    /// default; `false` issues random IDs, and those datagrams are spread by
    /// the kernel's hash.
    #[cfg(feature = "http3")]
    pub fn http3_steering(mut self, enabled: bool) -> Self {
        self.config.http3_steering = enabled;
        self
    }

    /// The most calls a client may have open at once on one connection.
    pub fn max_concurrent_streams(mut self, max: impl Into<Option<u32>>) -> Self {
        self.config.max_concurrent_streams = max.into();
        self
    }

    /// The largest HTTP/2 frame the server accepts, announced in
    /// `SETTINGS_MAX_FRAME_SIZE`: a client that sends a bigger one loses
    /// the connection (`FRAME_SIZE_ERROR`). Default 16 KiB, HTTP/2's; a
    /// size outside HTTP/2's range (16 KiB to 16 MiB - 1) is moved into it.
    pub fn max_frame_size(mut self, size: impl Into<Option<u32>>) -> Self {
        self.config.max_frame_size = size.into().map(crate::transport::legal_frame_size);
        self
    }

    /// The most request metadata the server takes: the size of a request's
    /// header block, counted as HTTP/2 counts a header list (each name and
    /// value plus 32 bytes). Announced in `SETTINGS_MAX_HEADER_LIST_SIZE`
    /// (on HTTP/3, `SETTINGS_MAX_FIELD_SECTION_SIZE`); a call with more fails
    /// with `RESOURCE_EXHAUSTED` before any handler sees it (over HTTP/3, and
    /// past four times the limit over HTTP/2, the server answers HTTP 431
    /// instead, and past 16 times HTTP/2 closes the connection). This is
    /// gRPC C++'s hard limit (`GRPC_ARG_ABSOLUTE_MAX_METADATA_SIZE`). Default 16 KiB,
    /// or 1.25 times a larger
    /// [`http2_soft_max_header_list_size`](Self::http2_soft_max_header_list_size).
    ///
    /// Response metadata too big for what a client announced fails the call
    /// with `RESOURCE_EXHAUSTED` instead of going out.
    pub fn http2_max_header_list_size(mut self, size: impl Into<Option<u32>>) -> Self {
        self.config.header_limits.set_hard(size.into());
        self
    }

    /// Request metadata above this size is refused at random with
    /// `RESOURCE_EXHAUSTED`, more often the closer it comes to
    /// [`http2_max_header_list_size`](Self::http2_max_header_list_size):
    /// clients near the limit find out before all their calls fail. This is
    /// gRPC C++'s soft limit (`GRPC_ARG_MAX_METADATA_SIZE`). Default 8 KiB,
    /// or 0.8 times a larger hard limit; never above the hard limit.
    pub fn http2_soft_max_header_list_size(mut self, size: impl Into<Option<u32>>) -> Self {
        self.config.header_limits.set_soft(size.into());
        self
    }

    /// The HPACK table clients may use to compress the headers they send
    /// the server, announced in `SETTINGS_HEADER_TABLE_SIZE`: a bigger
    /// table costs memory per connection, a smaller one bytes on the wire.
    /// Default 4096 bytes, HTTP/2's. HTTP/2 only.
    pub fn http2_header_table_size(mut self, size: impl Into<Option<u32>>) -> Self {
        self.config.header_table_size = size.into();
        self
    }

    /// The largest HPACK table the server uses to compress the headers it
    /// sends, whatever a client offers (gRPC C++'s
    /// `GRPC_ARG_HTTP2_HPACK_TABLE_SIZE_ENCODER`); 0 sends every header in
    /// full. Default: the table each client offers (4096 bytes unless it
    /// says). HTTP/2 only.
    pub fn http2_encoder_header_table_size(mut self, size: impl Into<Option<u32>>) -> Self {
        self.config.encoder_header_table_size = size.into();
        self
    }

    /// A cap on every call's deadline, applied whether or not the client
    /// sent one. Default (and `None`): no cap.
    pub fn timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.config.timeout = timeout.into();
        self
    }

    /// Pings a client after `interval` without reading anything from it,
    /// and closes the connection if the client doesn't answer within
    /// `http2_keepalive_timeout`. Default 2 hours, as gRPC C++ and grpc-go;
    /// `None` turns the pings off. The client's setting is
    /// [`Endpoint::http2_keep_alive_interval`](crate::client::Endpoint::http2_keep_alive_interval).
    #[doc(alias = "http2_keep_alive_interval")]
    pub fn http2_keepalive_interval(mut self, interval: impl Into<Option<Duration>>) -> Self {
        self.config.keepalive_interval = interval.into();
        self
    }

    /// How long to wait for a keep-alive PING's answer. Default (and
    /// `None`) 20 s. The client's setting is
    /// [`Endpoint::keep_alive_timeout`](crate::client::Endpoint::keep_alive_timeout).
    #[doc(alias = "keep_alive_timeout")]
    pub fn http2_keepalive_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.config.keepalive_timeout = timeout.into().unwrap_or(DEFAULT_KEEPALIVE_TIMEOUT);
        self
    }

    /// Sets `TCP_NODELAY` on each connection (on by default), when the server
    /// binds its listener itself ([`serve`](Router::serve),
    /// [`serve_per_core`](crate::server::serve_per_core)). A listener
    /// passed to [`serve_with_listener`](Router::serve_with_listener) keeps
    /// its own [`ListenerOptions`].
    pub fn tcp_nodelay(mut self, enabled: bool) -> Self {
        self.config.tcp.nodelay = enabled;
        self
    }

    /// Sends writes of at least `threshold` bytes zero-copy (io_uring
    /// `SEND_ZC`), as gRPC C++'s `GRPC_ARG_TCP_TX_ZEROCOPY_ENABLED` with
    /// its send-bytes threshold (C++ uses 16 KiB). `None`, the default,
    /// sends every write the ordinary way.
    ///
    /// Each such write is copied once into a buffer the kernel then sends
    /// from without copying it again; the buffer lives until the client
    /// acknowledges the data. That saves CPU on large messages over a real
    /// network, and gains nothing over loopback, where the kernel copies
    /// anyway. A few such buffers per connection may wait for
    /// acknowledgement at once; past that, the next large write waits.
    ///
    /// Applies on io_uring (Linux 6.0 or later for `SEND_ZC`; earlier
    /// kernels send the ordinary way) to the TCP connections the server
    /// accepts when it binds its listener itself, as for
    /// [`tcp_nodelay`](Self::tcp_nodelay). Not to HTTP/3 or Unix sockets.
    pub fn tcp_tx_zerocopy(mut self, threshold: impl Into<Option<usize>>) -> Self {
        self.config.tcp.tx_zerocopy = threshold.into();
        self
    }

    /// Sets TCP keep-alive on each connection (off by default), when the
    /// server binds its listener itself, as for
    /// [`tcp_nodelay`](Self::tcp_nodelay). It finds clients that vanished
    /// without a word, a killed node or a network partition, even on idle
    /// connections and without HTTP/2 PINGs.
    ///
    /// `idle` is the time without traffic before the first probe
    /// (`TCP_KEEPIDLE`; whole seconds on most systems); `None` turns
    /// keep-alive off. The interval and retry count, set with
    /// [`tcp_keepalive_interval`](Self::tcp_keepalive_interval) and
    /// [`tcp_keepalive_retries`](Self::tcp_keepalive_retries), keep the
    /// operating system's values when unset.
    pub fn tcp_keepalive(mut self, idle: impl Into<Option<Duration>>) -> Self {
        self.config.tcp.set_keepalive_time(idle.into());
        self
    }

    /// The time between TCP keep-alive probes (`TCP_KEEPINTVL`), once
    /// [`tcp_keepalive`](Self::tcp_keepalive) turns it on. `None` keeps the
    /// operating system's value.
    pub fn tcp_keepalive_interval(mut self, interval: impl Into<Option<Duration>>) -> Self {
        self.config.tcp.set_keepalive_interval(interval.into());
        self
    }

    /// How many unanswered TCP keep-alive probes drop the connection
    /// (`TCP_KEEPCNT`), once [`tcp_keepalive`](Self::tcp_keepalive) turns it
    /// on. `None` keeps the operating system's value.
    pub fn tcp_keepalive_retries(mut self, retries: impl Into<Option<u32>>) -> Self {
        self.config.tcp.set_keepalive_retries(retries.into());
        self
    }

    /// The least time a client must leave between its keep-alive pings, as
    /// grpc-go's `EnforcementPolicy.MinTime` (gRFC A8). A client that pings
    /// sooner three times in a row, with the server sending nothing in
    /// between, gets GOAWAY ENHANCE_YOUR_CALM ("too_many_pings") and the
    /// connection closes; gRPC clients then ping half as often. Default
    /// 5 minutes, as grpc-go and gRPC C++; `None` lets clients ping at will.
    ///
    /// New in 0.7: 0.6 and earlier didn't enforce. A client that pings more
    /// often than every 5 minutes, or while idle without
    /// [`http2_keepalive_permit_without_stream`](Self::http2_keepalive_permit_without_stream),
    /// is now disconnected; set `None` to keep the old behavior.
    pub fn http2_keepalive_min_time(mut self, min_time: impl Into<Option<Duration>>) -> Self {
        self.config.keepalive_min_time = min_time.into();
        self
    }

    /// Whether clients may ping (every `http2_keepalive_min_time`) with no
    /// call open, as grpc-go's `EnforcementPolicy.PermitWithoutStream`.
    /// When not, a client with no call open may ping once every two hours.
    /// Default false, as grpc-go and gRPC C++.
    pub fn http2_keepalive_permit_without_stream(mut self, permit: bool) -> Self {
        self.config.keepalive_permit_without_stream = permit;
        self
    }

    /// Closes a connection gracefully (GOAWAY) after it has had no open
    /// calls for this long, as grpc-go's `MaxConnectionIdle`. Default off.
    pub fn max_connection_idle(mut self, idle: impl Into<Option<Duration>>) -> Self {
        self.config.max_connection_idle = idle.into();
        self
    }

    /// Closes a connection gracefully (GOAWAY) once it is this old, ±10%
    /// jitter, as grpc-go's `MaxConnectionAge`: clients reconnect, which
    /// lets load balancers spread them again. Default off.
    pub fn max_connection_age(mut self, age: impl Into<Option<Duration>>) -> Self {
        self.config.max_connection_age = age.into();
        self
    }

    /// After `max_connection_age`, how long calls in flight get to finish
    /// before the connection is closed. Default: as long as they need.
    pub fn max_connection_age_grace(mut self, grace: impl Into<Option<Duration>>) -> Self {
        self.config.max_connection_age_grace = grace.into();
        self
    }

    /// How long calls in flight get to finish once a graceful shutdown
    /// starts, as the deadline of gRPC C++'s `Server::Shutdown(deadline)`.
    /// Default (and `None`): as long as they need.
    ///
    /// The shutdown starts when the `serve*` method's signal completes, or
    /// with [`PerCoreServer::shutdown`](crate::server::PerCoreServer::shutdown)
    /// (which [`PerCoreServer::shutdown_with_grace`](crate::server::PerCoreServer::shutdown_with_grace)
    /// overrides): the server stops accepting and sends GOAWAY. Calls
    /// that finish within the grace end normally. Once it has passed, the
    /// calls still running are cancelled: their handlers are dropped,
    /// observers see them end `Cancelled`, and their streams are reset
    /// (HTTP/2 `RST_STREAM` CANCEL, HTTP/3 `H3_REQUEST_CANCELLED`), so
    /// clients see `Cancelled`. Then the connections close; one still open
    /// a moment later (its client stopped reading) is closed outright.
    /// Applies to HTTP/2 and HTTP/3 alike.
    pub fn shutdown_grace(mut self, grace: impl Into<Option<Duration>>) -> Self {
        self.config.shutdown_grace = grace.into();
        self
    }

    /// How long a new connection has to complete the HTTP/2 handshake,
    /// after TLS (which [`ServerTlsConfig::handshake_timeout`](crate::transport::ServerTlsConfig::handshake_timeout)
    /// bounds).
    /// Default (and `None`) 120 s, as grpc-go.
    pub fn handshake_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.config.handshake_timeout = timeout.into().unwrap_or(DEFAULT_HANDSHAKE_TIMEOUT);
        self
    }

    /// Where the server records its metrics outside calls ([gRFC A79]):
    /// gRFC A118's `grpc.server.tls.handshakes`, as a stats plugin such as
    /// `grpc-compio-otel`'s `OtelMetrics` records them (the same recorder an
    /// [`Endpoint::metrics_recorder`](crate::client::Endpoint::metrics_recorder)
    /// takes). Recorders [registered globally](crate::metrics::register_recorder)
    /// that take servers record too.
    ///
    /// [gRFC A79]: https://github.com/grpc/proposal/blob/master/A79-non-per-call-metrics-architecture.md
    pub fn metrics_recorder(
        mut self,
        recorder: std::sync::Arc<dyn crate::metrics::MetricsRecorder>,
    ) -> Self {
        self.config.metrics_recorder = Some(Recorder(recorder));
        self
    }

    /// The most connections each core serves at once, as gRPC C++'s
    /// `GRPC_ARG_MAX_ALLOWED_INCOMING_CONNECTIONS`. Past it, a new
    /// connection is closed as soon as it is accepted, before TLS or HTTP/2,
    /// so its client fails fast and can try another server. Every
    /// connection counts until it has closed: handshaking, serving and
    /// draining. Default: no limit.
    ///
    /// The limit is per core: [`serve_per_core`](crate::server::serve_per_core)
    /// with `n` cores serves up to `n` times as many. A connection is
    /// served whole by the core that accepted it, so that core is the one
    /// its cost lands on; calls [routed](Self::route_by) to other cores
    /// count on the connection where it was accepted, not as connections
    /// elsewhere. Applies to the HTTP/2 listeners (TCP, Unix, in-process),
    /// not to HTTP/3.
    pub fn max_connections(mut self, max: impl Into<Option<usize>>) -> Self {
        self.config.max_connections = max.into();
        self
    }

    /// The most calls each connection runs at once, as tonic's
    /// `concurrency_limit_per_connection`. A call that arrives while `limit`
    /// run on its connection waits, in the order calls came, until one
    /// ends; its deadline runs while it waits, and one that passes ends it
    /// `DeadlineExceeded` before its handler ever runs. At most
    /// [`queue_limit_per_connection`](Self::queue_limit_per_connection)
    /// calls wait; past that, a new call is shed with `RESOURCE_EXHAUSTED`
    /// (see [`load_shed`](Self::load_shed)). Default: no limit.
    ///
    /// Unlike [`max_concurrent_streams`](Self::max_concurrent_streams),
    /// which the client must respect (it opens no stream past it), this
    /// limit is the server's own: waiting calls are open streams the
    /// client counts as in flight. Calls [routed](Self::route_by) to
    /// another core count on the connection they arrived on, until they
    /// end there. HTTP/2 only.
    pub fn concurrency_limit_per_connection(mut self, limit: impl Into<Option<usize>>) -> Self {
        self.config.concurrency_limit = limit.into();
        self
    }

    /// How many calls may wait on one connection behind
    /// [`concurrency_limit_per_connection`](Self::concurrency_limit_per_connection).
    /// Default: as many as the limit lets run. `0` sheds every call past the
    /// limit at once, as tonic's `load_shed` in front of its concurrency
    /// limit does. Without a limit, no call waits and this does nothing.
    pub fn queue_limit_per_connection(mut self, max: impl Into<Option<usize>>) -> Self {
        self.config.max_queued_per_connection = max.into();
        self
    }

    /// When each core sheds load: turns new calls away at once, with
    /// `RESOURCE_EXHAUSTED`, past a number of running or waiting calls or a
    /// memory budget for request bytes. See
    /// [`LoadShed`]. Default: no limits.
    ///
    /// `RESOURCE_EXHAUSTED` is what gRPC C++ answers when its resource quota
    /// runs out, and what gRPC's status code list gives for a server out of
    /// resources. A shed call never reached its handler, but the server did
    /// see it, so clients don't retry it transparently: only a retry or
    /// hedging policy that lists `RESOURCE_EXHAUSTED` does, honouring the
    /// pushback, if set.
    pub fn load_shed(mut self, shed: LoadShed) -> Self {
        self.config.load_shed = shed;
        self
    }

    /// Compresses responses with the algorithm `level` picks (see
    /// [`CompressionLevel`](crate::codec::CompressionLevel)) among those a
    /// service sends with and the client accepts, in place of the
    /// service's `send_compressed` choice. As gRPC C++'s
    /// `ServerBuilder::SetDefaultCompressionLevel`. Default (and `None`):
    /// no level, so each service's `send_compressed` decides.
    ///
    /// A response's
    /// [`set_compression_level`](crate::Response::set_compression_level)
    /// overrides it. Only services built on
    /// [`Grpc`](super::Grpc), as generated ones are, follow it.
    pub fn default_compression_level(
        mut self,
        level: impl Into<Option<crate::codec::CompressionLevel>>,
    ) -> Self {
        self.config.default_compression_level = level.into();
        self
    }

    /// Has `observer` see every call start and end, for metrics, tracing
    /// and logging, after the observers added before it: each one sees
    /// every call. See [`CallObserver`].
    pub fn observer(mut self, observer: impl CallObserver) -> Self {
        self.observer.add(observer);
        self
    }

    /// Makes each call's `grpc.server` span a child of the trace context
    /// its request metadata carries, read with `propagator`, for
    /// distributed tracing (gRFC A72). It runs once per call, before the
    /// handler. `grpc-compio-otel`'s `OtelPropagator` reads OpenTelemetry's
    /// W3C `traceparent` and `grpc-trace-bin`.
    pub fn trace_propagator(mut self, propagator: impl crate::service::TracePropagator) -> Self {
        self.propagator = Some(crate::service::Propagator::new(propagator));
        self
    }

    /// Reports this server to `channelz`: the server on each core it
    /// serves on, with its calls, its listening socket, and its connections
    /// with their streams and messages. Serve channelz itself with
    /// `grpc-compio-channelz`. Without this, the server counts nothing.
    ///
    /// Calls handed to another core (see [`route_by`](Self::route_by)) count
    /// on the server of the core that runs them, but not on the connection
    /// they came in on.
    pub fn channelz(mut self, channelz: &crate::channelz::Channelz) -> Self {
        self.observer.set_channelz(channelz);
        self
    }

    /// Serves over TLS with `config`, instead of plain HTTP/2 (h2c).
    ///
    /// Clients must select HTTP/2 with ALPN, as grpc-go requires. With a
    /// client CA, the client's certificates are available to handlers through
    /// [`Request::peer_certs`](crate::Request::peer_certs).
    ///
    /// # Errors
    ///
    /// [`Error::Tls`] if the identity or the CA doesn't parse;
    /// [`Error::Config`] if the server has a
    /// [`handshaker`](Self::handshaker_with).
    #[cfg(feature = "tls")]
    pub fn tls_config(
        mut self,
        config: crate::transport::tls::ServerTlsConfig,
    ) -> Result<Self, Error> {
        if self.config.handshaker.is_some() {
            return Err(both_secured());
        }
        self.config.tls = Some(config.build()?);
        Ok(self)
    }

    /// Secures each accepted connection with a handshaker that `make` makes
    /// on the core that accepted it, once for each connection: the way to
    /// serve transport security other than TLS, such as ALTS. See
    /// [`ServerHandshaker`](crate::transport::ServerHandshaker).
    ///
    /// The handshake runs where TLS would: after the
    /// [`connection_gate`](Self::connection_gate), within the
    /// [`handshake_timeout`](Self::handshake_timeout) (which then bounds the
    /// HTTP/2 handshake after it again). Handlers see the handshaker's
    /// [`AUTH_INFO`](crate::transport::ServerHandshaker::AUTH_INFO) through
    /// [`Request::auth_info`](crate::Request::auth_info). A gate that picks
    /// TLS or plaintext for a connection overrides the handshaker for it.
    /// HTTP/3 needs TLS, so a server with a handshaker can't serve it.
    ///
    /// # Errors
    ///
    /// [`Error::Config`] if the server has a
    /// [`tls_config`](Self::tls_config): a connection is secured once.
    pub fn handshaker_with<H, F>(mut self, make: F) -> Result<Self, Error>
    where
        H: crate::transport::ServerHandshaker,
        F: Fn() -> H + Send + Sync + 'static,
    {
        #[cfg(feature = "tls")]
        if self.config.tls.is_some() {
            return Err(both_secured());
        }
        self.config.handshaker = Some(crate::transport::handshake::ServerHandshakerSource::server(
            make,
        ));
        Ok(self)
    }

    /// Local credentials: serves only peers on this machine, over a Unix
    /// domain socket, an in-process transport or loopback TCP, and closes
    /// any other connection as soon as it is accepted.
    ///
    /// Handlers see [`AuthType::Local`](crate::credentials::AuthType::Local)
    /// through [`Request::auth_info`](crate::Request::auth_info), with
    /// privacy and integrity on Unix sockets and in-process transports, and
    /// no security on loopback TCP, as gRPC rates them. With
    /// [`tls_config`](Self::tls_config) as well, connections still use TLS
    /// and report it.
    ///
    /// Off by default.
    pub fn local_credentials(mut self, enabled: bool) -> Self {
        self.config.local_only = enabled;
        self
    }

    /// Has `gate` decide, for each accepted connection, whether to serve it,
    /// with which TLS, which [`CallFilter`](crate::server::CallFilter) checks its
    /// calls, and which [`Drain`](crate::server::Drain) ends it: per-connection
    /// configuration, as an xDS-enabled server (gRFC A36) picks a filter
    /// chain for each connection. HTTP/2 only.
    pub fn connection_gate(mut self, gate: impl super::gate::ConnectionGate) -> Self {
        self.config.gate = Some(Gate(Rc::new(gate)));
        self
    }

    /// Accepts or refuses each new call from its head, before anything else
    /// is spent on it: see [`CallFilter`]. It runs on the core that accepted
    /// the call, after the connection's own filter (from a
    /// [`connection_gate`](Self::connection_gate)) and before the call is
    /// handed to its owner core, on every transport. Replaces any earlier
    /// filter.
    ///
    /// ```
    /// use grpc_compio::Status;
    /// use grpc_compio::server::{IncomingCall, Server};
    ///
    /// let server = Server::builder().call_filter(|call: &IncomingCall<'_>| {
    ///     if call.metadata().contains_key("x-tenant") {
    ///         Ok(())
    ///     } else {
    ///         Err(Status::permission_denied("no tenant"))
    ///     }
    /// });
    /// ```
    pub fn call_filter(mut self, filter: impl CallFilter) -> Self {
        self.call_filter = Some(Filter(Rc::new(filter)));
        self
    }

    /// Checks every call against `policy` before its handler
    /// runs, and fails those it denies with `PermissionDenied`, without
    /// telling the client which rule denied it. The check comes before the
    /// method is looked up, so a denied client can't learn which services
    /// exist. Call again to add more policies: a call must pass every one,
    /// as a chain of xDS RBAC filters. See [`authz`](crate::authz).
    ///
    /// Principals match only over TLS, against the client's certificate:
    /// see [`ServerTlsConfig::client_ca_root`](crate::transport::ServerTlsConfig::client_ca_root).
    pub fn authorization_policy(mut self, policy: crate::authz::AuthorizationPolicy) -> Self {
        self.authz.push(policy);
        self
    }

    /// Checks every call against the policy `watcher` read last, as
    /// [`authorization_policy`](Self::authorization_policy) does with a
    /// fixed one: a policy file that can change while the server runs
    /// (gRFC A43's file watcher). The watcher's file is read again every
    /// refresh interval while the server serves; a new policy decides the
    /// calls that start after it is read. Clone the watcher into each
    /// core's server: one of them reads the file for all.
    pub fn authorization_policy_watcher(
        mut self,
        watcher: crate::authz::PolicyFileWatcher,
    ) -> Self {
        self.authz.push_watcher(watcher);
        self
    }

    /// What happens when a handler panics. With the default,
    /// [`HandlerPanics::Answer`], the call ends `Unknown` (gRPC C++'s
    /// "Unexpected error in RPC handling"), the panic is logged with
    /// `tracing::error!` (method and message), and the server keeps serving.
    /// With [`HandlerPanics::Propagate`], the call ends the same way, then
    /// the panic resumes on the core that served it, so that core's `serve`
    /// future panics with it: fail fast, for state the handler may have left
    /// half-updated.
    ///
    /// Either way the client never sees success for a call whose handler
    /// panicked, and the panic hook (which prints it) still runs.
    pub fn handler_panics(mut self, mode: HandlerPanics) -> Self {
        self.handler_panics = mode;
        self
    }

    /// Has every call the server serves go through `layer`, after the
    /// layers added before it: the first added is the outermost. Layers of
    /// the router (see [`Router::layer`]) come after these. See
    /// [`Layer`](crate::service::Layer).
    ///
    /// ```
    /// use grpc_compio::server::Call;
    /// use grpc_compio::service::{Layer, Next};
    /// use grpc_compio::Status;
    ///
    /// struct RequireToken;
    ///
    /// impl Layer for RequireToken {
    ///     async fn call(&self, call: Call, next: Next<'_>) -> Status {
    ///         match call.headers().get("authorization") {
    ///             Some(_) => next.run(call).await,
    ///             None => Status::unauthenticated("no token"),
    ///         }
    ///     }
    /// }
    ///
    /// let server = grpc_compio::server::Server::builder().layer(RequireToken);
    /// ```
    pub fn layer(mut self, layer: impl Layer) -> Self {
        self.layers.push(layer);
        self
    }

    /// Has `adapter` look at every request before the server checks it as
    /// gRPC: it can turn a request in another HTTP shape (grpc-web, with
    /// `grpc-compio-web`) into a call, or answer it itself. Setting it again
    /// replaces it. See [`HttpAdapter`](super::HttpAdapter).
    pub fn http_adapter(mut self, adapter: impl super::HttpAdapter) -> Self {
        self.config.adapter = Some(super::adapter::Adapter(Rc::new(adapter)));
        self
    }

    /// Lets connections speak HTTP/1.1 as well as HTTP/2, as tonic's
    /// setting of the same name. Off by default. With TLS, ALPN offers
    /// `http/1.1` after `h2` and the client's choice decides; without TLS
    /// (or ALPN), the first bytes do.
    ///
    /// HTTP/1.1 carries only the requests the server's
    /// [`http_adapter`](Self::http_adapter) translates, such as grpc-web
    /// from browsers (`grpc-compio-web`); plain gRPC needs HTTP/2, so other
    /// requests are answered `505 HTTP Version Not Supported`. A connection
    /// serves one request at a time, in order, and keeps the connection
    /// between them unless the client asks to close it. Calls run on the
    /// core that accepted the connection, even with
    /// [`route_by`](Self::route_by). An idle connection closes after the
    /// [`handshake_timeout`](Self::handshake_timeout); a server shutting
    /// down closes it once its call ends.
    #[cfg(feature = "http1")]
    #[cfg_attr(docsrs, doc(cfg(feature = "http1")))]
    pub fn accept_http1(mut self, accept: bool) -> Self {
        self.config.accept_http1 = accept;
        self
    }

    /// Adds a service and returns a router to add more and serve.
    pub fn add_service<S: NamedService + Service>(&mut self, service: S) -> Router {
        self.router().add_service(service)
    }

    /// Adds a service for calls to `host` only and returns a router: see
    /// [`Router::add_service_for_host`].
    pub fn add_service_for_host<S: NamedService + Service>(
        &mut self,
        host: impl Into<String>,
        service: S,
    ) -> Router {
        self.router().add_service_for_host(host, service)
    }

    /// Adds `service` if it is `Some`, as tonic's, and returns a router
    /// either way.
    pub fn add_optional_service<S: NamedService + Service>(
        &mut self,
        service: Option<S>,
    ) -> Router {
        self.router().add_optional_service(service)
    }

    /// Adds `service` under `name` and returns a router: see
    /// [`Router::add_service_named`].
    pub fn add_service_named(&mut self, name: &'static str, service: impl Service) -> Router {
        self.router().add_service_named(name, service)
    }

    /// Serves every call with `service` unless a service added later takes
    /// it, and returns a router: see [`Router::fallback`].
    pub fn fallback(&mut self, service: impl Service) -> Router {
        self.router().fallback(service)
    }

    /// Adds every service of `routes`, and its fallback if it has one, and
    /// returns a router: see [`Router::add_routes`].
    pub fn add_routes(&mut self, routes: Routes) -> Router {
        self.router().add_routes(routes)
    }

    /// A router with no services yet, and this server's settings.
    fn router(&self) -> Router {
        Router {
            config: self.config.clone(),
            routes: CoreRoutes {
                observer: self.observer.clone(),
                layers: self.layers.clone(),
                authz: self.authz.clone(),
                call_filter: self.call_filter.clone(),
                propagator: self.propagator.clone(),
                core: self.core.clone(),
                handler_panics: self.handler_panics,
                ..CoreRoutes::default()
            },
        }
    }
}

/// Core routing: see [`routing`](crate::routing).
impl Server {
    /// Serves as `core`, one of the cores of a server that serves on
    /// several ([`serve_per_core`](crate::server::serve_per_core) passes
    /// each core's closure its `Core`; [`Core::group`] makes them for cores
    /// you run yourself).
    ///
    /// Other cores can then hand this server calls whose key it owns (see
    /// [`route_by`](Self::route_by)). While it serves, the server takes
    /// them from its core's inbox.
    ///
    /// # Errors
    ///
    /// A core has one server at a time: it takes the core's hand-offs and
    /// steered connections. While a server serves as `core`, every
    /// `serve*` method of another server given the same core returns
    /// [`Error::Config`] before it binds or accepts anything. Give each
    /// server its own core. Once a server stops serving, a new server can
    /// serve as its core.
    pub fn core(mut self, core: &Core) -> Self {
        self.core.set_core(core);
        self.config.routing.core = true;
        self
    }

    /// Runs each call on the core that owns its key.
    ///
    /// For each new call, on the core that accepted it, `router` gets the
    /// call's path (`/package.Service/Method`) and request metadata and
    /// finds its key ([`Route::Key`](crate::routing::Route::Key)); the
    /// body isn't read yet. [`Route::Here`](crate::routing::Route::Here)
    /// runs the call where it arrived, and
    /// [`Route::Reject`](crate::routing::Route::Reject) answers it with the
    /// router's status at once, without running its handler. `placement`
    /// then names the key's owner core: from this core's copy, or, when
    /// that misses, by awaiting [`Placement::resolve`].
    ///
    /// A call for another core is handed, unread, to that core, which runs
    /// it through its own services and observer, with the same deadline.
    /// The connection stays on this core, which passes the call's frames
    /// on. If the owner core no longer owns the key when the call arrives,
    /// it gives the call back, and this core looks the owner up again, a
    /// few times at most before failing the call with `Unavailable`. A call
    /// whose owner core has stopped serving fails with `Unavailable`; one
    /// whose owner hasn't started yet waits in its inbox.
    ///
    /// Each call whose key has an owner core names it in the response's
    /// `compio-owner-core` header (in its first header block), whether it
    /// ran here or there, so a
    /// [`CoreAwareChannel`](crate::client::CoreAwareChannel) running the
    /// same router learns where each key lives.
    ///
    /// Without `route_by`, every call runs on the core that accepted it.
    ///
    /// ```
    /// use grpc_compio::metadata::MetadataMap;
    /// use grpc_compio::routing::{Core, CoreId, Lookup, Placement, Route, RouteKey};
    /// use grpc_compio::server::Server;
    ///
    /// /// Key `k` lives on core `k % count`.
    /// #[derive(Clone)]
    /// struct Modulo(u32);
    ///
    /// impl Placement for Modulo {
    ///     fn lookup(&self, key: RouteKey) -> Lookup {
    ///         Lookup::Core(CoreId::new((key.get() % u64::from(self.0)) as u32))
    ///     }
    /// }
    ///
    /// for core in Core::group(4) {
    ///     let server = Server::builder()
    ///         .core(&core)
    ///         .route_by(Modulo(core.count()), |_path: &str, metadata: &MetadataMap| {
    ///             match metadata.get("shard-id").and_then(|v| v.to_str().ok()?.parse::<u64>().ok()) {
    ///                 Some(shard) => Route::Key(RouteKey::from(shard)),
    ///                 None => Route::Here,
    ///             }
    ///         });
    ///     // ... add services and serve, on that core's thread.
    /// #   drop(server);
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// Routing needs the core the server serves as: without
    /// [`core`](Self::core), every `serve*` method returns
    /// [`Error::Config`] before it binds or accepts anything. So does a
    /// server given a core another server serves as now (see
    /// [`core`](Self::core)).
    pub fn route_by(mut self, placement: impl Placement, router: impl RouteRouter) -> Self {
        self.core.set_route(placement, router);
        self.config.routing.route_by = true;
        self
    }
}

#[derive(Default, Clone)]
pub(super) struct CoreRoutes {
    services: HashMap<&'static str, Rc<dyn DynService>>,
    /// Services for one `:authority` only, which take its calls before
    /// `services` (gRPC C++'s `RegisterService(host, service)`).
    hosts: HashMap<String, HashMap<&'static str, Rc<dyn DynService>>>,
    /// Takes the calls no service in `services` serves.
    fallback: Option<Rc<dyn DynService>>,
    pub(super) observer: Observer,
    /// The layers every call goes through, outermost first.
    layers: ServerLayers,
    pub(super) authz: crate::authz::Policies,
    /// The server-wide call filter, if any.
    pub(super) call_filter: Option<Filter>,
    /// Parents each call's span on the trace context it carries.
    pub(super) propagator: Option<crate::service::Propagator>,
    pub(super) core: CoreRouting,
    handler_panics: HandlerPanics,
    /// A handler's panic to resume on the serving core
    /// ([`HandlerPanics::Propagate`]).
    pub(super) panicked: Rc<PanicSlot>,
    /// The calls running and waiting on this core, for load shedding.
    pub(super) load: Rc<CoreLoad>,
    /// How a shutdown ends the calls of this core.
    pub(super) stop: Rc<CallStop>,
}

/// Holds a handler's panic until the serving core resumes it.
#[derive(Default)]
pub(super) struct PanicSlot {
    payload: RefCell<Option<Box<dyn std::any::Any + Send>>>,
    waker: RefCell<Option<std::task::Waker>>,
}

impl PanicSlot {
    /// Keeps `payload` (the first, if several handlers panic) and wakes the
    /// core.
    fn put(&self, payload: Box<dyn std::any::Any + Send>) {
        self.payload.borrow_mut().get_or_insert(payload);
        if let Some(waker) = self.waker.borrow_mut().take() {
            waker.wake();
        }
    }

    /// Resumes a panic kept here, on the core polling this. The core's
    /// serving loops call it on every poll.
    pub(super) fn resume(&self, cx: &mut std::task::Context<'_>) {
        let payload = self.payload.borrow_mut().take();
        if let Some(payload) = payload {
            std::panic::resume_unwind(payload);
        }
        *self.waker.borrow_mut() = Some(cx.waker().clone());
    }
}

impl CoreRoutes {
    /// Runs the call filters on a new call: the connection's, if it has one,
    /// then the server's. On the core that accepted the call, before it is
    /// routed.
    pub(super) fn filter(
        &self,
        connection: Option<&dyn CallFilter>,
        head: &http::request::Parts,
    ) -> Result<(), Status> {
        if connection.is_none() && self.call_filter.is_none() {
            return Ok(());
        }
        let call = super::gate::IncomingCall::new(head);
        if let Some(filter) = connection {
            filter.check(&call)?;
        }
        match &self.call_filter {
            Some(filter) => filter.0.check(&call),
            None => Ok(()),
        }
    }

    /// The service of a `/package.Service/Method` path: the one added for
    /// the call's `authority` if any, else the one added for every host,
    /// else the fallback.
    fn route(&self, authority: Option<&str>, path: &str) -> Option<&Rc<dyn DynService>> {
        let name = split_path(path).map(|(name, _)| name);
        let for_host = || {
            let services = self.hosts.get(authority?)?;
            services.get(name?)
        };
        for_host()
            .or_else(|| self.services.get(name?))
            .or(self.fallback.as_ref())
    }
}

/// Services to serve, and the server settings: what `Server::add_service`
/// returns.
pub struct Router {
    pub(super) config: Config,
    pub(super) routes: CoreRoutes,
}

impl fmt::Debug for Router {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut names: Vec<_> = self.routes.services.keys().collect();
        names.sort();
        let mut hosts: Vec<_> = self
            .routes
            .hosts
            .iter()
            .map(|(host, services)| {
                let mut names: Vec<_> = services.keys().collect();
                names.sort();
                (host, names)
            })
            .collect();
        hosts.sort();
        f.debug_struct("Router")
            .field("config", &self.config)
            .field("services", &names)
            .field("hosts", &hosts)
            .field("fallback", &self.routes.fallback.is_some())
            .finish()
    }
}

impl Router {
    /// Adds a service. A later service with the same name replaces an
    /// earlier one.
    pub fn add_service<S: NamedService + Service>(mut self, service: S) -> Self {
        self.routes.services.insert(S::NAME, Rc::new(service));
        self
    }

    /// Adds a service for the calls whose `:authority` (`Host` over
    /// HTTP/1.1) is `host`, exactly as the client sent it (with its port, if
    /// it sent one), as gRPC C++'s `ServerBuilder::RegisterService(host,
    /// service)`. A call goes to the service added for its host if there is
    /// one, else to the one added with [`add_service`](Self::add_service),
    /// else to the [`fallback`](Self::fallback), else it fails
    /// `Unimplemented`. One name may be added for several hosts; a later
    /// service with the same name and host replaces an earlier one.
    ///
    /// ```
    /// use grpc_compio::Status;
    /// use grpc_compio::server::{Call, NamedService, Server, Service};
    ///
    /// struct Greeter(&'static str);
    ///
    /// impl NamedService for Greeter {
    ///     const NAME: &'static str = "helloworld.Greeter";
    /// }
    ///
    /// impl Service for Greeter {
    ///     async fn call(&self, _call: Call) -> Status {
    ///         Status::unimplemented(self.0)
    ///     }
    /// }
    ///
    /// // Calls to `beta.example.com` reach the beta; every other host the
    /// // stable one.
    /// let router = Server::builder()
    ///     .add_service(Greeter("stable"))
    ///     .add_service_for_host("beta.example.com", Greeter("beta"));
    /// ```
    pub fn add_service_for_host<S: NamedService + Service>(
        mut self,
        host: impl Into<String>,
        service: S,
    ) -> Self {
        let services = self.routes.hosts.entry(host.into()).or_default();
        services.insert(S::NAME, Rc::new(service));
        self
    }

    /// Adds `service` if it is `Some`, as tonic's: for a service turned on
    /// by configuration.
    pub fn add_optional_service<S: NamedService + Service>(self, service: Option<S>) -> Self {
        match service {
            Some(service) => self.add_service(service),
            None => self,
        }
    }

    /// Adds `service` under `name` (`package.Service`), for a service whose
    /// name is known only at runtime, or one type serving several names. A
    /// later service with the same name replaces an earlier one.
    ///
    /// ```
    /// use grpc_compio::Status;
    /// use grpc_compio::server::{Call, Service};
    /// use grpc_compio::server::Server;
    ///
    /// /// Answers every method of whichever service it is added as.
    /// struct Forwarder;
    ///
    /// impl Service for Forwarder {
    ///     async fn call(&self, call: Call) -> Status {
    ///         Status::unimplemented(format!("{} is not forwarded yet", call.path()))
    ///     }
    /// }
    ///
    /// let router = Server::builder()
    ///     .add_service_named("kv.KvClient", Forwarder)
    ///     .add_service_named("kv.KvCoordination", Forwarder);
    /// ```
    pub fn add_service_named(mut self, name: &'static str, service: impl Service) -> Self {
        self.routes.services.insert(name, Rc::new(service));
        self
    }

    /// Serves with `service` every call no added service takes: any service
    /// name, and paths that are not `/package.Service/Method`. A catch-all,
    /// as a proxy needs. Its [`Call::path`] says what was called; it answers
    /// as it likes (`Unimplemented` for what it doesn't know, as the server
    /// itself would). Authorization policies still apply first. Setting it
    /// again replaces it.
    ///
    /// ```
    /// use grpc_compio::Status;
    /// use grpc_compio::server::{Call, Service};
    /// use grpc_compio::server::Server;
    ///
    /// struct Proxy;
    ///
    /// impl Service for Proxy {
    ///     async fn call(&self, call: Call) -> Status {
    ///         Status::unimplemented(format!("no backend for {}", call.path()))
    ///     }
    /// }
    ///
    /// # struct Health;
    /// # impl grpc_compio::server::NamedService for Health { const NAME: &'static str = "grpc.health.v1.Health"; }
    /// # impl Service for Health { async fn call(&self, _: Call) -> Status { Status::ok("") } }
    /// // Health is answered here; everything else goes to the proxy.
    /// let router = Server::builder().add_service(Health).fallback(Proxy);
    /// ```
    pub fn fallback(mut self, service: impl Service) -> Self {
        self.routes.fallback = Some(Rc::new(service));
        self
    }

    /// Adds every service of `routes`, as tonic's: services built in one
    /// place and served together. A service replaces one with the same name
    /// added earlier, and the fallback of `routes`, if it has one, replaces
    /// the router's.
    pub fn add_routes(mut self, routes: Routes) -> Self {
        self.routes.services.extend(routes.services);
        if let Some(fallback) = routes.fallback {
            self.routes.fallback = Some(fallback);
        }
        self
    }

    /// Has every call the router serves go through `layer`: every service,
    /// the [`fallback`](Self::fallback) and the server's own. It comes after
    /// the server's layers ([`Server::layer`]) and the router's layers added
    /// before it: the first added is the outermost. See
    /// [`Layer`](crate::service::Layer).
    pub fn layer(mut self, layer: impl Layer) -> Self {
        self.routes.layers.push(layer);
        self
    }

    /// Has `adapter` look at every request first: see
    /// [`Server::http_adapter`].
    pub fn http_adapter(mut self, adapter: impl super::HttpAdapter) -> Self {
        self.config.adapter = Some(super::adapter::Adapter(Rc::new(adapter)));
        self
    }

    /// Serves on `addr` on the current core until the process ends.
    pub async fn serve(self, addr: SocketAddr) -> Result<(), Error> {
        self.serve_with_shutdown(addr, std::future::pending()).await
    }

    /// Serves on `addr` on the current core until `signal` completes, then
    /// shuts down gracefully.
    pub async fn serve_with_shutdown(
        self,
        addr: SocketAddr,
        signal: impl Future<Output = ()>,
    ) -> Result<(), Error> {
        self.check_settings()?;
        let listener = Listener::bind(addr, ListenerOptions::new().tcp(self.config.tcp))
            .await
            .map_err(|source| Error::Bind { addr, source })?;
        self.serve_with_listener(listener, signal).await
    }

    /// Serves the connections `listener` accepts until `signal` completes.
    ///
    /// Then it stops accepting, tells every client to open no more calls
    /// (GOAWAY), and returns once the calls in flight have ended.
    pub async fn serve_with_listener(
        self,
        listener: Listener,
        signal: impl Future<Output = ()>,
    ) -> Result<(), Error> {
        // Boxed: an async fn keeps its arguments beside the future it
        // awaits, so awaiting the serving future in place would double
        // this one, and debug builds copy it across the caller's stack.
        Box::pin(self.serve_listener(listener, no_override(signal))).await
    }

    /// [`serve_with_listener`](Self::serve_with_listener), with a signal
    /// that may give the shutdown a grace of its own, overriding
    /// [`Server::shutdown_grace`].
    pub(super) async fn serve_listener(
        self,
        listener: Listener,
        signal: impl Future<Output = Option<Duration>>,
    ) -> Result<(), Error> {
        self.check_settings()?;
        let (routes, config) = self.ready(&listener);
        super::driver::run_core(listener, signal, routes, config).await
    }

    /// Serves the connections `incoming` yields, as
    /// [`Listener::from_incoming`] describes, until the stream ends and
    /// they have all closed.
    pub async fn serve_with_incoming<S, C>(self, incoming: S) -> Result<(), Error>
    where
        S: futures_core::Stream<Item = std::io::Result<C>> + 'static,
        C: Into<super::incoming::Accepted>,
    {
        self.serve_with_incoming_shutdown(incoming, std::future::pending())
            .await
    }

    /// Serves the connections `incoming` yields, as
    /// [`Listener::from_incoming`] describes, until `signal` completes
    /// (then shuts down gracefully, as
    /// [`serve_with_listener`](Self::serve_with_listener)) or the stream
    /// ends and they have all closed.
    pub async fn serve_with_incoming_shutdown<S, C>(
        self,
        incoming: S,
        signal: impl Future<Output = ()>,
    ) -> Result<(), Error>
    where
        S: futures_core::Stream<Item = std::io::Result<C>> + 'static,
        C: Into<super::incoming::Accepted>,
    {
        self.serve_with_listener(Listener::from_incoming(incoming), signal)
            .await
    }

    /// Listener options that carry this router's TCP settings, for the
    /// simulation layer, which binds its nodes' listeners itself.
    #[cfg(all(compio_sim, feature = "client"))]
    pub(crate) fn listener_options(&self) -> ListenerOptions {
        ListenerOptions::new().tcp(self.config.tcp)
    }

    /// Fails on settings the server can't serve with. Every `serve*` method
    /// checks them first, before it binds or accepts anything.
    pub(super) fn check_settings(&self) -> Result<(), Error> {
        let routing = self.config.routing;
        if routing.route_by && !routing.core {
            return Err(Error::Config(
                "Server::route_by needs Server::core: give the server the Core it serves as"
                    .to_owned(),
            ));
        }
        // Serving claims the core, until it stops, when it starts taking hand-offs
        // (`CoreRouting::serve`), which fails the same way if a server took
        // the core in the meantime.
        self.routes.core.check_free()
    }

    /// The routes and settings to serve with on `listener`'s core.
    pub(super) fn ready(self, listener: &Listener) -> (Rc<CoreRoutes>, Rc<Config>) {
        let mut routes = self.routes;
        routes.core.check();
        routes.observer.serve(listener.local_addr().ok());
        routes.authz.serve();
        routes.load = Rc::new(CoreLoad::new(self.config.load_shed));
        routes.stop = Rc::default();
        let mut config = self.config;
        config.start_metrics();
        (Rc::new(routes), Rc::new(config))
    }
}

/// A shutdown signal that keeps the server's own grace.
pub(super) async fn no_override(signal: impl Future<Output = ()>) -> Option<Duration> {
    signal.await;
    None
}

/// The client's certificates of a TLS connection: never any without TLS.
#[cfg(feature = "tls")]
pub(super) type PeerCerts = crate::transport::tls::PeerCerts;
#[cfg(not(feature = "tls"))]
pub(super) type PeerCerts = std::convert::Infallible;

/// Checks the head of a request that arrived on `stream` (over any
/// transport) and adds what the connection knows to it. Gives back the
/// head, the stream, the response's content type and the call's deadline;
/// `None` when the request was refused, its answer sent or on its way.
pub(super) fn prepare<S: ServerStream>(
    mut head: http::request::Parts,
    mut stream: S,
    malformed: Malformed,
    info: ConnectInfo,
    peer_certs: Option<&PeerCerts>,
    extensions: Option<&http::Extensions>,
    config: &Config,
) -> Option<(http::request::Parts, S, HeaderValue, Option<Instant>)> {
    let start = match head::check(&head) {
        Ok(start) => start,
        Err(refusal) => {
            let mut no_metadata = HeaderMap::new();
            let answer = trailers_only(
                refusal.http_status,
                refusal.content_type,
                &mut no_metadata,
                &refusal.status,
            );
            // Only HTTP/2 pauses, and a deadline that passed before the
            // call started is no fault of the request's form: answered at
            // once, as in C++.
            if refusal.http_status == StatusCode::OK || malformed == Malformed::AtOnce {
                let _ = stream.send_headers(answer, true);
            } else {
                tarpit(stream, answer);
            }
            return None;
        }
    };
    // HTTP/2 and HTTP/3 refuse a head over the hard limit themselves;
    // between the limits, some are refused here.
    let size = header_limits::request_size(&head);
    if let Err(status) = config
        .header_limits
        .check_received(size, "request metadata")
    {
        tracing::debug!(size, %status, "refused a call for its metadata");
        let mut no_metadata = HeaderMap::new();
        let answer = trailers_only(
            StatusCode::OK,
            start.content_type,
            &mut no_metadata,
            &status,
        );
        let _ = stream.send_headers(answer, true);
        return None;
    }
    // Added before the observer starts, so it sees them as well. The
    // deadline and the observed duration both count from `arrived`.
    let arrived = rt::now();
    head.extensions.insert(info);
    head.extensions.insert(crate::request::CallArrived(arrived));
    if let Some(level) = config.default_compression_level {
        head.extensions
            .insert(crate::codec::compression::DefaultCompressionLevel(level));
    }
    if let Some(extensions) = extensions {
        head.extensions.extend(extensions.clone());
    }
    #[cfg(feature = "tls")]
    if let Some(certs) = peer_certs {
        head.extensions
            .insert(crate::request::PeerCertificates(certs.clone()));
    }
    #[cfg(not(feature = "tls"))]
    let _ = peer_certs;
    // The server's cap applies whether or not the client set a timeout.
    let timeout = [start.timeout, config.timeout].into_iter().flatten().min();
    Some((
        head,
        stream,
        start.content_type,
        timeout.map(|t| later(arrived, t)),
    ))
}

/// How a transport answers a request whose head is malformed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Malformed {
    /// At once: HTTP/3 and HTTP/1.1.
    AtOnce,
    /// After a pause ([`tarpit`]): HTTP/2, as gRPC C++'s chttp2 does. C++
    /// has no tarpit on its other transports.
    Tarpit,
}

/// The shortest and longest pause before a malformed request is answered:
/// gRPC C++'s defaults (`grpc.http.tarpit_min_duration_ms` and
/// `grpc.http.tarpit_max_duration_ms`).
const TARPIT_MIN: Duration = Duration::from_millis(100);
const TARPIT_MAX: Duration = Duration::from_millis(1000);

/// Answers a malformed request after a pause, as gRPC C++ does (its
/// "tarpit"): it slows down a client that probes the server with bad
/// requests, and leaves the stream to HTTP/2 meanwhile, so that a frame the
/// client sends next on it still gets the stream error RFC 9113 requires
/// (a pseudo-header in trailers, a wrong content-length, HEADERS after
/// RST_STREAM) rather than the refusal.
fn tarpit<S: ServerStream>(mut stream: S, answer: http::Response<()>) {
    let pause = tarpit_pause(rt::random_u64());
    rt::spawn(async move {
        rt::sleep(pause).await;
        // A stream the client reset meanwhile takes no answer.
        let _ = stream.send_headers(answer, true);
    })
    .detach();
}

/// A pause in [`TARPIT_MIN`, `TARPIT_MAX`], log-uniform over the range as
/// in gRPC C++, from a random draw.
fn tarpit_pause(draw: u64) -> Duration {
    let (min, max) = (TARPIT_MIN.as_secs_f64(), TARPIT_MAX.as_secs_f64());
    let unit = (draw >> 11) as f64 / (1u64 << 53) as f64;
    let pause = (min.ln() + unit * (max.ln() - min.ln())).exp();
    Duration::from_secs_f64(pause.clamp(min, max))
}

/// Where a call came from, as far as the server knows: the span of the
/// hand-off it came through, and its connection in channelz.
#[derive(Clone, Copy, Default)]
pub(super) struct CallSource<'a> {
    pub(super) parent: Option<&'a tracing::Span>,
    pub(super) socket: Option<&'a SocketNode>,
}

/// Fails a checked call with `status` before anything runs it; the
/// observer sees it start and end.
pub(super) fn refuse_call<S: ServerStream>(
    mut head: http::request::Parts,
    mut stream: S,
    content_type: HeaderValue,
    status: Status,
    routes: &Rc<CoreRoutes>,
) {
    let path = head.uri.path();
    let call_type = routes
        .route(authority_of(&head), path)
        .and_then(|service| service.call_type(path));
    let observed = routes.observer.start(&mut head, call_type, None, None);
    let mut no_metadata = HeaderMap::new();
    let answer = trailers_only(StatusCode::OK, content_type, &mut no_metadata, &status);
    let _ = stream.send_headers(answer, true);
    if let Some(observed) = observed {
        observed.end(&status);
    }
}

/// Runs a checked call: on a task of its own when a service serves its
/// path, otherwise answered `Unimplemented` at once. `open` is called (and
/// its value kept until the call ends) only when the call runs. The call's
/// span is a child of `from.parent` (for a handed call, the span current where
/// it arrived), or else of the current span.
pub(super) fn start_call<S: ServerStream, G: 'static>(
    mut head: http::request::Parts,
    mut stream: S,
    content_type: HeaderValue,
    deadline: Option<Instant>,
    routes: &Rc<CoreRoutes>,
    from: CallSource<'_>,
    open: impl FnOnce() -> G,
) {
    // compio-sim's timing records (`rt::sim::timing`) see every call arrive.
    #[cfg(compio_sim)]
    crate::rt::sim::timing::arrival(
        head.uri.path(),
        head.extensions
            .get::<CallArrived>()
            .map(|arrived| arrived.0),
        deadline,
        &head.headers,
    );
    // compio-sim's RPC faults (`rt::sim::fault`) come first: the call is
    // answered with a status, reset, held until its deadline, or delayed.
    #[cfg(compio_sim)]
    let delay = match crate::rt::sim::fault::server_call(head.uri.path()) {
        // The site takes no GoAway.
        None | Some(Act::GoAway) => None,
        Some(Act::Fail(status)) => return refuse_call(head, stream, content_type, status, routes),
        Some(Act::Reset(code)) => return stream.reset(code),
        Some(Act::Wait(None)) => return stall(stream, deadline),
        Some(Act::Wait(delay)) => delay,
    };
    // An overloaded core sheds the call before spending anything on it.
    let running = match routes.load.run() {
        Ok(running) => running,
        Err(status) => {
            let peer = head.extensions.get::<ConnectInfo>().and_then(|i| i.remote);
            tracing::debug!(peer = peer.map(tracing::field::display), "call shed");
            routes.observer.overload(OverloadEvent::CallShed { peer });
            return refuse_call(head, stream, content_type, status, routes);
        }
    };
    // So does a core that holds its memory budget of request bytes.
    let buffered = match routes.load.buffer() {
        Ok(buffered) => buffered,
        Err(status) => {
            let peer = head.extensions.get::<ConnectInfo>().and_then(|i| i.remote);
            tracing::debug!(
                peer = peer.map(tracing::field::display),
                "call shed past the memory budget"
            );
            routes
                .observer
                .overload(OverloadEvent::CallOverMemoryBudget { peer });
            return refuse_call(head, stream, content_type, status, routes);
        }
    };
    let path = head.uri.path();
    let service = routes.route(authority_of(&head), path).cloned();
    let call_type = service.as_ref().and_then(|service| service.call_type(path));
    let peer = head
        .extensions
        .get::<ConnectInfo>()
        .and_then(|info| info.remote);
    let arrived = head
        .extensions
        .get::<CallArrived>()
        .map(|arrived| arrived.0);
    let mut trace = CallTrace::server(path, peer, call_type, from.parent, arrived);
    if let Some(propagator) = &routes.propagator {
        let metadata =
            crate::metadata::MetadataMap::from_headers(std::mem::take(&mut head.headers));
        propagator.0.extract(&metadata, trace.span());
        head.headers = metadata.into_headers();
    }
    // Observers start in the call's span, so what they record joins it.
    let observed = trace.span().in_scope(|| {
        routes
            .observer
            .start(&mut head, call_type, deadline, from.socket)
    });
    // The authorization policy comes first: a denied client learns nothing
    // about which methods exist.
    let denied = routes.authz.check(&head).err();
    let service = if denied.is_some() { None } else { service };
    match service {
        Some(service) => {
            let open = open();
            let mut state = CallState::new(stream, content_type, DEFAULT_MAX_RECV_MESSAGE_SIZE);
            #[cfg(compio_sim)]
            state.inject_faults(crate::rt::sim::fault::server_messages(head.uri.path()));
            state.observe(observed);
            if let Some(held) = buffered {
                let observer = routes.observer.clone();
                state.count_against(Budget::new(held, observer, peer));
            }
            let span = trace.span().clone();
            state.trace(trace);
            let panics = (routes.handler_panics, routes.panicked.clone());
            let route = Route {
                service,
                layers: routes.layers.get().cloned(),
                call_type,
            };
            let cancel = routes.stop.watch();
            let task = run_call(
                route,
                head,
                state,
                (deadline, cancel),
                panics,
                (open, running),
            );
            #[cfg(compio_sim)]
            let task = async move {
                if let Some(delay) = delay {
                    rt::sleep(delay).await;
                }
                task.await;
            };
            rt::spawn(task.instrument(span)).detach();
        }
        None => {
            let status = denied.unwrap_or_else(|| {
                Status::unimplemented(format!("unknown service {}", service_name(head.uri.path())))
            });
            let mut no_metadata = HeaderMap::new();
            let answer = trailers_only(StatusCode::OK, content_type, &mut no_metadata, &status);
            let _ = stream.send_headers(answer, true);
            trace.end(&status);
            if let Some(observed) = observed {
                observed.end(&status);
            }
        }
    }
}

/// `package.Service` of `/package.Service/Method`; the whole path when it
/// has no such shape.
fn service_name(path: &str) -> &str {
    split_path(path).map_or(path, |(service, _)| service)
}

/// `/package.Service/Method` as (`package.Service`, `Method`).
fn split_path(path: &str) -> Option<(&str, &str)> {
    path.strip_prefix('/')?.rsplit_once('/')
}

/// The call's `:authority`, or its `Host` header (HTTP/1.1), as
/// [`Call::authority`] reads it.
pub(super) fn authority_of(head: &http::request::Parts) -> Option<&str> {
    match head.uri.authority() {
        Some(authority) => Some(authority.as_str()),
        None => head
            .headers
            .get(http::header::HOST)
            .and_then(|host| host.to_str().ok()),
    }
}

/// Where a call goes: its service, the layers before it, and its kind.
struct Route {
    service: Rc<dyn DynService>,
    layers: Option<Rc<[Rc<dyn crate::service::DynLayer>]>>,
    call_type: Option<CallType>,
}

/// Cancels the children of a call when dropped, unless emptied first.
struct CancelChildren(Option<ParentCall>);

impl Drop for CancelChildren {
    fn drop(&mut self) {
        if let Some(parent) = self.0.take() {
            parent.cancel();
        }
    }
}

/// One call, from the handler's start to the status going out, or until
/// `cancel` fires (the shutdown's grace passed). `_open` lives as long as
/// the call. A handler that panics ends the call
/// `Unknown`; then `panics` says what becomes of the panic.
async fn run_call<S: ServerStream, G>(
    route: Route,
    mut head: http::request::Parts,
    state: CallState<S>,
    (deadline, cancel): (Option<Instant>, Watch),
    panics: (HandlerPanics, Rc<PanicSlot>),
    _open: G,
) {
    let method = head.uri.clone();
    // Children the handler propagates from its request are cancelled
    // with the call, also when this task is dropped (the server stops).
    let parent = ParentCall::default();
    head.extensions.insert(parent.clone());
    let mut cancels_children = CancelChildren(Some(parent));
    let state = Rc::new(RefCell::new(state));
    let Route {
        service,
        layers,
        call_type,
    } = route;
    let call = Call::new(
        head,
        deadline,
        call_type,
        state.clone() as Rc<dyn CallHandle>,
    );
    // Made on the first poll, so a panic while making it is caught too.
    let handler = async move {
        match &layers {
            None => service.call(call).await,
            Some(layers) => Next::new(layers, &*service).run(call).await,
        }
    };
    let outcome = drive(&state, deadline, &cancel, handler).await;
    if matches!(outcome, Outcome::Done(_) | Outcome::Panicked(_)) {
        // A call that ends normally cancels nothing, as gRPC C++.
        cancels_children.0 = None;
    }
    drop(cancels_children);
    let payload = match outcome {
        Outcome::Panicked(payload) => {
            state.borrow_mut().finish(Outcome::Panicked(Box::new(())));
            payload
        }
        outcome => {
            // The handler may keep its request stream; from now on it reads
            // an ended call.
            let mut state = state.borrow_mut();
            state.finish(outcome);
            // A hook that panicked ended the call `Unknown` and was logged;
            // its panic goes where a handler's would.
            let (mode, slot) = panics;
            if let Some(payload) = state.take_hook_panic()
                && mode == HandlerPanics::Propagate
            {
                slot.put(payload);
            }
            return;
        }
    };
    let (mode, slot) = panics;
    tracing::error!(
        method = method.path(),
        panic = panic_message(payload.as_ref()),
        propagate = mode == HandlerPanics::Propagate,
        "a handler panicked; the call ended UNKNOWN",
    );
    if mode == HandlerPanics::Propagate {
        slot.put(payload);
    }
}

/// Holds a call's stream without a word until its deadline, then drops it:
/// `Fault::Stall` at `grpc.server.call`.
#[cfg(compio_sim)]
fn stall<S: ServerStream>(stream: S, deadline: Option<Instant>) {
    rt::spawn(async move {
        let _held = stream;
        match deadline {
            Some(deadline) => rt::sleep_until(deadline).await,
            None => std::future::pending().await,
        }
    })
    .detach();
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tarpit_pauses_span_cpps_range() {
        assert_eq!(tarpit_pause(0), TARPIT_MIN);
        let longest = tarpit_pause(u64::MAX);
        assert!(longest <= TARPIT_MAX && longest > Duration::from_millis(999));
        // Log-uniform: the middle draw is the geometric mean, about 316 ms.
        let middle = tarpit_pause(1 << 63).as_millis();
        assert!((315..=317).contains(&middle), "{middle}");
    }

    #[test]
    fn routes_by_service_name() {
        struct Echo;
        impl Service for Echo {
            async fn call(&self, _call: Call) -> Status {
                Status::ok("")
            }
        }
        let mut routes = CoreRoutes::default();
        routes.services.insert("pkg.Echo", Rc::new(Echo));
        assert!(routes.route(None, "/pkg.Echo/Say").is_some());
        assert!(routes.route(None, "/pkg.Echo/").is_some());
        assert!(routes.route(None, "/pkg.Other/Say").is_none());
        assert!(routes.route(None, "pkg.Echo/Say").is_none());
        assert!(routes.route(None, "/x").is_none());
        assert_eq!(service_name("/pkg.Echo/Say"), "pkg.Echo");
        assert_eq!(service_name("/x"), "/x");

        // A fallback takes what no service does, malformed paths included.
        let echo: Rc<dyn DynService> = Rc::new(Echo);
        routes.fallback = Some(echo.clone());
        assert!(!Rc::ptr_eq(
            routes.route(None, "/pkg.Echo/Say").unwrap(),
            &echo
        ));
        assert!(Rc::ptr_eq(
            routes.route(None, "/pkg.Other/Say").unwrap(),
            &echo
        ));
        assert!(Rc::ptr_eq(routes.route(None, "/x").unwrap(), &echo));
    }

    #[test]
    fn routes_by_host_before_the_host_less_services() {
        struct Echo;
        impl Service for Echo {
            async fn call(&self, _call: Call) -> Status {
                Status::ok("")
            }
        }
        let mut routes = CoreRoutes::default();
        let any: Rc<dyn DynService> = Rc::new(Echo);
        let beta: Rc<dyn DynService> = Rc::new(Echo);
        routes.services.insert("pkg.Echo", any.clone());
        routes
            .hosts
            .entry("beta.example:443".into())
            .or_default()
            .insert("pkg.Echo", beta.clone());
        let at = |authority, path| routes.route(authority, path).cloned();
        assert!(Rc::ptr_eq(
            &at(Some("beta.example:443"), "/pkg.Echo/Say").unwrap(),
            &beta
        ));
        // Exactly the authority: another port, or none, is another host.
        assert!(Rc::ptr_eq(
            &at(Some("beta.example"), "/pkg.Echo/Say").unwrap(),
            &any
        ));
        assert!(Rc::ptr_eq(&at(None, "/pkg.Echo/Say").unwrap(), &any));
        // The host has no such service: the host-less one, if any.
        assert!(at(Some("beta.example:443"), "/pkg.Other/Say").is_none());
        assert!(at(Some("beta.example:443"), "/x").is_none());
        routes.services.clear();
        let at = |authority, path| routes.route(authority, path).cloned();
        assert!(at(Some("other.example"), "/pkg.Echo/Say").is_none());
        assert!(Rc::ptr_eq(
            &at(Some("beta.example:443"), "/pkg.Echo/Say").unwrap(),
            &beta
        ));
    }

    #[test]
    fn keepalive_pings_default_to_two_hours_and_twenty_seconds() {
        let server = Server::builder();
        assert_eq!(
            server.config.keepalive_interval,
            Some(Duration::from_secs(2 * 60 * 60))
        );
        assert_eq!(server.config.keepalive_timeout, Duration::from_secs(20));
        let off = Server::builder().http2_keepalive_interval(None);
        assert_eq!(off.config.keepalive_interval, None);
    }

    #[test]
    fn optional_settings_take_none_for_the_default() {
        let server = Server::builder()
            .http2_keepalive_timeout(Duration::from_secs(1))
            .http2_keepalive_timeout(None)
            .handshake_timeout(Some(Duration::from_secs(1)))
            .handshake_timeout(None)
            .timeout(Duration::from_secs(1))
            .timeout(None);
        assert_eq!(server.config.keepalive_timeout, DEFAULT_KEEPALIVE_TIMEOUT);
        assert_eq!(server.config.handshake_timeout, DEFAULT_HANDSHAKE_TIMEOUT);
        assert_eq!(server.config.timeout, None);
    }

    #[test]
    fn an_optional_service_is_added_only_when_some() {
        struct Echo;
        impl NamedService for Echo {
            const NAME: &'static str = "pkg.Echo";
        }
        impl Service for Echo {
            async fn call(&self, _call: Call) -> Status {
                Status::ok("")
            }
        }
        let none = Server::builder().add_optional_service(None::<Echo>);
        assert!(none.routes.services.is_empty());
        let some = none.add_optional_service(Some(Echo));
        assert!(some.routes.services.contains_key("pkg.Echo"));
        let hosted = some
            .add_service_for_host("b.example", Echo)
            .add_service_for_host("a.example", Echo);
        let debug = format!("{hosted:?}");
        assert!(
            debug.contains(r#"hosts: [("a.example", ["pkg.Echo"]), ("b.example", ["pkg.Echo"])]"#),
            "{debug}"
        );
    }

    /// `None` keeps the default HTTP/2 windows.
    #[test]
    fn windows_take_none_for_the_default() {
        let server = Server::builder()
            .initial_stream_window_size(7)
            .initial_stream_window_size(None)
            .initial_connection_window_size(9)
            .initial_connection_window_size(None);
        assert_eq!(server.config.initial_stream_window_size, 7);
        assert_eq!(server.config.initial_connection_window_size, 9);
    }

    /// HTTP/3 steering is on by default and can be turned off.
    #[cfg(feature = "http3")]
    #[test]
    fn http3_steering_can_be_turned_off() {
        assert!(Server::builder().config.http3_steering);
        assert!(
            !Server::builder()
                .http3_steering(false)
                .config
                .http3_steering
        );
    }

    /// A server and its router print their settings: the gate and filter by
    /// name, the core it serves, its services by name, sorted.
    #[test]
    fn servers_and_routers_print_their_settings() {
        struct Echo;
        impl Service for Echo {
            async fn call(&self, _call: Call) -> Status {
                Status::ok("")
            }
        }
        let core = crate::routing::Core::group(2).nth(1).unwrap();
        let mut server = Server::builder()
            .connection_gate(|_: &super::super::IncomingConnection| {
                super::super::Admission::serve()
            })
            .call_filter(|_: &super::super::IncomingCall<'_>| Ok(()))
            .core(&core);
        let printed = format!("{server:?}");
        assert!(printed.contains("ConnectionGate"), "{printed}");
        assert!(printed.contains("CallFilter"), "{printed}");
        assert!(printed.contains("cores: Some(2)"), "{printed}");
        let router = server
            .add_service_named("pkg.B", Echo)
            .add_service_named("pkg.A", Echo)
            .fallback(Echo);
        let printed = format!("{router:?}");
        assert!(
            printed.contains(r#"services: ["pkg.A", "pkg.B"]"#),
            "{printed}"
        );
        assert!(printed.contains("fallback: true"), "{printed}");
    }

    /// A panic kept before the core polls is resumed on its first poll.
    #[test]
    #[should_panic(expected = "kept")]
    fn a_panic_kept_before_the_first_poll_is_resumed() {
        let slot = PanicSlot::default();
        slot.put(Box::new("kept"));
        slot.resume(&mut std::task::Context::from_waker(std::task::Waker::noop()));
    }
}
