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

use super::authenticate::{Authenticate, Check};
use super::call::Budget;
use super::listen_defaults::ListenSettings;
use super::listener::{Listener, ListenerOptions};
use super::load::{LoadShed, SlotLoad};
use super::owner::queue::ConcurrencyLimit;
use super::stop::CallStop;
use super::stream::ServerStream;
use crate::channelz::SocketCounters;
use crate::codec::DEFAULT_MAX_RECV_MESSAGE_SIZE;
use crate::request::{CallArrived, ConnectInfo, ParentCall};
use crate::routing::{Gauge, Placement, Router as RouteRouter};
#[cfg(compio_sim)]
use crate::rt::sim::fault::Act;
use crate::server::redirect::SlotRouting;
use crate::server::{
    Call, CallFilter, CallHandle, CallState, Drive, DynService, NamedService, Outcome, Routes,
    Service, Shield, drive, head, trailers_only,
};
use crate::service::{
    CallObserver, CallType, Interceptor, Next, Observer, OverloadEvent, ServerInterceptors,
    panic_message,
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

pub(super) const DEFAULT_HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(120);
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
    pub(super) max_pending_accept_reset_streams: Option<usize>,
    pub(super) max_local_error_reset_streams: Option<usize>,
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
    /// The most connections served at once on each slot.
    pub(super) max_connections: Option<usize>,
    /// The most calls running at once on one connection.
    pub(super) concurrency_limit: Option<usize>,
    /// The most calls waiting on one connection; `None` for as many as run.
    pub(super) max_queued_per_connection: Option<usize>,
    /// When each slot sheds calls.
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
    /// Whether HTTP/3 connection IDs name this server's slot, so a
    /// reuseport program can steer datagrams to it.
    #[cfg(feature = "http3")]
    pub(super) http3_steering: bool,
    /// The address the server listens on, from [`Server::listen`].
    pub(super) listen: Option<std::net::SocketAddr>,
    /// The backlog and IP versions of the sockets bound on `listen`.
    pub(super) listen_settings: ListenSettings,
    /// The application's own listener, from [`Server::listener`].
    pub(super) listener: Option<serve::Handover<Listener>>,
    /// Whether to serve HTTP/3 too, on the `listen` port.
    #[cfg(feature = "http3")]
    pub(super) http3: bool,
    /// Whether the server serves HTTP/3 alone, no TCP.
    #[cfg(feature = "http3")]
    pub(super) http3_only: bool,
    /// The application's own UDP socket, from [`Server::http3_socket`].
    #[cfg(feature = "http3")]
    pub(super) http3_socket: Option<serve::Handover<std::net::UdpSocket>>,
    /// The QUIC idle timeout and congestion controller.
    #[cfg(feature = "http3")]
    pub(super) http3_quic: crate::transport::http3::QuicTuning,
    /// Whether HTTP/3 takes 0-RTT early data.
    #[cfg(feature = "http3")]
    pub(super) http3_early_data: bool,
    /// Decides per connection how to serve it.
    pub(super) gate: Option<Gate>,
    /// Looks at each request before it is checked as gRPC.
    pub(super) adapter: Option<super::adapter::Adapter>,
    /// Whether plaintext connections may speak HTTP/1.1.
    #[cfg(feature = "http1")]
    pub(super) accept_http1: bool,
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

/// A gRPC server builder, as tonic's `transport::Server`.
///
/// ```no_run
/// # use grpc_compio::server::Server;
/// # async fn run<S>(svc: S) -> Result<(), grpc_compio::transport::Error>
/// # where S: grpc_compio::server::Service + grpc_compio::server::NamedService {
/// Server::builder()
///     .listen("[::1]:50051".parse().unwrap())
///     .add_service(svc)
///     .serve()
///     .await
/// # }
/// ```
#[derive(Debug, Clone, Default)]
pub struct Server {
    config: Config,
    observer: Observer,
    interceptors: ServerInterceptors,
    authz: crate::authz::Policies,
    call_filter: Option<Filter>,
    authenticate: Option<Check>,
    /// `authenticate` was called again: a mistake, found at serve.
    authenticate_twice: bool,
    /// Reads each call's trace context from its metadata.
    propagator: Option<crate::service::Propagator>,
    pub(super) slot: SlotRouting,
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
    /// panic resumes on the serving slot: its `serve` future panics with
    /// it. Run `serve` as the slot's main future and the slot stops, with
    /// its runtime and every connection on it. For applications whose state
    /// a panic may leave half-updated.
    Propagate,
}

impl Server {
    /// A builder with the default settings.
    pub fn builder() -> Self {
        Server::default()
    }
}

#[derive(Default, Clone)]
pub(super) struct SlotRoutes {
    services: HashMap<&'static str, Rc<dyn DynService>>,
    /// Services for one `:authority` only, which take its calls before
    /// `services` (gRPC C++'s `RegisterService(host, service)`).
    hosts: HashMap<String, HashMap<&'static str, Rc<dyn DynService>>>,
    /// Takes the calls no service in `services` serves.
    fallback: Option<Rc<dyn DynService>>,
    pub(super) observer: Observer,
    /// The interceptors every call goes through, outermost first.
    interceptors: ServerInterceptors,
    pub(super) authz: crate::authz::Policies,
    /// The server-wide call filter, if any.
    pub(super) call_filter: Option<Filter>,
    /// The check calls wait for before they are routed, if any.
    pub(super) authenticate: Option<Check>,
    authenticate_twice: bool,
    /// Parents each call's span on the trace context it carries.
    pub(super) propagator: Option<crate::service::Propagator>,
    pub(super) slot: SlotRouting,
    handler_panics: HandlerPanics,
    /// A handler's panic to resume on the serving slot
    /// ([`HandlerPanics::Propagate`]).
    pub(super) panicked: Rc<PanicSlot>,
    /// The calls running and waiting on this slot, for load shedding.
    pub(super) load: Rc<SlotLoad>,
    /// How a shutdown ends the calls of this slot.
    pub(super) stop: Rc<CallStop>,
    /// How long a read for the router waits for the first message of a call
    /// without a deadline: the server's handshake timeout.
    pub(super) read_wait: Duration,
    /// The services of an [`HttpServer`](crate::server::HttpServer): when
    /// set, its connections speak HTTP/1.1 to them alone.
    #[cfg(feature = "http1")]
    pub(super) http: Option<Rc<super::http_server::HttpRoutes>>,
}

/// Holds a handler's panic until the serving slot resumes it.
#[derive(Default)]
pub(super) struct PanicSlot {
    payload: RefCell<Option<Box<dyn std::any::Any + Send>>>,
    waker: RefCell<Option<std::task::Waker>>,
}

impl PanicSlot {
    /// Keeps `payload` (the first, if several handlers panic) and wakes the
    /// slot.
    pub(super) fn put(&self, payload: Box<dyn std::any::Any + Send>) {
        self.payload.borrow_mut().get_or_insert(payload);
        if let Some(waker) = self.waker.borrow_mut().take() {
            waker.wake();
        }
    }

    /// Resumes a panic kept here, on the slot polling this. The slot's
    /// serving loops call it on every poll.
    pub(super) fn resume(&self, cx: &mut std::task::Context<'_>) {
        let payload = self.payload.borrow_mut().take();
        if let Some(payload) = payload {
            std::panic::resume_unwind(payload);
        }
        *self.waker.borrow_mut() = Some(cx.waker().clone());
    }
}

impl SlotRoutes {
    /// Fails on settings that can't be meant.
    fn check(&self) -> Result<(), Error> {
        if self.authenticate_twice {
            return Err(Error::Config(
                "Server::authenticate was called twice: a server has one check, and dropping \
                 either would let its callers in; make one that does both"
                    .to_owned(),
            ));
        }
        self.slot.check()
    }

    /// Runs the server's `check` on a new call.
    pub(super) async fn authenticate<S: ServerStream>(
        &self,
        check: &Check,
        head: &mut http::request::Parts,
        stream: &mut S,
        deadline: Option<Instant>,
    ) -> Result<(), Status> {
        let cancel = self.stop.watch();
        let panics = (self.handler_panics, &*self.panicked);
        check.run(head, stream, deadline, &cancel, panics).await
    }

    /// Runs the call filters on a new call: the connection's, if it has one,
    /// then the server's. On the slot that accepted the call, before it is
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

    /// Whether the service of `path` (on `authority`) says the method is safe
    /// to repeat
    /// ([`Service::is_idempotent`](super::Service::is_idempotent)).
    #[cfg(feature = "http3")]
    pub(super) fn is_idempotent(&self, authority: Option<&str>, path: &str) -> bool {
        self.route(authority, path)
            .is_some_and(|service| service.is_idempotent(path))
    }
}

/// Services to serve, and the server settings: what `Server::add_service`
/// returns.
pub struct Router {
    pub(super) config: Config,
    pub(super) routes: SlotRoutes,
}

/// A shutdown signal that keeps the server's own grace.
pub(super) async fn no_override(signal: impl Future<Output = ()>) -> Option<Duration> {
    signal.await;
    None
}

mod config;
mod dispatch;
mod policy;
mod prepare;
mod read_message;
#[cfg(any(feature = "http1", feature = "http3"))]
mod relayed;
#[cfg(feature = "client")]
mod remote;
mod router;
mod serve;
mod services;
mod transport;

pub(super) use self::dispatch::*;
pub(super) use self::prepare::*;
pub(super) use self::read_message::*;
#[cfg(any(feature = "http1", feature = "http3"))]
pub(super) use self::relayed::*;
#[cfg(feature = "http1")]
pub(in crate::server) use self::serve::Handover;

#[cfg(test)]
mod tests;
