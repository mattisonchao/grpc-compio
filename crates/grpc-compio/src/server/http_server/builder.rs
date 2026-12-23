//! [`HttpServer`] and its settings, named and defaulted as
//! [`Server`](crate::server::Server)'s.

use std::rc::Rc;
use std::time::Duration;

use super::HttpService;
use super::routes::HttpRoutes;
use crate::server::builder::{Config, DEFAULT_HANDSHAKE_TIMEOUT, Gate};
use crate::server::{Authenticate, HandlerPanics, Listener};
#[cfg(feature = "tls")]
use crate::transport::Error;

/// A plain HTTP/1.1 server: [`HttpService`]s at paths, beside gRPC.
///
/// Its settings have [`Server`](crate::server::Server)'s names and
/// defaults. It serves on its own with [`serve`](Self::serve), or on a slot
/// as one of its servers
/// ([`Slot::add_server`](crate::server::Slot::add_server)), where it opens
/// its port with the others and stops in its turn.
///
/// A request is checked by [`authenticate`](Self::authenticate), if set,
/// then goes to the service of its path: the one added at that path, else
/// the one at its longest prefix that ends in `/`. A request no service
/// takes gets 404. HTTP/1.1 only, one request at a time per connection.
///
/// ```no_run
/// use grpc_compio::server::{HttpBody, HttpServer};
/// use http::{Request, Response};
///
/// # async fn run() -> Result<(), grpc_compio::transport::Error> {
/// HttpServer::builder()
///     .listen("[::1]:8080".parse().unwrap())
///     .add_service("/healthz", async |_: Request<HttpBody>| {
///         Response::new(HttpBody::from("ok\n"))
///     })
///     .serve()
///     .await
/// # }
/// ```
#[derive(Debug, Clone)]
pub struct HttpServer {
    pub(super) config: Config,
    pub(super) routes: HttpRoutes,
    pub(super) handler_panics: HandlerPanics,
    /// The first setting that can't be used, reported before any port
    /// opens.
    pub(super) error: Option<String>,
}

impl HttpServer {
    /// A builder with the default settings.
    pub fn builder() -> Self {
        HttpServer {
            // No HTTP/2 PINGs here, so no TCP_USER_TIMEOUT from them.
            config: Config {
                keepalive_interval: None,
                ..Config::default()
            },
            routes: HttpRoutes::default(),
            handler_panics: HandlerPanics::default(),
            error: None,
        }
    }

    /// Serves `service` at `path`: that path alone, or with a trailing `/`,
    /// every path that starts with it. The longest match wins.
    ///
    /// A path without a leading `/`, or one that has a service already,
    /// fails [`serve`](Self::serve) (or the slot) with [`Error::Config`](crate::transport::Error::Config)
    /// before any port opens.
    pub fn add_service(mut self, path: &str, service: impl HttpService) -> Self {
        if let Err(error) = self.routes.add(path, Rc::new(service)) {
            self.error.get_or_insert(error);
        }
        self
    }

    /// Checks every request before anything else is done with it, even
    /// before its path is looked up, so a caller it refuses doesn't learn
    /// which paths exist. Takes the same check as
    /// [`Server::authenticate`](crate::server::Server::authenticate) (see
    /// [`Authenticate`]), so one value can guard both servers of a slot.
    /// What it adds to the request's extensions, the caller's identity say,
    /// reaches the service. It may wait; a client that goes away, or the end
    /// of a shutdown's grace, drops it.
    ///
    /// A refusal is answered 401 for `Unauthenticated`, with a
    /// `WWW-Authenticate` challenge (the status's `www-authenticate`
    /// metadata entry, else `Bearer`); 403 for `PermissionDenied`; 503 for
    /// `Unavailable`; 500 for the rest, with no body. Off by default; set
    /// twice, it is [`Error::Config`](crate::transport::Error::Config) when
    /// the server starts.
    ///
    /// ```
    /// use grpc_compio::Status;
    /// use grpc_compio::server::{HttpServer, RequestHead};
    ///
    /// let server = HttpServer::builder().authenticate(async |request: &mut RequestHead<'_>| {
    ///     match request.headers().get("authorization") {
    ///         Some(token) if token == "Bearer ops" => Ok(()),
    ///         _ => Err(Status::unauthenticated("no valid token")),
    ///     }
    /// });
    /// ```
    pub fn authenticate(mut self, check: impl Authenticate) -> Self {
        if self.routes.authenticate.is_some() {
            self.error
                .get_or_insert_with(|| "HttpServer::authenticate is set once".to_owned());
        }
        self.routes.authenticate = Some(Rc::new(check));
        self
    }

    /// The address this server listens on, as
    /// [`Server::listen`](crate::server::Server::listen): on every slot of
    /// [`Slots`](crate::server::Slots), with `SO_REUSEPORT`; port 0 binds
    /// a port the system picks.
    pub fn listen(mut self, addr: std::net::SocketAddr) -> Self {
        self.config.listen = Some(addr);
        self
    }

    /// Serves the connections `listener` takes, instead of listening on an
    /// address, as [`Server::listener`](crate::server::Server::listener).
    pub fn listener(mut self, listener: Listener) -> Self {
        self.config.listener = Some(crate::server::builder::Handover::new(listener));
        self
    }

    /// Serves over TLS, as
    /// [`Server::tls_config`](crate::server::Server::tls_config). ALPN
    /// offers `http/1.1` alone.
    ///
    /// # Errors
    ///
    /// [`Error::Tls`](crate::transport::Error::Tls) if the identity or the CA doesn't parse.
    #[cfg(feature = "tls")]
    pub fn tls_config(
        mut self,
        config: crate::transport::tls::ServerTlsConfig,
    ) -> Result<Self, Error> {
        self.config.tls = Some(config.build()?);
        Ok(self)
    }

    /// The most connections each slot serves at once, as
    /// [`Server::max_connections`](crate::server::Server::max_connections):
    /// past it, a new connection is closed as soon as it is accepted.
    /// Default: no limit.
    pub fn max_connections(mut self, max: impl Into<Option<usize>>) -> Self {
        self.config.max_connections = max.into();
        self
    }

    /// How long a new connection has to send its first request head, after
    /// TLS, and a kept-alive one its next. Default (and `None`) 120 s, as
    /// [`Server::handshake_timeout`](crate::server::Server::handshake_timeout).
    pub fn handshake_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.config.handshake_timeout = timeout.into().unwrap_or(DEFAULT_HANDSHAKE_TIMEOUT);
        self
    }

    /// The largest request head, in bytes: the request line and the header
    /// fields. A bigger one, or one with more than 128 fields, is answered
    /// 431 and the connection closes. Default (and `None`) 16 KiB.
    pub fn max_header_size(mut self, size: impl Into<Option<u32>>) -> Self {
        self.config.header_limits.set_hard(size.into());
        self
    }

    /// How long requests in flight get to finish once a shutdown starts, as
    /// [`Server::shutdown_grace`](crate::server::Server::shutdown_grace):
    /// the server stops accepting, answers no new request, and closes each
    /// connection once its response is out. Past the grace, the services
    /// still answering are dropped and their connections closed. Default
    /// (and `None`): as long as they need.
    pub fn shutdown_grace(mut self, grace: impl Into<Option<Duration>>) -> Self {
        self.config.shutdown_grace = grace.into();
        self
    }

    /// Sets `TCP_NODELAY` on each connection (on by default), as
    /// [`Server::tcp_nodelay`](crate::server::Server::tcp_nodelay).
    pub fn tcp_nodelay(mut self, enabled: bool) -> Self {
        self.config.tcp.nodelay = enabled;
        self
    }

    /// Sets TCP keep-alive on each connection (off by default), as
    /// [`Server::tcp_keepalive`](crate::server::Server::tcp_keepalive).
    pub fn tcp_keepalive(mut self, idle: impl Into<Option<Duration>>) -> Self {
        self.config.tcp.set_keepalive_time(idle.into());
        self
    }

    /// The time between TCP keep-alive probes, as
    /// [`Server::tcp_keepalive_interval`](crate::server::Server::tcp_keepalive_interval).
    pub fn tcp_keepalive_interval(mut self, interval: impl Into<Option<Duration>>) -> Self {
        self.config.tcp.set_keepalive_interval(interval.into());
        self
    }

    /// How many unanswered TCP keep-alive probes drop the connection, as
    /// [`Server::tcp_keepalive_retries`](crate::server::Server::tcp_keepalive_retries).
    pub fn tcp_keepalive_retries(mut self, retries: impl Into<Option<u32>>) -> Self {
        self.config.tcp.set_keepalive_retries(retries.into());
        self
    }

    /// Has `gate` decide, for each accepted connection, whether to serve it
    /// and with which TLS, as
    /// [`Server::connection_gate`](crate::server::Server::connection_gate).
    /// The [`CallFilter`](crate::server::__internal::CallFilter) it gives checks each
    /// request's head, before [`authenticate`](Self::authenticate); its
    /// refusals are answered as that check's are.
    #[doc(hidden)] // Unstable: see `server::__internal`.
    pub fn connection_gate(mut self, gate: impl crate::server::__internal::ConnectionGate) -> Self {
        self.config.gate = Some(Gate(Rc::new(gate)));
        self
    }

    /// What the server does when a service panics, as
    /// [`Server::handler_panics`](crate::server::Server::handler_panics):
    /// the request is answered 500 and the panic logged, and with
    /// [`HandlerPanics::Propagate`] the panic then resumes on the serving
    /// slot.
    pub fn handler_panics(mut self, mode: HandlerPanics) -> Self {
        self.handler_panics = mode;
        self
    }
}
