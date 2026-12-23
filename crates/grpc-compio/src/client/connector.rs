//! Custom connectors: the application dials the byte stream a connection
//! runs on, and the channel runs TLS (when the endpoint has it) and HTTP/2
//! over it.

use std::cell::RefCell;
use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use http::Uri;

use crate::rt::{self, TryWithLocal};
use crate::transport::custom::{AsyncRead, AsyncWrite, BoxIo};
use crate::transport::tcp::TcpOptions;

/// Opens the byte streams a channel's connections run on, in place of
/// grpc-compio's own TCP, Unix socket or in-process dialing: a test pipe, a
/// SOCKS or other tunnel, vsock, a socket made with options of your own, or
/// a stream dialed before the channel existed.
///
/// The channel calls [`connect`](Self::connect) on its own slot each time
/// it needs a connection (the first call, a reconnect, connection scaling),
/// then runs TLS over the stream when the endpoint has a TLS config, and
/// HTTP/2. A connector carries HTTP/2 only: HTTP/3 runs on UDP that
/// grpc-compio opens itself. The endpoint's proxy and TCP options don't
/// apply; the connector decides how to dial.
///
/// A connector that fails fails the dial: waiting calls get `UNAVAILABLE`
/// with the error's message, and the channel tries again after its connect
/// backoff. The endpoint's connect timeout bounds each attempt.
///
/// Connectors are per-slot and need not be `Send`. A closure that takes the
/// [`ConnectTarget`] and returns a future of a stream is one:
///
/// ```
/// use grpc_compio::client::{ConnectTarget, Endpoint};
///
/// let endpoint = Endpoint::from_static("http://backend:50051").connector(
///     |target: ConnectTarget| async move {
///         // Dial however you like; here, plain TCP to the endpoint.
///         grpc_compio::client::TcpConnector::new().dial(&target).await
///     },
/// );
/// let channel = endpoint.connect_lazy();
/// # drop(channel);
/// ```
pub trait Connector: 'static {
    /// The stream it opens.
    type Io: AsyncRead + AsyncWrite + Unpin + 'static;

    /// Opens a stream to `target`.
    fn connect(&self, target: ConnectTarget) -> impl Future<Output = io::Result<Self::Io>>;
}

impl<F, Fut, I> Connector for F
where
    F: Fn(ConnectTarget) -> Fut + 'static,
    Fut: Future<Output = io::Result<I>>,
    I: AsyncRead + AsyncWrite + Unpin + 'static,
{
    type Io = I;

    fn connect(&self, target: ConnectTarget) -> impl Future<Output = io::Result<I>> {
        self(target)
    }
}

/// Where a [`Connector`] dials: the endpoint's URI, and the addresses the
/// channel's resolver found for this connection, if it has a resolver.
#[derive(Debug, Clone)]
pub struct ConnectTarget {
    uri: Uri,
    addresses: Vec<SocketAddr>,
    tls: bool,
}

/// The old name of [`ConnectTarget`].
#[deprecated(since = "0.13.0", note = "renamed to `ConnectTarget`")]
pub type DialTarget = ConnectTarget;

impl ConnectTarget {
    pub(crate) fn new(uri: Uri, addresses: Vec<SocketAddr>, tls: bool) -> Self {
        ConnectTarget {
            uri,
            addresses,
            tls,
        }
    }

    /// The endpoint's URI.
    pub fn uri(&self) -> &Uri {
        &self.uri
    }

    /// The addresses to dial, as a balanced channel's resolver gave them;
    /// empty for a channel without one, which leaves resolving the URI to
    /// the connector.
    pub fn addresses(&self) -> &[SocketAddr] {
        &self.addresses
    }

    /// The URI's host, without the brackets of an IPv6 address.
    pub fn host(&self) -> &str {
        let host = self.uri.host().unwrap_or_default();
        host.trim_start_matches('[').trim_end_matches(']')
    }

    /// The URI's port, or the scheme's (443 over TLS, else 80).
    pub fn port(&self) -> u16 {
        let default = if self.tls { 443 } else { 80 };
        self.uri.port_u16().unwrap_or(default)
    }
}

/// grpc-compio's own TCP dialing as a [`Connector`], to build on: dial the
/// target (or a SOCKS proxy, a jump host) and go on from the stream it
/// gives.
///
/// It dials the target's resolved addresses, else the URI's host and port,
/// in order until one answers, with `TCP_NODELAY` on (by default) and the
/// keep-alive set here.
#[derive(Debug, Clone, Copy, Default)]
pub struct TcpConnector {
    tcp: TcpOptions,
}

impl TcpConnector {
    /// A TCP connector with the default options.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets `TCP_NODELAY` (on by default).
    pub fn tcp_nodelay(mut self, enabled: bool) -> Self {
        self.tcp.nodelay = enabled;
        self
    }

    /// Sets TCP keep-alive (off by default).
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

    /// The local (source) address of each connection, as
    /// [`Endpoint::local_address`](super::Endpoint::local_address): the
    /// socket binds to it before it connects, for addresses of its family.
    /// `None` (the default) lets the system choose.
    pub fn local_address(mut self, address: impl Into<Option<std::net::IpAddr>>) -> Self {
        self.tcp.local_address = address.into();
        self
    }

    /// Sets `TCP_USER_TIMEOUT` (gRFC A18): how long sent data may go
    /// unacknowledged before the kernel drops the connection. Unset (and
    /// `None`) leaves the option unset: the connector knows nothing of the
    /// channel's keep-alive. Linux only: elsewhere the setting does nothing.
    pub fn tcp_user_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.tcp.set_user_timeout(timeout.into());
        self
    }

    /// Dials `target` over TCP.
    pub async fn dial(&self, target: &ConnectTarget) -> io::Result<rt::TcpStream> {
        let addresses = match target.addresses() {
            [] => {
                let (host, port) = (target.host(), target.port());
                match host.parse::<std::net::IpAddr>() {
                    Ok(ip) => vec![SocketAddr::new(ip, port)],
                    Err(_) => rt::lookup_host(host, port).await?,
                }
            }
            listed => listed.to_vec(),
        };
        self.dial_any(&addresses).await
    }

    /// Dials the first of `addresses` that answers.
    pub async fn dial_any(&self, addresses: &[SocketAddr]) -> io::Result<rt::TcpStream> {
        let mut last = io::Error::new(io::ErrorKind::NotFound, "no addresses to dial");
        for &address in addresses {
            match rt::TcpStream::connect_with(address, &self.tcp).await {
                Ok(stream) => return Ok(stream),
                Err(error) => {
                    last = io::Error::new(error.kind(), format!("dial tcp {address}: {error}"));
                }
            }
        }
        Err(last)
    }
}

impl Connector for TcpConnector {
    type Io = rt::TcpStream;

    async fn connect(&self, target: ConnectTarget) -> io::Result<rt::TcpStream> {
        self.dial(&target).await
    }
}

/// A connector behind one type, for the endpoint to hold.
pub(crate) trait DynConnector {
    fn connect_boxed(
        &self,
        target: ConnectTarget,
    ) -> Pin<Box<dyn Future<Output = io::Result<BoxIo>> + '_>>;
}

impl<C: Connector> DynConnector for C {
    fn connect_boxed(
        &self,
        target: ConnectTarget,
    ) -> Pin<Box<dyn Future<Output = io::Result<BoxIo>> + '_>> {
        Box::pin(async move {
            let io = self.connect(target).await?;
            Ok(Box::new(io) as BoxIo)
        })
    }
}

type Maker = Arc<dyn Fn() -> Rc<dyn DynConnector> + Send + Sync>;

/// An endpoint's connector, kept so that the endpoint stays `Send`: a
/// maker that builds one on each slot that dials, or a connector of one
/// slot (its thread, or its simulated core), held in that slot's registry.
#[derive(Clone)]
pub(crate) enum ConnectorSource {
    Make(Maker),
    Local(Arc<LocalKey>),
}

impl fmt::Debug for ConnectorSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConnectorSource::Make(_) => f.write_str("Connector(per slot)"),
            ConnectorSource::Local(key) => write!(f, "Connector(local {})", key.id),
        }
    }
}

/// The connectors of this slot's endpoints, by id: one map per thread, or
/// per simulated core under compio-sim, whose slots all run on one thread.
/// Ids are random, so another slot's id never names one of these.
type Registry = RefCell<HashMap<u64, Rc<dyn DynConnector>>>;

crate::rt::slot_local! {
    static LOCAL: Registry = RefCell::new(HashMap::new());
}

/// Names a connector in the registry of the slot that made it, and
/// removes it once the last endpoint holding it is dropped there.
pub(crate) struct LocalKey {
    id: u64,
}

impl Drop for LocalKey {
    fn drop(&mut self) {
        // Dropped on another slot, this removes nothing: the entry stays
        // until its own slot ends.
        let _ = LOCAL.try_with_local(|local| local.borrow_mut().remove(&self.id));
    }
}

impl ConnectorSource {
    /// A connector made by `make` on each slot that dials.
    pub(crate) fn make<C, F>(make: F) -> Self
    where
        C: Connector,
        F: Fn() -> C + Send + Sync + 'static,
    {
        ConnectorSource::Make(Arc::new(move || Rc::new(make()) as Rc<dyn DynConnector>))
    }

    /// `connector`, usable on this slot only.
    pub(crate) fn local<C: Connector>(connector: C) -> Self {
        let id = crate::rt::random_u64();
        LOCAL.with(|local| {
            local
                .borrow_mut()
                .insert(id, Rc::new(connector) as Rc<dyn DynConnector>)
        });
        ConnectorSource::Local(Arc::new(LocalKey { id }))
    }

    /// The connector to dial with on this slot.
    pub(crate) fn get(&self) -> io::Result<Rc<dyn DynConnector>> {
        match self {
            ConnectorSource::Make(make) => Ok(make()),
            ConnectorSource::Local(key) => LOCAL
                .with(|local| local.borrow().get(&key.id).cloned())
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::Unsupported,
                        "the endpoint's connector belongs to another thread; \
                         use Endpoint::connector_with to make one per slot",
                    )
                }),
        }
    }
}

#[cfg(test)]
mod tests;
