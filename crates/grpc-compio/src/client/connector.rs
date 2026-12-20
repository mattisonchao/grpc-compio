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

use crate::rt;
use crate::transport::custom::{AsyncRead, AsyncWrite, BoxIo};
use crate::transport::tcp::TcpOptions;

/// Opens the byte streams a channel's connections run on, in place of
/// grpc-compio's own TCP, Unix socket or in-process dialing: a test pipe, a
/// SOCKS or other tunnel, vsock, a socket made with options of your own, or
/// a stream dialed before the channel existed.
///
/// The channel calls [`connect`](Self::connect) on its own core each time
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
/// Connectors are per-core and need not be `Send`. A closure that takes the
/// [`DialTarget`] and returns a future of a stream is one:
///
/// ```
/// use grpc_compio::client::{DialTarget, Endpoint};
///
/// let endpoint = Endpoint::from_static("http://backend:50051").connector(
///     |target: DialTarget| async move {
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
    fn connect(&self, target: DialTarget) -> impl Future<Output = io::Result<Self::Io>>;
}

impl<F, Fut, I> Connector for F
where
    F: Fn(DialTarget) -> Fut + 'static,
    Fut: Future<Output = io::Result<I>>,
    I: AsyncRead + AsyncWrite + Unpin + 'static,
{
    type Io = I;

    fn connect(&self, target: DialTarget) -> impl Future<Output = io::Result<I>> {
        self(target)
    }
}

/// Where a [`Connector`] dials: the endpoint's URI, and the addresses the
/// channel's resolver found for this connection, if it has a resolver.
#[derive(Debug, Clone)]
pub struct DialTarget {
    uri: Uri,
    addresses: Vec<SocketAddr>,
    tls: bool,
}

impl DialTarget {
    pub(crate) fn new(uri: Uri, addresses: Vec<SocketAddr>, tls: bool) -> Self {
        DialTarget {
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

    /// Dials `target` over TCP.
    pub async fn dial(&self, target: &DialTarget) -> io::Result<rt::TcpStream> {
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

    async fn connect(&self, target: DialTarget) -> io::Result<rt::TcpStream> {
        self.dial(&target).await
    }
}

/// A connector behind one type, for the endpoint to hold.
pub(crate) trait DynConnector {
    fn connect_boxed(
        &self,
        target: DialTarget,
    ) -> Pin<Box<dyn Future<Output = io::Result<BoxIo>> + '_>>;
}

impl<C: Connector> DynConnector for C {
    fn connect_boxed(
        &self,
        target: DialTarget,
    ) -> Pin<Box<dyn Future<Output = io::Result<BoxIo>> + '_>> {
        Box::pin(async move {
            let io = self.connect(target).await?;
            Ok(Box::new(io) as BoxIo)
        })
    }
}

type Maker = Arc<dyn Fn() -> Rc<dyn DynConnector> + Send + Sync>;

/// An endpoint's connector, kept so that the endpoint stays `Send`: a
/// maker that builds one on each core that dials, or a connector of one
/// core (its thread, or its simulated core), held in that core's registry.
#[derive(Clone)]
pub(crate) enum ConnectorSource {
    Make(Maker),
    Local(Arc<LocalKey>),
}

impl fmt::Debug for ConnectorSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ConnectorSource::Make(_) => f.write_str("Connector(per core)"),
            ConnectorSource::Local(key) => write!(f, "Connector(local {})", key.id),
        }
    }
}

/// The connectors of this core's endpoints, by id: one map per thread, or
/// per simulated core under compio-sim, whose cores all run on one thread.
/// Ids are random, so another core's id never names one of these.
type Registry = RefCell<HashMap<u64, Rc<dyn DynConnector>>>;

#[cfg(not(compio_sim))]
thread_local! {
    static LOCAL: Registry = RefCell::new(HashMap::new());
}

#[cfg(compio_sim)]
compio_sim::core_local! {
    static LOCAL: Registry = RefCell::new(HashMap::new());
}

/// Names a connector in the registry of the core that made it, and
/// removes it once the last endpoint holding it is dropped there.
pub(crate) struct LocalKey {
    id: u64,
}

impl Drop for LocalKey {
    fn drop(&mut self) {
        // Dropped on another core, this removes nothing: the entry stays
        // until its own core ends.
        #[cfg(not(compio_sim))]
        let _ = LOCAL.try_with(|local| local.borrow_mut().remove(&self.id));
        #[cfg(compio_sim)]
        LOCAL.with(|local| local.borrow_mut().remove(&self.id));
    }
}

impl ConnectorSource {
    /// A connector made by `make` on each core that dials.
    pub(crate) fn make<C, F>(make: F) -> Self
    where
        C: Connector,
        F: Fn() -> C + Send + Sync + 'static,
    {
        ConnectorSource::Make(Arc::new(move || Rc::new(make()) as Rc<dyn DynConnector>))
    }

    /// `connector`, usable on this core only.
    pub(crate) fn local<C: Connector>(connector: C) -> Self {
        let id = crate::rt::random_u64();
        LOCAL.with(|local| {
            local
                .borrow_mut()
                .insert(id, Rc::new(connector) as Rc<dyn DynConnector>)
        });
        ConnectorSource::Local(Arc::new(LocalKey { id }))
    }

    /// The connector to dial with on this core.
    pub(crate) fn get(&self) -> io::Result<Rc<dyn DynConnector>> {
        match self {
            ConnectorSource::Make(make) => Ok(make()),
            ConnectorSource::Local(key) => LOCAL
                .with(|local| local.borrow().get(&key.id).cloned())
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::Unsupported,
                        "the endpoint's connector belongs to another thread; \
                         use Endpoint::connector_with to make one per core",
                    )
                }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn targets_default_the_port_by_scheme() {
        let plain = DialTarget::new(Uri::from_static("http://[::1]"), Vec::new(), false);
        assert_eq!((plain.host(), plain.port()), ("::1", 80));
        let secure = DialTarget::new(Uri::from_static("https://example.com"), Vec::new(), true);
        assert_eq!((secure.host(), secure.port()), ("example.com", 443));
        let explicit = DialTarget::new(Uri::from_static("http://h:7"), Vec::new(), true);
        assert_eq!(explicit.port(), 7);
    }

    #[test]
    fn a_local_connector_is_gone_with_its_endpoints() {
        let source = ConnectorSource::local(TcpConnector::new());
        let copy = source.clone();
        assert!(source.get().is_ok());
        drop(source);
        assert!(copy.get().is_ok(), "a copy keeps it");
        let ConnectorSource::Local(key) = &copy else {
            panic!("a local connector is held locally");
        };
        let id = key.id;
        drop(copy);
        assert!(LOCAL.with(|local| !local.borrow().contains_key(&id)));
    }

    #[test]
    fn a_local_connector_fails_on_another_thread() {
        let source = ConnectorSource::local(TcpConnector::new());
        let elsewhere = source.clone();
        let error = std::thread::spawn(move || elsewhere.get().err().map(|e| e.to_string()))
            .join()
            .expect("the thread ends");
        assert!(
            error
                .expect("no connector there")
                .contains("another thread")
        );
        assert!(source.get().is_ok());
    }
}
