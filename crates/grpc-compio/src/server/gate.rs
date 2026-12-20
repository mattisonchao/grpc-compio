//! Deciding per connection how to serve it: the hook an xDS-enabled server
//! (gRFC A36) uses to pick a filter chain for each connection, with its own
//! TLS, call filter and drain signal.

use std::cell::{Cell, OnceCell, RefCell};
use std::fmt;
use std::net::SocketAddr;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use crate::Status;
use crate::metadata::MetadataMap;
use crate::request::ConnectInfo;

/// Decides, for each accepted connection, whether to serve it and how.
///
/// Set one with
/// [`Server::connection_gate`](crate::server::Server::connection_gate). It runs on
/// the core that accepted the connection, before any TLS handshake, so it
/// sees only the addresses.
pub trait ConnectionGate: 'static {
    /// How to serve `connection`, if at all.
    fn admit(&self, connection: &IncomingConnection) -> Admission;
}

impl<F: Fn(&IncomingConnection) -> Admission + 'static> ConnectionGate for F {
    fn admit(&self, connection: &IncomingConnection) -> Admission {
        self(connection)
    }
}

/// An accepted connection, as a [`ConnectionGate`] sees it.
#[derive(Debug, Clone, Copy)]
pub struct IncomingConnection {
    local: Option<SocketAddr>,
    remote: Option<SocketAddr>,
}

impl IncomingConnection {
    pub(crate) fn of(info: &ConnectInfo) -> Self {
        IncomingConnection {
            local: info.local,
            remote: info.remote,
        }
    }

    /// The server's address the client connected to; `None` on Unix
    /// sockets and in-process transports.
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.local
    }

    /// The client's address; `None` on Unix sockets and in-process
    /// transports.
    pub fn remote_addr(&self) -> Option<SocketAddr> {
        self.remote
    }
}

/// Which TLS a connection gets.
#[derive(Clone, Default)]
pub(crate) enum TlsChoice {
    /// The server's own [`tls_config`](super::Server::tls_config), if any.
    #[default]
    Server,
    /// None: plaintext, whatever the server's config.
    Plaintext,
    /// This one.
    #[cfg(feature = "tls")]
    Tls(crate::transport::tls::ServerTransportSecurity),
}

/// What a [`ConnectionGate`] decided for one connection.
#[derive(Clone, Default)]
pub struct Admission {
    pub(crate) refused: bool,
    pub(crate) tls: TlsChoice,
    pub(crate) filter: Option<Rc<dyn CallFilter>>,
    pub(crate) drain: Option<Rc<DrainInner>>,
}

impl fmt::Debug for Admission {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Admission")
            .field("refused", &self.refused)
            .field("filter", &self.filter.is_some())
            .field("drain", &self.drain.is_some())
            .finish_non_exhaustive()
    }
}

impl Admission {
    /// Serve the connection as the server is configured.
    pub fn serve() -> Self {
        Self::default()
    }

    /// Close the connection at once.
    pub fn refuse() -> Self {
        Admission {
            refused: true,
            ..Self::default()
        }
    }

    /// Serve it over this TLS, instead of the server's.
    #[cfg(feature = "tls")]
    pub fn tls(mut self, tls: &crate::transport::tls::ServerTransportSecurity) -> Self {
        self.tls = TlsChoice::Tls(tls.clone());
        self
    }

    /// Serve it in plaintext, even if the server has TLS.
    pub fn plaintext(mut self) -> Self {
        self.tls = TlsChoice::Plaintext;
        self
    }

    /// Check every call of the connection with `filter` before its handler
    /// runs (and before core routing hands it elsewhere).
    pub fn call_filter(mut self, filter: Rc<dyn CallFilter>) -> Self {
        self.filter = Some(filter);
        self
    }

    /// Drain the connection when `drain` fires.
    pub fn drain_on(mut self, drain: &Drain) -> Self {
        self.drain = Some(drain.0.clone());
        self
    }
}

/// Accepts or refuses a call from its head alone, before anything else is
/// spent on it.
///
/// A filter runs on the core that accepted the call, as soon as its head
/// has passed the protocol checks: before the call is handed to its owner
/// core (see [`Server::route_by`](crate::server::Server::route_by)), and
/// before a call task starts or any of its body is read. `Err(status)`
/// answers the call with `status` at once, in one header block. The
/// [observer](crate::service::CallObserver) sees a refused call start and
/// end, as every call the server answers. Use a filter to turn away
/// unwanted callers cheaply: by a header, a quota, the method or the peer.
///
/// Set one for every call with
/// [`Server::call_filter`](crate::server::Server::call_filter), or for the
/// calls of one connection with [`Admission::call_filter`], as an xDS
/// server's HTTP filters do. The connection's filter runs first. A closure
/// taking `&IncomingCall` is a filter.
pub trait CallFilter: 'static {
    /// `Ok` lets the call through; `Err` fails it with that status.
    fn check(&self, call: &IncomingCall<'_>) -> Result<(), Status>;
}

impl<F: Fn(&IncomingCall<'_>) -> Result<(), Status> + 'static> CallFilter for F {
    fn check(&self, call: &IncomingCall<'_>) -> Result<(), Status> {
        self(call)
    }
}

/// A call whose head has arrived, as a [`CallFilter`] sees it.
#[derive(Debug, Clone)]
pub struct IncomingCall<'a> {
    pub(crate) head: &'a http::request::Parts,
    /// The request metadata, copied from the headers on first use.
    metadata: OnceCell<MetadataMap>,
}

impl<'a> IncomingCall<'a> {
    /// A call with this head: for tests, and for checking calls outside a
    /// server.
    pub fn new(head: &'a http::request::Parts) -> Self {
        IncomingCall {
            head,
            metadata: OnceCell::new(),
        }
    }

    fn info(&self) -> Option<&'a ConnectInfo> {
        self.head.extensions.get()
    }

    /// `/package.Service/Method`.
    pub fn path(&self) -> &'a str {
        self.head.uri.path()
    }

    /// The `:authority` (or `host`), if any.
    pub fn authority(&self) -> Option<&'a str> {
        self.head.uri.authority().map(|a| a.as_str()).or_else(|| {
            self.head
                .headers
                .get(http::header::HOST)
                .and_then(|h| h.to_str().ok())
        })
    }

    /// The request metadata, as the client sent it.
    ///
    /// The first call copies the request headers into a [`MetadataMap`],
    /// once per call; later calls reuse it. A filter that only reads
    /// [`path`](Self::path) or [`headers`](Self::headers) pays nothing for
    /// it: use [`headers`](Self::headers) to read the same entries without
    /// a copy.
    pub fn metadata(&self) -> &MetadataMap {
        self.metadata
            .get_or_init(|| MetadataMap::from_headers(self.head.headers.clone()))
    }

    /// The request headers: the metadata as raw HTTP headers.
    pub fn headers(&self) -> &'a http::HeaderMap {
        &self.head.headers
    }

    /// The server's address of the connection.
    pub fn local_addr(&self) -> Option<SocketAddr> {
        self.info().and_then(|i| i.local)
    }

    /// The client's address.
    pub fn remote_addr(&self) -> Option<SocketAddr> {
        self.info().and_then(|i| i.remote)
    }

    /// How the connection is secured.
    pub fn auth_info(&self) -> Option<crate::credentials::AuthInfo> {
        self.info().map(|i| i.auth)
    }

    /// The client's certificate chain, leaf first, over mutual TLS.
    #[cfg(feature = "tls")]
    pub fn peer_certs(
        &self,
    ) -> Option<std::sync::Arc<Vec<crate::transport::CertificateDer<'static>>>> {
        self.head
            .extensions
            .get::<crate::request::PeerCertificates>()
            .map(|c| c.0.clone())
    }
}

#[derive(Default)]
pub(crate) struct DrainInner {
    /// Once fired: how long the calls in flight get, if limited.
    fired: Cell<Option<Option<Duration>>>,
    wakers: RefCell<Vec<Waker>>,
}

/// Drains the connections admitted with it: each sends GOAWAY, lets its
/// calls finish (for at most the grace, when there is one), then closes.
/// Others are untouched. Per core, like the connections.
#[derive(Clone, Default)]
pub struct Drain(Rc<DrainInner>);

impl fmt::Debug for Drain {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Drain")
            .field("fired", &self.0.fired.get())
            .finish()
    }
}

impl Drain {
    /// A drain that hasn't fired.
    pub fn new() -> Self {
        Self::default()
    }

    /// Drains every connection admitted with it, now and any admitted
    /// later. Only the first call counts.
    pub fn fire(&self, grace: impl Into<Option<Duration>>) {
        let grace = grace.into();
        if self.0.fired.get().is_some() {
            return;
        }
        self.0.fired.set(Some(grace));
        let wakers = std::mem::take(&mut *self.0.wakers.borrow_mut());
        wakers.into_iter().for_each(Waker::wake);
    }

    /// Whether it has fired.
    pub fn is_fired(&self) -> bool {
        self.0.fired.get().is_some()
    }
}

impl DrainInner {
    /// Ready with the grace once fired.
    pub(crate) fn poll_fired(&self, cx: &mut Context<'_>) -> Poll<Option<Duration>> {
        if let Some(grace) = self.fired.get() {
            return Poll::Ready(grace);
        }
        let mut wakers = self.wakers.borrow_mut();
        if !wakers.iter().any(|w| w.will_wake(cx.waker())) {
            wakers.push(cx.waker().clone());
        }
        Poll::Pending
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::task::Wake;

    struct Count(AtomicUsize);

    impl Wake for Count {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[test]
    fn a_drain_wakes_its_connections_once_with_the_grace() {
        let drain = Drain::new();
        let count = Arc::new(Count(AtomicUsize::new(0)));
        let waker = Waker::from(count.clone());
        let mut cx = Context::from_waker(&waker);
        assert!(drain.0.poll_fired(&mut cx).is_pending());
        assert!(drain.0.poll_fired(&mut cx).is_pending());
        assert_eq!(drain.0.wakers.borrow().len(), 1, "one waker per task");
        drain.fire(Some(Duration::from_secs(3)));
        assert_eq!(count.0.load(Ordering::SeqCst), 1);
        assert!(drain.is_fired());
        drain.fire(None);
        assert_eq!(
            drain.0.poll_fired(&mut cx),
            Poll::Ready(Some(Duration::from_secs(3)))
        );
    }

    #[test]
    fn admissions() {
        assert!(Admission::refuse().refused);
        let a = Admission::serve().plaintext().drain_on(&Drain::new());
        assert!(!a.refused);
        assert!(matches!(a.tls, TlsChoice::Plaintext));
        assert!(a.drain.is_some());
        let call_filter: Rc<dyn CallFilter> = Rc::new(|_: &IncomingCall<'_>| Ok(()));
        assert!(Admission::serve().call_filter(call_filter).filter.is_some());
    }

    /// Admissions and drains print what they hold.
    #[test]
    fn admissions_and_drains_print_what_they_hold() {
        let drain = Drain::new();
        let printed = format!("{:?}", Admission::refuse().drain_on(&drain));
        assert!(printed.starts_with("Admission { refused: true, filter: false, drain: true"));
        drain.fire(Some(Duration::from_secs(2)));
        assert_eq!(format!("{drain:?}"), "Drain { fired: Some(Some(2s)) }");
    }

    /// A call reads its authority from `host` when the URI has none, and its
    /// addresses, security and client certificates from the connection.
    #[test]
    fn an_incoming_call_reads_the_connection() {
        let (mut head, ()) = http::Request::builder()
            .uri("/pkg.Svc/Call")
            .header("host", "by-host:1")
            .body(())
            .unwrap()
            .into_parts();
        let bare = IncomingCall::new(&head);
        assert_eq!(bare.authority(), Some("by-host:1"));
        assert_eq!(bare.local_addr(), None);
        assert_eq!(bare.auth_info(), None);
        #[cfg(feature = "tls")]
        assert!(bare.peer_certs().is_none());
        let local: SocketAddr = "127.0.0.1:50051".parse().unwrap();
        head.extensions.insert(ConnectInfo {
            local: Some(local),
            remote: None,
            auth: crate::credentials::AuthInfo::INSECURE,
        });
        #[cfg(feature = "tls")]
        {
            let cert = crate::transport::CertificateDer::from(vec![1, 2, 3]);
            let chain = std::sync::Arc::new(vec![cert]);
            head.extensions
                .insert(crate::request::PeerCertificates(chain));
        }
        let call = IncomingCall::new(&head);
        assert_eq!(call.local_addr(), Some(local));
        assert_eq!(
            call.auth_info(),
            Some(crate::credentials::AuthInfo::INSECURE)
        );
        #[cfg(feature = "tls")]
        assert_eq!(call.peer_certs().unwrap()[0].as_ref(), [1, 2, 3]);
    }
}
