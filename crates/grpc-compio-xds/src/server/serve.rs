//! The xDS-enabled server: a grpc-compio server whose connections are
//! served by the filter chains of a listener from the management server.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::fmt;
use std::future::{Future, poll_fn};
use std::net::SocketAddr;
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use grpc_compio::Code;
use grpc_compio::rt;
use grpc_compio::server::__internal::CallFilter;
use grpc_compio::server::__internal::{Admission, Drain};
use grpc_compio::server::{IncomingConnection, Listener, Router, Server};
use grpc_compio::transport::ServerTransportSecurity;

use super::chain::{FilterChainMatch, select};
use super::filter::{ChainFilter, Rds, RdsCell};
use super::listener::{FilterChain, ServerListener};
use super::state::{Action, Event, ServingState, ServingStatus};
use crate::certs::Providers;
use crate::client::{ResourceWatch, WatchUpdate, XdsClient};
use crate::resource::route::RouteConfiguration;

/// How long the connections of a replaced listener get to finish their
/// calls by default: ten minutes, as gRFC A36 says.
pub const DEFAULT_DRAIN_GRACE: Duration = Duration::from_secs(600);

/// Why an xDS server could not serve.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub enum XdsServerError {
    /// The bootstrap has no `server_listener_resource_name_template`.
    #[error("the bootstrap has no server_listener_resource_name_template")]
    NoListenerTemplate,
    /// The listener has no socket address (a Unix socket or in-process).
    #[error("an xDS server needs a TCP listener: {0}")]
    NotTcp(std::io::Error),
    /// Serving failed.
    #[error(transparent)]
    Transport(#[from] grpc_compio::transport::Error),
}

/// How a chain's connections are secured.
#[derive(Clone)]
enum ChainTls {
    /// The server's own TLS config, or plaintext: the fallback credentials.
    Fallback,
    Tls(ServerTransportSecurity),
    /// The chain's TLS could not be built: its connections are closed.
    Broken,
}

struct Chain {
    filter: Rc<dyn CallFilter>,
    tls: ChainTls,
}

/// The listener in use, ready for connections.
struct Active {
    matches: Vec<FilterChainMatch>,
    chains: Vec<Chain>,
    default: Option<Chain>,
    drain: Drain,
}

type StatusCallback = Box<dyn Fn(&str, &ServingStatus)>;

struct Inner {
    providers: Providers,
    xds_credentials: Cell<bool>,
    drain_grace: Cell<Option<Duration>>,
    on_status: RefCell<Option<StatusCallback>>,
    /// The listener in use; `None` while not serving.
    active: RefCell<Option<Rc<Active>>>,
    /// The RDS resources the chains read.
    rds: RefCell<HashMap<String, RdsCell>>,
}

/// An xDS-enabled server ([gRFC A36]): it serves its services with the
/// listener the management server has for its address, and not at all
/// without one.
///
/// ```no_run
/// # use grpc_compio::server::{Listener, ListenerOptions, Server};
/// # use grpc_compio_xds::client::XdsClient;
/// # use grpc_compio_xds::server::XdsServer;
/// # async fn run<S>(client: XdsClient, svc: S) -> Result<(), Box<dyn std::error::Error>>
/// # where S: grpc_compio::server::Service + grpc_compio::server::NamedService {
/// let xds = XdsServer::new(client).on_serving_status(|name, status| {
///     println!("{name}: {status:?}");
/// });
/// let mut server = xds.configure(Server::builder());
/// let router = server.add_service(svc);
/// let listener = Listener::bind("0.0.0.0:50051".parse()?, ListenerOptions::new()).await?;
/// xds.serve_with_listener(router, listener, std::future::pending()).await?;
/// # Ok(()) }
/// ```
///
/// - The listener resource's name is the bootstrap's
///   `server_listener_resource_name_template` with `%s` replaced by the
///   listening address (`0.0.0.0:50051`, `[::]:50051`).
/// - Until a listener for the address arrives (with the routes it names),
///   and whenever it is missing or for another address, the server is not
///   serving: it closes every new connection, and drains the open ones.
/// - Each connection is served by the filter chain that matches it best
///   (or the default chain), with that chain's TLS when
///   [`xds_credentials`](Self::xds_credentials) is on, and its routes and
///   RBAC filters checking each call. Calls that match no route, or a route
///   without a non-forwarding action, fail with `UNAVAILABLE`; calls RBAC
///   denies, with `PERMISSION_DENIED`.
/// - A new listener drains the connections of the old one, which get the
///   [`drain grace`](Self::drain_grace) to finish their calls; new routes
///   from RDS apply to open connections at once.
///
/// It runs on one slot, with that slot's [`XdsClient`].
///
/// [gRFC A36]: https://github.com/grpc/proposal/blob/master/A36-xds-for-servers.md
pub struct XdsServer {
    client: XdsClient,
    inner: Rc<Inner>,
}

impl fmt::Debug for XdsServer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("XdsServer")
            .field("serving", &self.inner.active.borrow().is_some())
            .finish_non_exhaustive()
    }
}

impl XdsServer {
    /// A server that takes its listeners from `client`.
    pub fn new(client: XdsClient) -> Self {
        let providers = Providers::new(client.bootstrap().clone());
        XdsServer {
            client,
            inner: Rc::new(Inner {
                providers,
                xds_credentials: Cell::new(false),
                drain_grace: Cell::new(Some(DEFAULT_DRAIN_GRACE)),
                on_status: RefCell::new(None),
                active: RefCell::new(None),
                rds: RefCell::default(),
            }),
        }
    }

    /// Calls `f` with the listener's name each time the server starts or
    /// stops serving. Without one, the changes are logged.
    pub fn on_serving_status(self, f: impl Fn(&str, &ServingStatus) + 'static) -> Self {
        *self.inner.on_status.borrow_mut() = Some(Box::new(f));
        self
    }

    /// How long the connections of a replaced or removed listener get to
    /// finish their calls; `None` for as long as they need. Default 10
    /// minutes.
    pub fn drain_grace(self, grace: impl Into<Option<Duration>>) -> Self {
        self.inner.drain_grace.set(grace.into());
        self
    }

    /// Secures each connection as its filter chain says (gRFC A29), with
    /// the bootstrap's certificate providers. Off by default: every
    /// connection then uses the server's own TLS config, or plaintext (the
    /// fallback credentials), which chains without TLS use either way.
    pub fn xds_credentials(self, on: bool) -> Self {
        self.inner.xds_credentials.set(on);
        self
    }

    /// `server`, with every connection decided by this xDS server. Add the
    /// services to it, then serve the router with
    /// [`serve_with_listener`](Self::serve_with_listener).
    pub fn configure(&self, server: Server) -> Server {
        let inner = self.inner.clone();
        server.connection_gate(move |conn: &IncomingConnection| admit(&inner, conn))
    }

    /// Serves `router` (from a server [`configure`](Self::configure)d by
    /// this one) on `listener` until `signal` completes, watching the
    /// listener resource of its address meanwhile.
    ///
    /// # Errors
    ///
    /// [`XdsServerError`] when the bootstrap has no listener template, the
    /// listener isn't TCP, or serving fails.
    pub async fn serve_with_listener(
        self,
        router: Router,
        listener: Listener,
        signal: impl Future<Output = ()>,
    ) -> Result<(), XdsServerError> {
        let template = self
            .client
            .bootstrap()
            .server_listener_resource_name_template
            .clone()
            .ok_or(XdsServerError::NoListenerTemplate)?;
        let local = listener.local_addr().map_err(XdsServerError::NotTcp)?;
        let name = listener_name(&template, local);
        let watching = rt::spawn(watch(self.client.clone(), self.inner.clone(), name, local));
        let served = router.listener(listener).serve_with_shutdown(signal).await;
        drop(watching);
        Ok(served?)
    }
}

/// The listener resource name for `local`: the template with every `%s`
/// replaced by `ip:port` (`[ip]:port` for IPv6), as gRFC A36 says.
pub(crate) fn listener_name(template: &str, local: SocketAddr) -> String {
    template.replace("%s", &local.to_string())
}

/// How the server takes a new connection.
fn admit(inner: &Inner, conn: &IncomingConnection) -> Admission {
    let Some(active) = inner.active.borrow().clone() else {
        return Admission::refuse();
    };
    let (Some(local), Some(remote)) = (conn.local_addr(), conn.remote_addr()) else {
        return Admission::refuse();
    };
    let chain = match select(&active.matches, local, remote) {
        Some(i) => &active.chains[i],
        None => match &active.default {
            Some(chain) => chain,
            None => return Admission::refuse(),
        },
    };
    let admission = match &chain.tls {
        ChainTls::Fallback => Admission::serve(),
        ChainTls::Tls(tls) => Admission::serve().tls(tls),
        ChainTls::Broken => return Admission::refuse(),
    };
    admission
        .call_filter(chain.filter.clone())
        .drain_on(&active.drain)
}

impl Inner {
    fn rds_cell(&self, name: &str) -> RdsCell {
        self.rds
            .borrow_mut()
            .entry(name.to_owned())
            .or_default()
            .clone()
    }

    fn chain(&self, chain: &FilterChain) -> Chain {
        let filter: Rc<dyn CallFilter> =
            Rc::new(ChainFilter::new(&chain.http, |name| self.rds_cell(name)));
        let tls = match (&chain.tls, self.xds_credentials.get()) {
            (Some(tls), true) => match self.providers.server_tls(tls) {
                Ok(tls) => ChainTls::Tls(tls),
                Err(error) => {
                    tracing::warn!(chain = %chain.name, %error, "cannot build the chain's TLS");
                    ChainTls::Broken
                }
            },
            _ => ChainTls::Fallback,
        };
        Chain { filter, tls }
    }

    /// Serves with `listener` (or nothing), draining the connections of the
    /// one before.
    fn publish(&self, listener: Option<&ServerListener>) {
        let next = listener.map(|l| {
            Rc::new(Active {
                matches: l.filter_chains.iter().map(|c| c.matcher.clone()).collect(),
                chains: l.filter_chains.iter().map(|c| self.chain(c)).collect(),
                default: l.default_filter_chain.as_ref().map(|c| self.chain(c)),
                drain: Drain::new(),
            })
        });
        let old = std::mem::replace(&mut *self.active.borrow_mut(), next);
        if let Some(old) = old {
            old.drain.fire(self.drain_grace.get());
        }
    }

    fn status(&self, name: &str, status: &ServingStatus) {
        match &*self.on_status.borrow() {
            Some(f) => f(name, status),
            None => match status {
                ServingStatus::Serving => tracing::info!(listener = name, "xDS server serving"),
                ServingStatus::NotServing(why) => {
                    tracing::warn!(listener = name, reason = %why, "xDS server not serving");
                }
            },
        }
    }
}

/// Watches the listener `name` and the routes it names, and keeps the
/// server's state up to date, until dropped.
async fn watch(client: XdsClient, inner: Rc<Inner>, name: String, local: SocketAddr) {
    let mut state = ServingState::new(local);
    let mut listener: ResourceWatch<ServerListener> = client.watch(&name);
    let mut routes: HashMap<String, ResourceWatch<RouteConfiguration>> = HashMap::new();
    let mut actions = Vec::new();
    // Start not serving, said once.
    inner.status(&name, &ServingStatus::NotServing("no listener yet".into()));
    let mut events = Vec::new();
    loop {
        poll_fn(|cx| {
            while let Poll::Ready(Some(update)) = listener.poll_update(cx) {
                events.push(match update {
                    WatchUpdate::Resource(l) => Event::Listener(l),
                    WatchUpdate::Error(e) if e.code() == Code::NotFound => {
                        Event::ListenerGone("the listener does not exist".into())
                    }
                    WatchUpdate::Error(e) => Event::ListenerGone(e.message().to_owned()),
                    // A listener in use stays in use (gRFC A88).
                    WatchUpdate::AmbientError(e) => Event::ListenerError(e.message().to_owned()),
                });
            }
            for (rds_name, watch) in routes.iter_mut() {
                while let Poll::Ready(Some(update)) = watch.poll_update(cx) {
                    let rds = match update {
                        WatchUpdate::Resource(rc) => Some(Rds::Ready(rc)),
                        WatchUpdate::Error(e) if e.code() == Code::NotFound => {
                            Some(Rds::Unavailable("it does not exist".into()))
                        }
                        WatchUpdate::Error(e) => Some(Rds::Unavailable(e.message().into())),
                        // An ambient error keeps the routes received earlier
                        // (gRFC A88).
                        _ => None,
                    };
                    if let Some(rds) = rds {
                        *inner.rds_cell(rds_name).borrow_mut() = rds;
                    }
                    events.push(Event::RdsAnswered(rds_name.clone()));
                }
            }
            if events.is_empty() {
                Poll::Pending
            } else {
                Poll::Ready(())
            }
        })
        .await;
        for event in events.drain(..) {
            state.handle(event, &mut actions);
        }
        for action in actions.drain(..) {
            match action {
                Action::Status(status) => inner.status(&name, &status),
                Action::WatchRds(rds_name) => {
                    inner.rds_cell(&rds_name);
                    routes.insert(rds_name.clone(), client.watch(&rds_name));
                }
                Action::UnwatchRds(rds_name) => {
                    routes.remove(&rds_name);
                    inner.rds.borrow_mut().remove(&rds_name);
                }
                Action::Publish(listener) => inner.publish(listener.as_deref()),
            }
        }
    }
}

#[cfg(test)]
mod tests;
