//! The client side of gRPC: channels to servers, and the helper generated
//! clients call.
//!
//! A [`Channel`] holds one HTTP/2 connection to one server, dialed when the
//! first call needs it and again after it ends, or, when balanced, a
//! connection to each of several servers. It belongs to the core that made it
//! (it is `!Send`); make one per core to call from several cores.

mod balance;
mod connection;
mod endpoint;
mod grpc;
mod http2;
#[cfg(all(feature = "http3", not(grpc_compio_sim)))]
mod http3;
mod owner;
mod resolver;
pub mod service_config;
mod stream;
mod transport;

use std::fmt;
use std::future::Future;
use std::rc::Rc;
use std::time::Instant;

use self::balance::Balancer;
pub use self::balance::{Backend, PickInfo, Picker, Policy};
use self::connection::Connection;
pub use self::endpoint::Endpoint;
pub use self::grpc::Grpc;
pub use self::resolver::{DnsResolver, Resolver, StaticResolver};
pub use self::stream::ClientStream;
pub(crate) use self::stream::ResponseSource;
use crate::{Request, Status, rt};

/// Something calls can be made on: a [`Channel`], or a channel wrapped by
/// an interceptor.
pub trait GrpcService: Clone + 'static {
    /// Opens a call to `path` (`/package.Service/Method`) with the metadata
    /// and options of `request`. Responses larger than `max_response_size`
    /// fail the call.
    fn call(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> impl Future<Output = Result<ClientStream, Status>>;
}

/// A connection to one server, shared by every call made through it; or,
/// when balanced, connections to several servers that calls are spread
/// across.
///
/// Cheap to clone (an `Rc`), and `!Send`: it belongs to the core that made
/// it. A balanced channel on each core resolves, connects and balances on
/// its own, with no locks on the call path.
#[derive(Clone)]
pub struct Channel {
    inner: Inner,
}

#[derive(Clone)]
enum Inner {
    Single(Rc<Connection>),
    Balanced(Rc<Balancer>),
}

impl fmt::Debug for Channel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.inner {
            Inner::Single(connection) => f
                .debug_struct("Channel")
                .field("uri", connection.endpoint().uri())
                .field("ready", &connection.is_ready())
                .finish(),
            Inner::Balanced(balancer) => f.debug_tuple("Channel").field(balancer).finish(),
        }
    }
}

impl Channel {
    pub(crate) fn new(endpoint: Endpoint) -> Self {
        Channel {
            inner: Inner::Single(Connection::new(endpoint)),
        }
    }

    /// A channel that spreads calls across `endpoints` with
    /// [`Policy::RoundRobin`], as tonic's: a connection to each, and calls
    /// take the ready ones in turn. The default deadline
    /// ([`Endpoint::timeout`]) of the first endpoint applies to every call.
    ///
    /// ```
    /// # use grpc_compio::client::{Channel, Endpoint};
    /// let channel = Channel::balance_list([
    ///     Endpoint::from_static("http://10.0.0.1:50051"),
    ///     Endpoint::from_static("http://10.0.0.2:50051"),
    /// ]);
    /// ```
    pub fn balance_list(endpoints: impl IntoIterator<Item = Endpoint>) -> Self {
        Channel {
            inner: Inner::Balanced(Balancer::from_list(
                endpoints.into_iter().collect(),
                Policy::RoundRobin,
            )),
        }
    }

    /// A channel to the servers `resolver` finds, balanced by `policy`.
    /// Connections to them use the settings of `template`, and its host as
    /// their authority.
    ///
    /// Nothing happens until the first call: then the resolver starts, on
    /// its own task, and the policy connects to the addresses it finds and
    /// follows their changes.
    ///
    /// ```
    /// # use grpc_compio::client::{Channel, DnsResolver, Endpoint, Policy};
    /// let channel = Channel::balance_with(
    ///     Endpoint::from_static("http://my-service.default.svc:50051"),
    ///     DnsResolver::new("my-service.default.svc", 50051),
    ///     Policy::RoundRobin,
    /// );
    /// ```
    pub fn balance_with(template: Endpoint, resolver: impl Resolver, policy: Policy) -> Self {
        Channel {
            inner: Inner::Balanced(Balancer::from_resolver(template, resolver, policy)),
        }
    }

    /// A channel to `endpoint` that connects when the first call needs it.
    pub fn from_endpoint(endpoint: Endpoint) -> Self {
        Self::new(endpoint)
    }

    /// Connects now if not connected yet. A balanced channel waits until a
    /// connection is ready, and fails while every address fails.
    pub async fn ready(&self) -> Result<(), Status> {
        match &self.inner {
            Inner::Single(connection) => connection.open_transport().await.map(drop),
            Inner::Balanced(balancer) => balancer.ready().await,
        }
    }

    /// Whether the connection (or one of a balanced channel's) is up right
    /// now.
    pub fn is_connected(&self) -> bool {
        match &self.inner {
            Inner::Single(connection) => connection.is_ready(),
            Inner::Balanced(balancer) => balancer.is_connected(),
        }
    }

    /// Closes the connection, or every connection of a balanced channel.
    /// Calls on them fail with `Cancelled`; the next call dials again.
    pub fn close(&self) {
        match &self.inner {
            Inner::Single(connection) => connection.close(),
            Inner::Balanced(balancer) => balancer.close(),
        }
    }
}

impl GrpcService for Channel {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let connection = match &self.inner {
            Inner::Single(connection) => connection,
            Inner::Balanced(balancer) => {
                return balancer.call(path, request, max_response_size).await;
            }
        };
        let wait_for_ready = request.wait_for_ready();
        let (metadata, _extensions, ()) = request.into_parts();
        let deadline = deadline_of(&metadata, connection.endpoint().timeout_value());
        let headers = metadata.into_sanitized_headers();
        connection
            .open(path, headers, deadline, wait_for_ready, max_response_size)
            .await
    }
}

/// The call's deadline: from `grpc-timeout` in its metadata (written by
/// `Request::set_timeout`), or the endpoint's default, whichever is sooner.
pub(crate) fn deadline_of(
    metadata: &crate::metadata::MetadataMap,
    default: Option<std::time::Duration>,
) -> Option<Instant> {
    let requested = metadata
        .get("grpc-timeout")
        .and_then(|v| crate::timeout::decode_timeout(v.as_encoded_bytes()));
    let timeout = match (requested, default) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    };
    timeout.map(|t| rt::now() + t)
}
