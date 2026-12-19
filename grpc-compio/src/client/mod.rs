//! The client side of gRPC: channels to servers, and the helper generated
//! clients call.
//!
//! A [`Channel`] holds one HTTP/2 connection to one server, dialed when the
//! first call needs it and again after it ends. It belongs to the core that
//! made it (it is `!Send`); make one per core to call from several cores.

mod balance;
mod connection;
mod endpoint;
mod grpc;
mod resolver;
mod stream;

use std::fmt;
use std::future::Future;
use std::rc::Rc;
use std::time::Instant;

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

/// A connection to one server, shared by every call made through it.
///
/// Cheap to clone (an `Rc`), and `!Send`: it belongs to the core that made
/// it.
#[derive(Clone)]
pub struct Channel {
    connection: Rc<Connection>,
}

impl fmt::Debug for Channel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Channel")
            .field("uri", self.connection.endpoint().uri())
            .field("ready", &self.connection.is_ready())
            .finish()
    }
}

impl Channel {
    pub(crate) fn new(endpoint: Endpoint) -> Self {
        Channel {
            connection: Connection::new(endpoint),
        }
    }

    /// A channel to `endpoint` that connects when the first call needs it.
    pub fn from_endpoint(endpoint: Endpoint) -> Self {
        Self::new(endpoint)
    }

    /// Connects now if not connected yet.
    pub async fn ready(&self) -> Result<(), Status> {
        self.connection.open_transport().await.map(drop)
    }

    /// Whether the connection is up right now.
    pub fn is_connected(&self) -> bool {
        self.connection.is_ready()
    }

    /// Closes the connection. Calls on it fail with `Cancelled`; the next
    /// call dials again.
    pub fn close(&self) {
        self.connection.close();
    }
}

impl GrpcService for Channel {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let wait_for_ready = request.wait_for_ready();
        let (metadata, _extensions, ()) = request.into_parts();
        let deadline = deadline_of(&metadata, self.connection.endpoint().timeout_value());
        let headers = metadata.into_sanitized_headers();
        self.connection
            .open(path, headers, deadline, wait_for_ready, max_response_size)
            .await
    }
}

/// The call's deadline: from `grpc-timeout` in its metadata (written by
/// `Request::set_timeout`), or the endpoint's default, whichever is sooner.
fn deadline_of(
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
