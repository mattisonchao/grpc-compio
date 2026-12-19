//! The client side of gRPC: channels to servers, and the helper generated
//! clients call.
//!
//! A [`Channel`] holds one HTTP/2 connection to one server, dialed when the
//! first call needs it and again after it ends, or, when balanced, a
//! connection to each of several servers. It belongs to the core that made it
//! (it is `!Send`); make one per core to call from several cores.

// HTTP/3 discovery through alt-svc; sans-IO, so tested on every runtime.
#[cfg_attr(not(all(feature = "http3", not(grpc_compio_sim))), allow(dead_code))]
mod alt_svc;
#[allow(dead_code)] // Drives calls once retries are wired into them.
mod attempts;
mod balance;
mod call;
mod channel;
mod config_selector;
mod connectivity;
mod core_aware;
mod core_map;
mod dial;
mod endpoint;
mod grpc;
mod health_check;
mod http2;
#[cfg(all(feature = "http3", not(grpc_compio_sim)))]
mod http3;
mod idle;
mod owner;
#[allow(dead_code)] // Used by calls once retries are wired in.
mod replay;
mod resolver;
pub mod service_config;
mod subchannel;
mod transport;

use std::fmt;
use std::future::Future;
use std::rc::Rc;

pub use self::balance::{Backend, PickInfo, Picker, Policy};
pub use self::call::ClientStream;
pub(crate) use self::call::ResponseSource;
use self::channel::ChannelShared;
pub use self::config_selector::{
    CallConfig, CallFilter, ClientCallFilter, ConfigSelector, FilterRequest, FilterStart,
    PickAttributes,
};
pub use self::connectivity::ConnectivityState;
pub use self::core_aware::CoreAwareChannel;
pub use self::endpoint::Endpoint;
pub use self::grpc::Grpc;
pub use self::resolver::{DnsResolver, ManualResolver, Resolver, StaticResolver};
use crate::{Request, Status};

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
    shared: Rc<ChannelShared>,
    /// The call credentials every call carries, if any.
    credentials: Option<Rc<crate::credentials::Binding>>,
}

impl fmt::Debug for Channel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.shared, f)
    }
}

impl Channel {
    /// A channel to one endpoint: pick-first over that one address.
    pub(crate) fn new(endpoint: Endpoint) -> Self {
        Channel {
            credentials: endpoint.call_credentials_binding(),
            shared: ChannelShared::from_list(vec![endpoint], Policy::PickFirst),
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
        let endpoints: Vec<Endpoint> = endpoints.into_iter().collect();
        Channel {
            credentials: endpoints
                .first()
                .and_then(Endpoint::call_credentials_binding),
            shared: ChannelShared::from_list(endpoints, Policy::RoundRobin),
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
            credentials: template.call_credentials_binding(),
            shared: ChannelShared::from_resolver(template, resolver, policy),
        }
    }

    /// A channel to `endpoint` that connects when the first call needs it.
    pub fn from_endpoint(endpoint: Endpoint) -> Self {
        Self::new(endpoint)
    }

    /// Connects now if not connected yet. A balanced channel waits until a
    /// connection is ready, and fails while every address fails.
    pub async fn ready(&self) -> Result<(), Status> {
        self.shared.ready().await
    }

    /// Whether the connection (or one of a balanced channel's) is up right
    /// now.
    pub fn is_connected(&self) -> bool {
        self.shared.is_connected()
    }

    /// The channel's connectivity state now, as gRPC's `GetState`. With
    /// `try_to_connect`, an idle channel starts connecting (and resolving,
    /// if it has a resolver), as a call would make it.
    ///
    /// It reads the state the channel last published and never waits.
    ///
    /// ```
    /// # use grpc_compio::client::{Channel, ConnectivityState, Endpoint};
    /// let channel = Channel::from_endpoint(Endpoint::from_static("http://[::1]:50051"));
    /// assert_eq!(channel.state(false), ConnectivityState::Idle);
    /// ```
    pub fn state(&self, try_to_connect: bool) -> ConnectivityState {
        self.shared.state(try_to_connect)
    }

    /// Configures every new call on this channel (and its clones) with
    /// `selector`, in place of the service config from
    /// [`Endpoint::service_config`]. Calls already started keep their
    /// config. The service config's retry throttling still applies.
    ///
    /// ```
    /// use grpc_compio::Status;
    /// use grpc_compio::client::{CallConfig, Channel, ConfigSelector, Endpoint};
    /// use grpc_compio::metadata::MetadataMap;
    ///
    /// struct DenyAdmin;
    ///
    /// impl ConfigSelector for DenyAdmin {
    ///     fn select(&self, path: &str, _md: &MetadataMap) -> Result<CallConfig, Status> {
    ///         if path.starts_with("/admin.") {
    ///             return Err(Status::permission_denied("no admin calls here"));
    ///         }
    ///         Ok(CallConfig::default())
    ///     }
    /// }
    ///
    /// let channel = Channel::from_endpoint(Endpoint::from_static("http://[::1]:50051"));
    /// channel.set_config_selector(DenyAdmin);
    /// ```
    pub fn set_config_selector(&self, selector: impl ConfigSelector) {
        self.shared.set_config_selector(Rc::new(selector));
    }

    /// Waits until the channel's state is no longer `from`, and returns the
    /// new one, as gRPC's `WaitForStateChange`. Returns at once when the
    /// state already differs. It doesn't make the channel connect: ask
    /// with [`state(true)`](Self::state) first. To give up after a while,
    /// race it against a timer.
    pub async fn wait_for_state_change(&self, from: ConnectivityState) -> ConnectivityState {
        self.shared.wait_for_state_change(from).await
    }

    /// Closes the connection, or every connection of a balanced channel.
    /// Calls on them fail with `Cancelled`; the next call dials again.
    pub fn close(&self) {
        self.shared.close();
    }
}

impl GrpcService for Channel {
    async fn call(
        &self,
        path: &str,
        mut request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        if let Some(credentials) = &self.credentials {
            credentials.apply(path, request.metadata_mut()).await?;
        }
        self.shared.call(path, request, max_response_size).await
    }
}
