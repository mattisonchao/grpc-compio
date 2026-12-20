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
mod attempts;
mod balance;
mod call;
mod channel;
mod config_selector;
mod connector;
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
pub mod lb;
mod owner;
mod proxy;
mod registry;
mod replay;
pub mod resolver;
pub mod service_config;
mod subchannel;
mod tap;
mod transport;

use std::fmt;
use std::future::Future;
use std::rc::Rc;

pub(crate) use self::call::ResponseSource;
pub use self::call::{CallEvent, ClientStream, RetryStats};
use self::channel::ChannelShared;
pub use self::config_selector::{
    CallConfig, ConfigSelector, FilterRequest, FilterStart, RouteFilter, RouteFilterCall,
};
pub use self::connector::{Connector, DialTarget, TcpConnector};
pub use self::core_aware::CoreAwareChannel;
pub use self::endpoint::Endpoint;
pub use self::grpc::Grpc;
use self::lb::Policy;
pub use self::proxy::{Proxy, ProxyError};
use self::resolver::{NameResolver, Resolution, ResolverRegistry};
pub use self::tap::CallTap;
use crate::ConnectivityState;
use crate::service::{CallTarget, ClientLayers, ClientNext};
use crate::{Request, Status};

/// Something calls can be made on: a [`Channel`], or a channel wrapped by
/// an interceptor.
pub trait GrpcService: Clone + 'static {
    /// Opens a call to `path` (`/package.Service/Method`) with the metadata
    /// and options of `request`. Responses larger than `max_response_size`
    /// fail the call.
    ///
    /// A call made through [`Grpc`] (as generated clients make them) carries
    /// its kind in `request.extensions()` as a
    /// [`CallType`](crate::service::CallType): a wrapper recording metrics
    /// can label calls with it.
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
    /// The layers every call goes through, outermost first.
    layers: ClientLayers,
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
            layers: ClientLayers::default(),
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
            layers: ClientLayers::default(),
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
    /// # use grpc_compio::client::{Channel, Endpoint};
    /// # use grpc_compio::client::lb::Policy;
    /// # use grpc_compio::client::resolver::DnsResolver;
    /// let channel = Channel::balance_with(
    ///     Endpoint::from_static("http://my-service.default.svc:50051"),
    ///     DnsResolver::new("my-service.default.svc", 50051),
    ///     Policy::RoundRobin,
    /// );
    /// ```
    pub fn balance_with(template: Endpoint, resolver: impl NameResolver, policy: Policy) -> Self {
        Self::balanced(template, resolver).policy(policy).build()
    }

    /// Starts a balanced channel to the endpoints `resolver` finds, dialed
    /// with the settings of `template`: set its policy and the registry
    /// its resolver's service configs find policies in, then
    /// [`build`](Balanced::build) it.
    ///
    /// ```
    /// # use grpc_compio::client::{Channel, Endpoint};
    /// # use grpc_compio::client::lb::Policy;
    /// # use grpc_compio::client::resolver::StaticResolver;
    /// # use grpc_compio::client::lb::Registry;
    /// let registry = Registry::default(); // and register more policies
    /// let policy = Policy::from_json_with(&registry, r#"[{"round_robin": {}}]"#).unwrap();
    /// let channel = Channel::balanced(
    ///     Endpoint::from_static("http://backends:50051"),
    ///     StaticResolver::new(["10.0.0.1:50051".parse().unwrap()]),
    /// )
    /// .policy(policy)
    /// .registry(registry)
    /// .build();
    /// ```
    pub fn balanced(template: Endpoint, resolver: impl NameResolver) -> Balanced {
        let credentials = template.call_credentials_binding();
        Balanced {
            credentials,
            make: Box::new(move |policy, registry| {
                ChannelShared::from_resolver(template, resolver, policy, registry)
            }),
            policy: Policy::default(),
            registry: None,
        }
    }

    /// A channel to `endpoint` that connects when the first call needs it.
    pub fn from_endpoint(endpoint: Endpoint) -> Self {
        Self::new(endpoint)
    }

    /// A channel to a gRPC target, such as `dns:///my-service:50051`,
    /// `ipv4:10.0.0.1:50051,10.0.0.2:50051` or `unix:/run/app.sock`,
    /// resolved by the standard [`ResolverRegistry`]. A target with no
    /// scheme is a DNS name: `localhost:50051`.
    ///
    /// The channel uses pick_first over the addresses, like gRPC; use
    /// [`from_target_with`](Self::from_target_with) for other settings.
    ///
    /// ```
    /// # use grpc_compio::client::Channel;
    /// let channel = Channel::from_target("dns:///localhost:50051")?;
    /// # Ok::<(), grpc_compio::transport::Error>(())
    /// ```
    pub fn from_target(target: &str) -> Result<Self, crate::transport::Error> {
        Self::from_target_with(target, &ResolverRegistry::new(), Policy::default(), |e| e)
    }

    /// A channel to `target`, resolved by `registry` and balanced by
    /// `policy`. `configure` sets up the endpoint every connection is made
    /// with (timeouts, TLS, service config, ...); its authority is the
    /// target's first address.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use grpc_compio::client::Channel;
    /// # use grpc_compio::client::lb::Policy;
    /// # use grpc_compio::client::resolver::ResolverRegistry;
    /// let channel = Channel::from_target_with(
    ///     "ipv4:10.0.0.1:50051,10.0.0.2:50051",
    ///     &ResolverRegistry::new(),
    ///     Policy::RoundRobin,
    ///     |endpoint| endpoint.connect_timeout(Duration::from_secs(5)),
    /// )?;
    /// # Ok::<(), grpc_compio::transport::Error>(())
    /// ```
    pub fn from_target_with(
        target: &str,
        registry: &ResolverRegistry,
        policy: Policy,
        configure: impl FnOnce(Endpoint) -> Endpoint,
    ) -> Result<Self, crate::transport::Error> {
        let (target, resolution) = registry.build(target)?;
        Ok(match resolution {
            Resolution::Unix(path) => Self::from_endpoint(configure(
                Endpoint::from_shared(path)?.metrics_target(target.to_string()),
            )),
            Resolution::Resolver(resolver) => {
                let template =
                    Endpoint::from_shared(format!("http://{}", registry::authority_of(&target)))
                        .or_else(|_| Endpoint::from_shared("http://localhost"))?
                        .metrics_target(target.to_string());
                Self::balance_with(configure(template), resolver, policy)
            }
        })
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
    /// # use grpc_compio::client::{Channel, Endpoint};
    /// # use grpc_compio::ConnectivityState;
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

    /// Shuts the channel (and its clones) down for good, as gRPC's
    /// `Close`. Calls in flight or waiting for a connection, and every
    /// later call, end with `Cancelled`; each open stream is reset, the
    /// connections close with GOAWAY, the resolver stops, and the state is
    /// [`Shutdown`](ConnectivityState::Shutdown) from then on.
    ///
    /// ```
    /// # use grpc_compio::client::{Channel, Endpoint};
    /// # use grpc_compio::ConnectivityState;
    /// let channel = Channel::from_endpoint(Endpoint::from_static("http://[::1]:50051"));
    /// channel.shutdown();
    /// assert_eq!(channel.state(true), ConnectivityState::Shutdown);
    /// ```
    pub fn shutdown(&self) {
        self.shared.shutdown();
    }
}

/// Fails a method path that names no method: one without its leading `/`
/// (`"a.B/C"`), or one a request can't carry. A server would answer it
/// `UNIMPLEMENTED` (as grpc-go's and gRPC C++'s do), so the call fails so
/// at once, without connecting: never `UNAVAILABLE`, which would have the
/// caller retry a call that can't work.
fn check_method_path(path: &str) -> Result<(), Status> {
    let valid = path.starts_with('/') && http::uri::PathAndQuery::try_from(path).is_ok();
    if valid {
        Ok(())
    } else {
        Err(Status::unimplemented(format!(
            "malformed method name: {path:?}"
        )))
    }
}

impl Channel {
    /// This channel, with every call going through `layer`, after the
    /// layers added before it: the first added is the outermost. See
    /// [`ClientLayer`].
    ///
    /// The channel it gives shares this one's connections, credentials and
    /// balancing; calls made on this one don't go through `layer`. It is
    /// still a `Channel`, so a generated client's type doesn't change.
    ///
    /// ```
    /// use std::time::Instant;
    /// use grpc_compio::client::{ClientStream, Endpoint};
    /// use grpc_compio::service::{CallHook, ClientLayer, ClientNext};
    /// use grpc_compio::{Request, Status};
    ///
    /// /// Logs how long each call took, and how it ended.
    /// struct Timing;
    ///
    /// struct Ended(String, Instant);
    ///
    /// impl CallHook for Ended {
    ///     fn on_end(&self, status: &mut Status) {
    ///         println!("{}: {:?} in {:?}", self.0, status.code(), self.1.elapsed());
    ///     }
    /// }
    ///
    /// impl ClientLayer for Timing {
    ///     async fn call(
    ///         &self,
    ///         path: &str,
    ///         request: Request<()>,
    ///         next: ClientNext<'_>,
    ///     ) -> Result<ClientStream, Status> {
    ///         let start = Instant::now();
    ///         let stream = next.run(path, request).await?;
    ///         stream.hook(Ended(path.to_owned(), start));
    ///         Ok(stream)
    ///     }
    /// }
    ///
    /// let channel = Endpoint::from_static("http://[::1]:50051").connect_lazy().layer(Timing);
    /// ```
    ///
    /// [`ClientLayer`]: crate::service::ClientLayer
    pub fn layer(mut self, layer: impl crate::service::ClientLayer) -> Self {
        self.layers.push(layer);
        self
    }

    /// Opens a call past the layers.
    async fn open(
        &self,
        path: &str,
        mut request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        check_method_path(path)?;
        if let Some(credentials) = &self.credentials {
            credentials.apply(path, request.metadata_mut()).await?;
        }
        self.shared.call(path, request, max_response_size).await
    }
}

impl CallTarget for Channel {
    fn open<'a>(
        &'a self,
        path: &'a str,
        request: Request<()>,
        max_response_size: usize,
    ) -> std::pin::Pin<Box<dyn Future<Output = Result<ClientStream, Status>> + 'a>> {
        Box::pin(Channel::open(self, path, request, max_response_size))
    }
}

impl GrpcService for Channel {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        match self.layers.get() {
            None => self.open(path, request, max_response_size).await,
            Some(layers) => {
                ClientNext::new(layers, self, max_response_size)
                    .run(path, request)
                    .await
            }
        }
    }
}

/// A balanced channel being set up: see [`Channel::balanced`].
#[must_use = "a channel is made by `build`"]
pub struct Balanced {
    credentials: Option<Rc<crate::credentials::Binding>>,
    make: Box<dyn FnOnce(Policy, Rc<lb::Registry>) -> Rc<ChannelShared>>,
    policy: Policy,
    registry: Option<lb::Registry>,
}

impl Balanced {
    /// The channel's policy: what it uses unless its resolver's service
    /// config names another. [`Policy::PickFirst`] by default.
    pub fn policy(mut self, policy: Policy) -> Self {
        self.policy = policy;
        self
    }

    /// Where the policies of service configs from the resolver are found,
    /// with any a crate registered. [`lb::Registry::default`] by default.
    pub fn registry(mut self, registry: lb::Registry) -> Self {
        self.registry = Some(registry);
        self
    }

    /// The channel. Nothing happens until its first call.
    pub fn build(self) -> Channel {
        let registry = Rc::new(self.registry.unwrap_or_default());
        Channel {
            shared: (self.make)(self.policy, registry),
            credentials: self.credentials,
            layers: ClientLayers::default(),
        }
    }
}

impl fmt::Debug for Balanced {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Balanced")
            .field("policy", &self.policy)
            .field("registry", &self.registry)
            .finish_non_exhaustive()
    }
}
