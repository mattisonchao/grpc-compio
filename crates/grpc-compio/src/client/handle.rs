use std::fmt;
use std::future::Future;
use std::rc::Rc;

use super::call::ClientStream;
use super::channel::{ChannelShared, HandBack, Unsent};
use super::config_selector::ConfigSelector;
use super::endpoint::Endpoint;
use super::lb::Policy;
use super::observe::ClientObservers;
use super::resolver::{NameResolver, Resolution, ResolverRegistry};
use super::{BalanceSender, Balanced, GrpcService, registry};
use crate::ConnectivityState;
use crate::service::{CallTarget, ClientLayers, ClientNext};
use crate::{Request, Status};

/// A connection to one server, shared by every call made through it; or,
/// when balanced, connections to several servers that calls are spread
/// across.
///
/// Cheap to clone (an `Rc`), and `!Send`: it belongs to the slot that made
/// it. A balanced channel on each slot resolves, connects and balances on
/// its own, with no locks on the call path.
#[derive(Clone)]
pub struct Channel {
    pub(super) shared: Rc<ChannelShared>,
    /// The call credentials every call carries, and what calls with their
    /// own need to apply them. `None` only for a channel with no endpoint.
    pub(super) credentials: Option<Rc<crate::credentials::Binding>>,
    /// The layers every call goes through, outermost first.
    pub(super) layers: ClientLayers,
    /// The observers that see every call.
    pub(super) observers: ClientObservers,
}

impl fmt::Debug for Channel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&self.shared, f)
    }
}

impl Channel {
    /// An [`Endpoint`] from a static string, as tonic's
    /// `Channel::from_static(url).connect().await`: the same as
    /// [`Endpoint::from_static`].
    ///
    /// # Panics
    ///
    /// If the string isn't a valid endpoint URI.
    pub fn from_static(s: &'static str) -> Endpoint {
        Endpoint::from_static(s)
    }

    /// An [`Endpoint`] from a string, as tonic's: the same as
    /// [`Endpoint::from_shared`].
    pub fn from_shared(s: impl Into<bytes::Bytes>) -> Result<Endpoint, crate::transport::Error> {
        Endpoint::from_shared(s)
    }

    /// An [`Endpoint`] for `uri`, as tonic's `Channel::builder`; an error,
    /// where tonic accepts any URI, if `uri` has no host or an unsupported
    /// scheme.
    pub fn builder(uri: http::Uri) -> Result<Endpoint, crate::transport::Error> {
        Endpoint::try_from(uri)
    }

    /// A channel to one endpoint: pick-first over that one address.
    pub(crate) fn new(endpoint: Endpoint) -> Self {
        Channel {
            credentials: Some(endpoint.call_credentials_binding()),
            observers: ClientObservers::from_endpoint(endpoint.observers_value()),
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
            credentials: endpoints.first().map(Endpoint::call_credentials_binding),
            observers: endpoints
                .first()
                .map(|first| ClientObservers::from_endpoint(first.observers_value()))
                .unwrap_or_default(),
            shared: ChannelShared::from_list(endpoints, Policy::RoundRobin),
            layers: ClientLayers::default(),
        }
    }

    /// A balanced channel whose endpoints are inserted and removed through
    /// the returned sender, as tonic's: [`Change::Insert`](super::Change::Insert) adds an endpoint
    /// under a key (replacing the key's endpoint), [`Change::Remove`](super::Change::Remove) takes
    /// it out, and calls spread across the ready ones with
    /// [`Policy::RoundRobin`]. Calls made before the first change wait for
    /// it, or fail at their deadline.
    ///
    /// Each endpoint is dialed with its own settings (URI, TLS, timeouts
    /// of its connection). Settings that apply to the whole channel aren't
    /// taken from any of them, as there is none when the channel is made:
    /// no default deadline ([`Endpoint::timeout`]), call credentials,
    /// observers, call limits or service config. Use
    /// [`balance_with`](Self::balance_with) and a resolver for those.
    ///
    /// `capacity` is tonic's buffer size, kept for its signature: changes
    /// apply at once, so sending never waits and `capacity` is not used.
    ///
    /// ```
    /// # use grpc_compio::client::{Change, Channel, Endpoint};
    /// let (channel, endpoints) = Channel::balance_channel::<&str>(16);
    /// endpoints
    ///     .try_send(Change::Insert("a", Endpoint::from_static("http://10.0.0.1:50051")))
    ///     .expect("the channel is alive");
    /// endpoints.try_send(Change::Remove("a")).expect("the channel is alive");
    /// # drop(channel);
    /// ```
    pub fn balance_channel<K: PartialEq + 'static>(capacity: usize) -> (Self, BalanceSender<K>) {
        let _ = capacity;
        let (sender, resolver) = super::balance_channel::pair();
        let channel = Channel {
            credentials: None,
            observers: ClientObservers::default(),
            shared: ChannelShared::from_given(resolver),
            layers: ClientLayers::default(),
        };
        (channel, sender)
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
    /// # use grpc_compio::client::__internal::Registry;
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
        let credentials = Some(template.call_credentials_binding());
        let observers = ClientObservers::from_endpoint(template.observers_value());
        Balanced {
            credentials,
            observers,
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
            Resolution::UnixAbstract(name) => {
                let uri = [b"unix-abstract:".as_slice(), &name].concat();
                Self::from_endpoint(configure(
                    Endpoint::from_shared(uri)?.metrics_target(target.to_string()),
                ))
            }
            // coverage: platform (only on hosts with vsock loopback; CI runners have none, so the vsock test skips)
            Resolution::Vsock { cid, port } => Self::from_endpoint(configure(
                Endpoint::from_shared(format!("vsock:{cid}:{port}"))?
                    .metrics_target(target.to_string()),
            )),
            Resolution::Resolver(resolver) => {
                let template =
                    Endpoint::from_shared(format!("http://{}", registry::authority_of(&target)))
                        .or_else(|_| Endpoint::from_shared("http://localhost"))?
                        .metrics_target(target.to_string());
                let template = configure(template);
                // The endpoint's DNS setting reaches the built-in `dns:` resolver.
                #[cfg(feature = "dns-records")]
                let resolver = match registry.builtin_dns(&target) {
                    Some(dns) if template.has_dns_srv_queries() => {
                        super::resolver::BoxResolver::new(dns?.srv_queries(true))
                    }
                    _ => resolver,
                };
                Self::balance_with(template, resolver, policy)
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
    /// config. The service config's retry throttling still applies. A
    /// resolver's service config or config selector, while it gives one,
    /// takes precedence over this one.
    ///
    /// ```
    /// use grpc_compio::Status;
    /// use grpc_compio::client::{Channel, Endpoint};
    /// use grpc_compio::client::__internal::{CallConfig, ConfigSelector};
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
    #[doc(hidden)] // Part of the policy-author layer: see `client::__internal`.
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

mod calls;
