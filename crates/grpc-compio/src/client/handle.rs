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
use super::{Balanced, GrpcService, registry};
use crate::ConnectivityState;
use crate::service::{CallTarget, ClientLayers, ClientNext};
use crate::{Request, Status};

/// A connection to one server, shared by every call made through it; or,
/// when balanced, connections to several servers that calls are spread
/// across.
///
/// Cheap to clone (an `Rc`), and `!Send`: it belongs to the core that made
/// it. A balanced channel on each core resolves, connects and balances on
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

    /// This channel, with `observer` seeing every call made on it, after
    /// the observers added before it (and the
    /// [endpoint's](Endpoint::observer)): for metrics, tracing and logging.
    /// See [`CallObserver`](crate::service::CallObserver): the same trait
    /// as a server's.
    ///
    /// The observer sees a call start when it is made on the channel, before
    /// the channel's layers, and then each of its messages, its response
    /// headers and trailers, its attempts, and its end, with the status the
    /// caller gets. It sees calls that fail before they reach a server too.
    /// It can't change a call: a [`ClientLayer`](crate::service::ClientLayer)
    /// can.
    ///
    /// The channel it gives shares this one's connections, credentials,
    /// layers and balancing; calls made on this one aren't observed by
    /// `observer`. It is still a `Channel`, so a generated client's type
    /// doesn't change.
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use grpc_compio::client::Endpoint;
    /// use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
    /// use grpc_compio::Status;
    ///
    /// /// Logs how long each call took, and how it ended.
    /// struct Timing;
    ///
    /// struct Span(String);
    ///
    /// impl CallObserver for Timing {
    ///     type Span = Span;
    ///     fn on_start(&self, call: &CallInfo<'_>) -> Span {
    ///         Span(call.path().to_owned())
    ///     }
    /// }
    ///
    /// impl CallSpan for Span {
    ///     fn on_end(self, status: &Status, elapsed: Duration) {
    ///         println!("{}: {:?} in {elapsed:?}", self.0, status.code());
    ///     }
    /// }
    ///
    /// let channel = Endpoint::from_static("http://[::1]:50051").connect_lazy().observer(Timing);
    /// ```
    pub fn observer(mut self, observer: impl crate::service::CallObserver) -> Self {
        self.observers.push(std::rc::Rc::new(observer));
        self
    }

    /// Opens a call past the layers.
    async fn open(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        self.observers
            .open(request, |request| {
                self.open_unobserved(path, request, max_response_size)
            })
            .await
    }

    /// When a call with `request` must end, by its own timeout and the
    /// endpoint's default.
    pub(crate) fn deadline_of(&self, request: &Request<()>) -> Option<std::time::Instant> {
        self.shared.deadline_of(
            request.metadata(),
            request.propagated().and_then(|p| p.deadline),
        )
    }

    async fn open_unobserved(
        &self,
        path: &str,
        mut request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        check_method_path(path)?;
        if let Some(credentials) = &self.credentials {
            let authority = request.authority().map(|a| a.as_str().to_owned());
            let metadata = request.metadata_mut();
            credentials
                .apply(path, authority.as_deref(), metadata)
                .await?;
        }
        self.shared
            .call(
                path,
                request,
                max_response_size,
                self.credentials.as_deref(),
            )
            .await
    }

    /// Opens a call as [`GrpcService::call`] does, past this channel's
    /// observers and layers (`CoreAwareChannel`'s channels have none). A
    /// call that fails before any of it was sent hands its request back,
    /// for [`resend`](Self::resend) on another channel.
    pub(crate) async fn call_or_hand_back(
        &self,
        path: &str,
        mut request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Unsent> {
        if let Err(status) = check_method_path(path) {
            return Err(Unsent::new(status, Some(request)));
        }
        if let Some(credentials) = &self.credentials {
            let authority = request.authority().map(|a| a.as_str().to_owned());
            let metadata = request.metadata_mut();
            // Credentials that fail add nothing: the request goes back as
            // it came.
            if let Err(status) = credentials
                .apply(path, authority.as_deref(), metadata)
                .await
            {
                return Err(Unsent::new(status, Some(request)));
            }
        } // coverage: unreachable (invariant: only CoreAwareChannel calls this, and its channels come from one endpoint, so they always have credentials; only balance_list of no endpoints has none (#185))
        let call = self.shared.call_or_hand_back(
            path,
            request,
            max_response_size,
            HandBack::Yes,
            self.credentials.as_deref(),
        );
        call.await.map_err(|mut unsent| {
            unsent.credentialed = self.credentials.as_ref().is_some_and(|b| !b.is_empty());
            unsent
        })
    }

    /// Sends a request another channel of the same endpoint handed back
    /// ([`call_or_hand_back`](Self::call_or_hand_back)), as this channel's
    /// call; one handed back with its call credentials isn't given them
    /// again. A request that was lost fails with the status it failed with.
    pub(crate) async fn resend(
        &self,
        path: &str,
        unsent: Unsent,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let Some(request) = unsent.request else {
            return Err(unsent.status);
        };
        // Invariant: `CoreAwareChannel` builds its base and steered
        // channels with no observers (it holds them, so each call is
        // observed once), no layers (its own run outside) and no call
        // limits (it admits each call once, over all its connections). So
        // the shortcut below, past `GrpcService::call`, skips only the
        // credentials, which the request carries already, and the path
        // check it passed. A change that gives these channels layers,
        // observers or limits must run them here too.
        debug_assert!(
            self.observers.is_empty()
                && self.layers.get().is_none()
                && self.shared.limits().is_empty(),
            "a channel that resends has no observers, layers or limits"
        );
        if unsent.credentialed {
            self.shared
                .call(
                    path,
                    request,
                    max_response_size,
                    self.credentials.as_deref(),
                )
                .await
        } else {
            GrpcService::call(self, path, request, max_response_size).await
        }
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
        let deadline = |request: &Request<()>| self.deadline_of(request);
        self.observers
            .call(path, request, deadline, |request| {
                self.call_layers(path, request, max_response_size)
            })
            .await
    }
}

impl Channel {
    /// Runs a call through the layers, then opens it.
    async fn call_layers(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let place = self
            .shared
            .limits()
            .admit_if_any(|| self.deadline_of(&request))
            .await?;
        let stream = match self.layers.get() {
            None => self.open(path, request, max_response_size).await,
            Some(layers) => {
                ClientNext::new(layers, self, max_response_size)
                    .run(path, request)
                    .await
            }
        }?;
        super::limit::hold(&stream, place);
        Ok(stream)
    }
}
