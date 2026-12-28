use super::*;

impl Endpoint {
    /// Sets the origin every call names: its authority (`host:port`) becomes
    /// the `:authority` calls carry, in place of the one the endpoint's URI
    /// gives. For a server behind a proxy or ingress that routes by virtual
    /// host. The origin's scheme and path are not used: the scheme stays the
    /// endpoint's. An origin without an authority changes nothing. As gRPC's
    /// default authority channel argument (`grpc.default_authority`).
    /// [`Request::set_authority`](crate::Request::set_authority) overrides
    /// it for one call.
    ///
    /// Only the header changes. Connections still go to the URI's host, and
    /// over TLS the server name sent and checked is still
    /// `ClientTlsConfig::domain_name`, else the URI's host: set
    /// `domain_name` too when the server's certificate names the
    /// authority. Call credentials name the service by this authority.
    ///
    /// ```
    /// # use grpc_compio::client::Endpoint;
    /// let endpoint = Endpoint::from_static("http://10.0.0.7:8080")
    ///     .origin("http://api.example.com".parse().expect("a valid URI"));
    /// ```
    #[doc(alias = "authority")]
    #[doc(alias = "default_authority")]
    pub fn origin(mut self, origin: Uri) -> Self {
        if let Some(authority) = origin.into_parts().authority {
            self.authority = Some(authority);
        }
        self
    }

    /// Sets the `:authority` every call carries.
    #[deprecated(since = "0.13.0", note = "use `Endpoint::origin`, tonic's name")]
    pub fn authority(mut self, authority: Authority) -> Self {
        self.authority = Some(authority);
        self
    }

    /// The `:authority` calls carry: the one set by
    /// [`origin`](Self::origin), else the URI's.
    pub(crate) fn authority_value(&self) -> Option<&Authority> {
        self.authority.as_ref().or_else(|| self.uri.authority())
    }

    /// The service config the channel's calls follow: each call's timeout,
    /// wait-for-ready, message size limits, and retry or hedging policy
    /// come from its method's config, and its `retryThrottling` limits the
    /// retries of all of them. It is the channel's default: a service config
    /// from the resolver ([`ResolverUpdate::service_config`](crate::client::__internal::ResolverUpdate::service_config))
    /// takes its place while the resolver gives one, and so does a resolver's
    /// own [`ConfigSelector`](crate::client::__internal::ConfigSelector) for choosing each call's
    /// config. [`Channel::set_config_selector`](super::super::Channel::set_config_selector)
    /// replaces it as well.
    ///
    /// ```
    /// # use grpc_compio::client::Endpoint;
    /// use grpc_compio::client::service_config::ServiceConfig;
    ///
    /// let config = r#"{"methodConfig": [{
    ///     "name": [{"service": "echo.Echo"}],
    ///     "retryPolicy": {"maxAttempts": 3, "initialBackoff": "0.1s",
    ///         "maxBackoff": "1s", "backoffMultiplier": 2,
    ///         "retryableStatusCodes": ["UNAVAILABLE"]}
    /// }]}"#.parse::<ServiceConfig>()?;
    /// let endpoint = Endpoint::from_static("http://127.0.0.1:50051").service_config(config);
    /// # Ok::<(), grpc_compio::client::service_config::ServiceConfigError>(())
    /// ```
    pub fn service_config(mut self, config: super::super::service_config::ServiceConfig) -> Self {
        self.service_config = Some(config);
        self
    }

    /// How many request bytes a call keeps so that a retry or hedged attempt
    /// can send them again (`per_call`, default 256 KiB), and how many all
    /// of the channel's calls keep together (`per_channel`, default 16 MiB).
    /// A call that sends more commits to the attempt it has, and is not
    /// retried after that. Each message counts with its 5-byte prefix.
    pub fn retry_buffer_size(mut self, per_call: usize, per_channel: usize) -> Self {
        self.per_call_buffer = per_call;
        self.channel_buffer = per_channel;
        self
    }

    /// How long the channel may go without calls before it goes idle: it
    /// closes its connections, and the next call (or
    /// [`Channel::state`](super::super::Channel::state) with `try_to_connect`)
    /// connects again. A call that runs longer keeps the channel awake.
    /// Default 30 minutes, as gRPC's; `None` never goes idle.
    ///
    /// The name resolver keeps running while the channel is idle.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use grpc_compio::client::Endpoint;
    /// let endpoint = Endpoint::from_static("http://127.0.0.1:50051")
    ///     .idle_timeout(Duration::from_secs(300));
    /// ```
    pub fn idle_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.idle_timeout = timeout.into();
        self
    }

    /// How long to wait before dialing again after a dial fails, as gRPC's
    /// connection backoff: `base_delay` after the first failure, then
    /// `multiplier` times longer after each next one, up to `max_delay`.
    /// Each wait is spread by ±20 % so that clients don't retry in step.
    /// Default 1 s, 1.6 and 120 s. A dial that works starts over at
    /// `base_delay`.
    ///
    /// A `base_delay` under 1 ms counts as 1 ms, a multiplier under 1 (or
    /// not finite) as 1, and a `max_delay` under `base_delay` as
    /// `base_delay`.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use grpc_compio::client::Endpoint;
    /// let endpoint = Endpoint::from_static("http://127.0.0.1:50051").connect_backoff(
    ///     Duration::from_millis(100),
    ///     2.0,
    ///     Duration::from_secs(5),
    /// );
    /// ```
    pub fn connect_backoff(
        mut self,
        base_delay: Duration,
        multiplier: f64,
        max_delay: Duration,
    ) -> Self {
        let multiplier = if multiplier.is_finite() {
            multiplier.max(1.0)
        } else {
            1.0
        };
        let base_delay = base_delay.max(Duration::from_millis(1));
        self.backoff = BackoffConfig {
            initial: base_delay,
            multiplier,
            max: max_delay.max(base_delay),
            ..BackoffConfig::default()
        };
        self
    }

    pub(crate) fn backoff_value(&self) -> BackoffConfig {
        self.backoff
    }

    /// Checks the health of `service` on each connection, as a service
    /// config's `healthCheckConfig.serviceName` asks (gRFC A17; see
    /// [`ServiceConfig::health_check_service_name`](super::super::service_config::ServiceConfig::health_check_service_name)):
    /// `""` checks the server's overall health, `None` (the default)
    /// nothing.
    ///
    /// A balanced channel ([`Policy::RoundRobin`](super::super::lb::Policy::RoundRobin)
    /// or a custom picker) opens a `grpc.health.v1.Health/Watch` stream on
    /// each connection once it is up, and sends calls to an address only
    /// while its server reports the service `SERVING`. Until the first
    /// answer the address counts as connecting; any other status makes it a
    /// transient failure, which [`Channel::state`](super::super::Channel::state)
    /// reports when no address is healthy. A server without the health
    /// service (`UNIMPLEMENTED`) counts as healthy. `pick_first` channels
    /// don't check health, as in gRPC.
    ///
    /// ```
    /// # use grpc_compio::client::Endpoint;
    /// # use grpc_compio::client::service_config::ServiceConfig;
    /// let config = r#"{"healthCheckConfig": {"serviceName": "echo.Echo"}}"#
    ///     .parse::<ServiceConfig>()?;
    /// let endpoint = Endpoint::from_static("http://127.0.0.1:50051")
    ///     .health_check_service(config.health_check_service_name());
    /// # Ok::<(), grpc_compio::client::service_config::ServiceConfigError>(())
    /// ```
    pub fn health_check_service<'a>(mut self, service: impl Into<Option<&'a str>>) -> Self {
        self.health_check_service = service.into().map(Into::into);
        self
    }

    pub(crate) fn health_check_service_value(&self) -> Option<&str> {
        self.health_check_service.as_deref()
    }

    /// The same endpoint without health checking.
    pub(crate) fn without_health_check(mut self) -> Self {
        self.health_check_service = None;
        self
    }

    /// How long each dial may take, whatever the backoff.
    ///
    /// Unset (the default, or `None`), as gRPC's connection backoff: each dial may
    /// take the longer of 20 s and the wait the next failure would back off
    /// for ([`connect_backoff`](Self::connect_backoff)), so dials get longer
    /// as the backoff grows, up to its `max_delay` (120 s by default). Over
    /// TCP, one dial covers the Happy Eyeballs race of all the addresses.
    pub fn connect_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.connect_timeout = timeout.into();
        self
    }

    /// A default deadline for every call, as tonic's. A shorter
    /// `Request::set_timeout` wins. Default (and `None`): no deadline.
    pub fn timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.timeout = timeout.into();
        self
    }

    /// At most `limit` calls in flight at once on a channel made from this
    /// endpoint (and its clones), as tonic's. A call past the limit waits,
    /// first come first served, until one ends; one still waiting at its
    /// deadline fails `DeadlineExceeded` without being sent. A call is in
    /// flight from when it opens until its status arrives or it is dropped.
    /// `0` counts as `1`. Default: no limit.
    ///
    /// The limit is per channel, on its slot: each slot's channel has its own.
    /// A [`SlotAwareChannel`](super::super::SlotAwareChannel) holds one limit
    /// over all of its connections. Calls wait before the channel's
    /// [interceptors](super::super::Channel::interceptor).
    ///
    /// ```
    /// use grpc_compio::client::Endpoint;
    ///
    /// let channel = Endpoint::from_static("http://[::1]:50051")
    ///     .concurrency_limit(64)
    ///     .connect_lazy();
    /// # drop(channel);
    /// ```
    pub fn concurrency_limit(mut self, limit: usize) -> Self {
        self.concurrency_limit = Some(limit);
        self
    }

    /// At most `limit` calls started per period of `per` on a channel made
    /// from this endpoint (and its clones), as tonic's: a period starts with
    /// the first call after the last period ended, and a call past the
    /// limit waits for the next one. One still waiting at its deadline
    /// fails `DeadlineExceeded` without being sent. `0` counts as `1`; a
    /// zero `per` limits nothing. Default: no limit.
    ///
    /// With [`concurrency_limit`](Self::concurrency_limit) too, a call
    /// takes its place under that limit first, as tonic stacks them.
    ///
    /// ```
    /// use std::time::Duration;
    /// use grpc_compio::client::Endpoint;
    ///
    /// // 100 calls a second.
    /// let channel = Endpoint::from_static("http://[::1]:50051")
    ///     .rate_limit(100, Duration::from_secs(1))
    ///     .connect_lazy();
    /// # drop(channel);
    /// ```
    pub fn rate_limit(mut self, limit: u64, per: Duration) -> Self {
        self.rate_limit = Some((limit, per));
        self
    }
}
