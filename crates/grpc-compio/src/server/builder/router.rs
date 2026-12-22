use super::*;
use crate::routing::{Lane, Slot};
use crate::server::slots::Gate;

impl fmt::Debug for Router {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut names: Vec<_> = self.routes.services.keys().collect();
        names.sort();
        let mut hosts: Vec<_> = self
            .routes
            .hosts
            .iter()
            .map(|(host, services)| {
                let mut names: Vec<_> = services.keys().collect();
                names.sort();
                (host, names)
            })
            .collect();
        hosts.sort();
        f.debug_struct("Router")
            .field("config", &self.config)
            .field("services", &names)
            .field("hosts", &hosts)
            .field("fallback", &self.routes.fallback.is_some())
            .finish()
    }
}

impl Router {
    /// Adds a service. A later service with the same name replaces an
    /// earlier one.
    pub fn add_service<S: NamedService + Service>(mut self, service: S) -> Self {
        self.routes.services.insert(S::NAME, Rc::new(service));
        self
    }

    /// Adds a service for the calls whose `:authority` (`Host` over
    /// HTTP/1.1) is `host`, exactly as the client sent it (with its port, if
    /// it sent one), as gRPC C++'s `ServerBuilder::RegisterService(host,
    /// service)`. A call goes to the service added for its host if there is
    /// one, else to the one added with [`add_service`](Self::add_service),
    /// else to the [`fallback`](Self::fallback), else it fails
    /// `Unimplemented`. One name may be added for several hosts; a later
    /// service with the same name and host replaces an earlier one.
    ///
    /// ```
    /// use grpc_compio::Status;
    /// use grpc_compio::server::{Call, NamedService, Server, Service};
    ///
    /// struct Greeter(&'static str);
    ///
    /// impl NamedService for Greeter {
    ///     const NAME: &'static str = "helloworld.Greeter";
    /// }
    ///
    /// impl Service for Greeter {
    ///     async fn call(&self, _call: Call) -> Status {
    ///         Status::unimplemented(self.0)
    ///     }
    /// }
    ///
    /// // Calls to `beta.example.com` reach the beta; every other host the
    /// // stable one.
    /// let router = Server::builder()
    ///     .add_service(Greeter("stable"))
    ///     .add_service_for_host("beta.example.com", Greeter("beta"));
    /// ```
    pub fn add_service_for_host<S: NamedService + Service>(
        mut self,
        host: impl Into<String>,
        service: S,
    ) -> Self {
        let services = self.routes.hosts.entry(host.into()).or_default();
        services.insert(S::NAME, Rc::new(service));
        self
    }

    /// Adds `service` if it is `Some`, as tonic's: for a service turned on
    /// by configuration.
    pub fn add_optional_service<S: NamedService + Service>(self, service: Option<S>) -> Self {
        match service {
            Some(service) => self.add_service(service),
            None => self,
        }
    }

    /// Adds `service` under `name` (`package.Service`), for a service whose
    /// name is known only at runtime, or one type serving several names. A
    /// later service with the same name replaces an earlier one.
    ///
    /// ```
    /// use grpc_compio::Status;
    /// use grpc_compio::server::{Call, Service};
    /// use grpc_compio::server::Server;
    ///
    /// /// Answers every method of whichever service it is added as.
    /// struct Forwarder;
    ///
    /// impl Service for Forwarder {
    ///     async fn call(&self, call: Call) -> Status {
    ///         Status::unimplemented(format!("{} is not forwarded yet", call.path()))
    ///     }
    /// }
    ///
    /// let router = Server::builder()
    ///     .add_service_named("kv.KvClient", Forwarder)
    ///     .add_service_named("kv.KvCoordination", Forwarder);
    /// ```
    pub fn add_service_named(mut self, name: &'static str, service: impl Service) -> Self {
        self.routes.services.insert(name, Rc::new(service));
        self
    }

    /// Serves with `service` every call no added service takes: any service
    /// name, and paths that are not `/package.Service/Method`. A catch-all,
    /// as a proxy needs. Its [`Call::path`] says what was called; it answers
    /// as it likes (`Unimplemented` for what it doesn't know, as the server
    /// itself would). Authorization policies still apply first. Setting it
    /// again replaces it.
    ///
    /// ```
    /// use grpc_compio::Status;
    /// use grpc_compio::server::{Call, Service};
    /// use grpc_compio::server::Server;
    ///
    /// struct Proxy;
    ///
    /// impl Service for Proxy {
    ///     async fn call(&self, call: Call) -> Status {
    ///         Status::unimplemented(format!("no backend for {}", call.path()))
    ///     }
    /// }
    ///
    /// # struct Health;
    /// # impl grpc_compio::server::NamedService for Health { const NAME: &'static str = "grpc.health.v1.Health"; }
    /// # impl Service for Health { async fn call(&self, _: Call) -> Status { Status::ok("") } }
    /// // Health is answered here; everything else goes to the proxy.
    /// let router = Server::builder().add_service(Health).fallback(Proxy);
    /// ```
    pub fn fallback(mut self, service: impl Service) -> Self {
        self.routes.fallback = Some(Rc::new(service));
        self
    }

    /// Adds every service of `routes`, as tonic's: services built in one
    /// place and served together. A service replaces one with the same name
    /// added earlier, and the fallback of `routes`, if it has one, replaces
    /// the router's.
    pub fn add_routes(mut self, routes: Routes) -> Self {
        self.routes.services.extend(routes.services);
        if let Some(fallback) = routes.fallback {
            self.routes.fallback = Some(fallback);
        }
        self
    }

    /// Has every call the router serves go through `layer`: every service,
    /// the [`fallback`](Self::fallback) and the server's own. It comes after
    /// the server's layers ([`Server::layer`]) and the router's layers added
    /// before it: the first added is the outermost. See
    /// [`Layer`](crate::service::Layer).
    pub fn layer(mut self, layer: impl Layer) -> Self {
        self.routes.layers.push(layer);
        self
    }

    /// The address to serve on; see [`Server::listen`]. For services put
    /// together before the address is known.
    pub fn listen(mut self, addr: SocketAddr) -> Self {
        self.config.listen = Some(addr);
        self
    }

    /// Serves the connections `listener` takes; see [`Server::listener`].
    pub fn listener(mut self, listener: Listener) -> Self {
        self.config.listener = Some(super::serve::Handover::new(listener));
        self
    }

    /// Has `adapter` look at every request first: see
    /// [`Server::http_adapter`].
    pub fn http_adapter(mut self, adapter: impl super::super::HttpAdapter) -> Self {
        self.config.adapter = Some(super::super::adapter::Adapter(Rc::new(adapter)));
        self
    }

    /// Serves on `addr` on the current slot until the process ends.
    pub async fn serve_at(self, addr: SocketAddr) -> Result<(), Error> {
        self.serve_at_with_shutdown(addr, std::future::pending())
            .await
    }

    /// Serves on `addr` on the current slot until `signal` completes, then
    /// shuts down gracefully.
    pub async fn serve_at_with_shutdown(
        mut self,
        addr: SocketAddr,
        signal: impl Future<Output = ()>,
    ) -> Result<(), Error> {
        self.on_port(addr)?;
        self.check_settings()?;
        let listener = Listener::bind(addr, ListenerOptions::new().tcp(self.config.tcp))
            .await
            .map_err(|source| Error::Bind { addr, source })?;
        self.serve_with_listener(listener, signal).await
    }

    /// Serves the connections `listener` accepts until `signal` completes.
    ///
    /// Then it stops accepting, tells every client to open no more calls
    /// (GOAWAY), and returns once the calls in flight have ended.
    pub async fn serve_with_listener(
        self,
        listener: Listener,
        signal: impl Future<Output = ()>,
    ) -> Result<(), Error> {
        // Boxed: an async fn keeps its arguments beside the future it
        // awaits, so awaiting the serving future in place would double
        // this one, and debug builds copy it across the caller's stack.
        Box::pin(self.serve_listener(listener, no_override(signal), Gate::default())).await
    }

    /// [`serve_with_listener`](Self::serve_with_listener), with a signal
    /// that may give the shutdown a grace of its own, overriding
    /// [`Server::shutdown_grace`].
    pub(in crate::server) async fn serve_listener(
        mut self,
        listener: Listener,
        signal: impl Future<Output = Option<Duration>>,
        gate: Gate,
    ) -> Result<(), Error> {
        self.routes.slot.set_lane(Lane::of(&listener));
        self.check_settings()?;
        // gRFC A18: an unset TCP_USER_TIMEOUT is the keep-alive timeout
        // while keep-alive PINGs are on.
        let listener = listener.with_keepalive_user_timeout(self.config.keepalive_user_timeout());
        let (routes, config) = self.ready(Some(&listener));
        super::super::driver::run_slot(Some(listener), signal, routes, config, gate).await
    }

    /// Serves the connections `incoming` yields, as
    /// [`Listener::from_incoming`] describes, until the stream ends and
    /// they have all closed.
    pub async fn serve_with_incoming<S, C>(self, incoming: S) -> Result<(), Error>
    where
        S: futures_core::Stream<Item = std::io::Result<C>> + 'static,
        C: Into<super::super::incoming::Accepted>,
    {
        self.serve_with_incoming_shutdown(incoming, std::future::pending())
            .await
    }

    /// Serves the connections `incoming` yields, as
    /// [`Listener::from_incoming`] describes, until `signal` completes
    /// (then shuts down gracefully, as
    /// [`serve_with_listener`](Self::serve_with_listener)) or the stream
    /// ends and they have all closed.
    pub async fn serve_with_incoming_shutdown<S, C>(
        self,
        incoming: S,
        signal: impl Future<Output = ()>,
    ) -> Result<(), Error>
    where
        S: futures_core::Stream<Item = std::io::Result<C>> + 'static,
        C: Into<super::super::incoming::Accepted>,
    {
        self.serve_with_listener(Listener::from_incoming(incoming), signal)
            .await
    }

    /// Listener options that carry this router's TCP settings, for the
    /// simulation layer, which binds its nodes' listeners itself.
    #[cfg(all(compio_sim, feature = "client"))]
    pub(crate) fn listener_options(&self) -> ListenerOptions {
        ListenerOptions::new().tcp(self.config.tcp)
    }

    /// Fails on settings the server can't serve with. Every `serve*` method
    /// checks them first, before it binds or accepts anything.
    pub(in crate::server) fn check_settings(&self) -> Result<(), Error> {
        let routing = self.config.routing;
        if routing.route_by && !routing.slot {
            return Err(Error::Config(
                "Server::route_by needs Server::slot: give the server the Slot it serves as"
                    .to_owned(),
            ));
        }
        // Serving claims the slot, until it stops, when it starts taking hand-offs
        // (`SlotRouting::serve`), which fails the same way if a server took
        // the slot in the meantime.
        self.routes.slot.check_free()
    }

    /// Checks that `addr`, the address a single-server `serve*` method was
    /// given, is the [`Server::listen`] address if there is one, and serves
    /// on its port's lane, once that port is known (not 0).
    pub(in crate::server) fn on_port(&mut self, addr: SocketAddr) -> Result<(), Error> {
        if let Some(listen) = self.config.listen
            && listen != addr
        {
            return Err(Error::Config(format!(
                "this server listens on {listen} (Server::listen), but was served on {addr}"
            )));
        }
        if addr.port() != 0 {
            self.routes.slot.set_lane(Lane::Port(addr.port()));
        }
        Ok(())
    }

    /// The address this server listens on, from [`Server::listen`].
    pub(in crate::server) fn listen_addr(&self) -> Option<SocketAddr> {
        self.config.listen
    }

    /// Whether `PerSlot` also serves HTTP/3 on the `listen` port
    /// ([`Server::http3`]).
    #[cfg(feature = "http3")]
    pub(in crate::server) fn http3_enabled(&self) -> bool {
        self.config.http3
    }

    /// Whether the server has a TLS config (HTTP/3 needs one).
    #[cfg(feature = "http3")]
    pub(in crate::server) fn has_tls(&self) -> bool {
        self.config.tls.is_some()
    }

    /// Serves as `slot`, as [`Server::slot`] does, for `PerSlot`; counts
    /// its connections and calls there. Fails for a server given another
    /// slot already.
    pub(in crate::server) fn serve_as_slot(&mut self, slot: &Slot) -> Result<(), Error> {
        if let Some(given) = self.routes.slot.slot()
            && (given.slot_group().id() != slot.slot_group().id() || given.id() != slot.id())
        {
            return Err(Error::Config(format!(
                "a server PerSlot runs on slot {} was given another slot with Server::slot; \
                 PerSlot gives each server its slot, so leave Server::slot out",
                slot.id()
            )));
        }
        self.routes.slot.set_slot(slot);
        self.routes.slot.count_on(slot);
        self.config.routing.slot = true;
        Ok(())
    }

    /// The routes and settings to serve with on `listener`'s slot; `None` for
    /// a server that listens nowhere.
    pub(in crate::server) fn ready(
        self,
        listener: Option<&Listener>,
    ) -> (Rc<SlotRoutes>, Rc<Config>) {
        let mut routes = self.routes;
        routes.slot.check();
        let local = listener.and_then(|listener| listener.local_addr().ok());
        routes.observer.serve(local);
        routes.authz.serve();
        routes.load = Rc::new(SlotLoad::new(self.config.load_shed));
        routes.stop = Rc::default();
        let mut config = self.config;
        config.start_metrics();
        (Rc::new(routes), Rc::new(config))
    }
}
