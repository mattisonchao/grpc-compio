use super::*;

impl Server {
    /// Adds a service and returns a router to add more and serve.
    pub fn add_service<S: NamedService + Service>(&mut self, service: S) -> Router {
        self.router().add_service(service)
    }

    /// Adds a service for calls to `host` only and returns a router: see
    /// [`Router::add_service_for_host`].
    pub fn add_service_for_host<S: NamedService + Service>(
        &mut self,
        host: impl Into<String>,
        service: S,
    ) -> Router {
        self.router().add_service_for_host(host, service)
    }

    /// Adds `service` if it is `Some`, as tonic's, and returns a router
    /// either way.
    pub fn add_optional_service<S: NamedService + Service>(
        &mut self,
        service: Option<S>,
    ) -> Router {
        self.router().add_optional_service(service)
    }

    /// Adds `service` under `name` and returns a router: see
    /// [`Router::add_service_named`].
    pub fn add_service_named(&mut self, name: &'static str, service: impl Service) -> Router {
        self.router().add_service_named(name, service)
    }

    /// Serves every call with `service` unless a service added later takes
    /// it, and returns a router: see [`Router::fallback`].
    pub fn fallback(&mut self, service: impl Service) -> Router {
        self.router().fallback(service)
    }

    /// Adds every service of `routes`, and its fallback if it has one, and
    /// returns a router: see [`Router::add_routes`].
    pub fn add_routes(&mut self, routes: Routes) -> Router {
        self.router().add_routes(routes)
    }

    /// A router with no services yet, and this server's settings.
    pub(super) fn router(&self) -> Router {
        Router {
            config: self.config.clone(),
            routes: CoreRoutes {
                observer: self.observer.clone(),
                layers: self.layers.clone(),
                authz: self.authz.clone(),
                call_filter: self.call_filter.clone(),
                propagator: self.propagator.clone(),
                core: self.core.clone(),
                handler_panics: self.handler_panics,
                ..CoreRoutes::default()
            },
        }
    }
}

/// Core routing: see [`routing`](crate::routing).
impl Server {
    /// Serves as `core`, one of the cores of a server that serves on
    /// several ([`PerCore`](crate::server::PerCore) passes
    /// each core's closure its `Core`; [`Core::group`] makes them for cores
    /// you run yourself).
    ///
    /// Other cores can then hand this server calls whose key it owns (see
    /// [`route_by`](Self::route_by)). While it serves, the server takes
    /// them from its core's inbox.
    ///
    /// # Errors
    ///
    /// A core has one server at a time: it takes the core's hand-offs and
    /// steered connections. While a server serves as `core`, every
    /// `serve*` method of another server given the same core returns
    /// [`Error::Config`] before it binds or accepts anything. Give each
    /// server its own core. Once a server stops serving, a new server can
    /// serve as its core.
    pub fn core(mut self, core: &Core) -> Self {
        self.core.set_core(core);
        self.config.routing.core = true;
        self
    }

    /// Runs each call on the core that owns its key.
    ///
    /// For each new call, on the core that accepted it, `router` gets the
    /// call's path (`/package.Service/Method`) and request metadata and
    /// finds its key ([`Route::Key`](crate::routing::Route::Key)); the
    /// body isn't read yet. [`Route::Here`](crate::routing::Route::Here)
    /// runs the call where it arrived, and
    /// [`Route::Reject`](crate::routing::Route::Reject) answers it with the
    /// router's status at once, without running its handler. `placement`
    /// then names the key's owner core: from this core's copy, or, when
    /// that misses, by awaiting [`Placement::resolve`].
    ///
    /// A call for another core is handed, unread, to that core, which runs
    /// it through its own services and observer, with the same deadline.
    /// The connection stays on this core, which passes the call's frames
    /// on. If the owner core no longer owns the key when the call arrives,
    /// it gives the call back, and this core looks the owner up again, a
    /// few times at most before failing the call with `Unavailable`. A call
    /// whose owner core has stopped serving fails with `Unavailable`; one
    /// whose owner hasn't started yet waits in its inbox.
    ///
    /// Each call whose key has an owner core names it in the response's
    /// `compio-owner-core` header (in its first header block), whether it
    /// ran here or there, so a
    /// [`CoreAwareChannel`](crate::client::CoreAwareChannel) running the
    /// same router learns where each key lives.
    ///
    /// Without `route_by`, every call runs on the core that accepted it.
    ///
    /// ```
    /// use grpc_compio::metadata::MetadataMap;
    /// use grpc_compio::routing::{Core, CoreId, Lookup, Placement, Route, RouteKey};
    /// use grpc_compio::server::Server;
    ///
    /// /// Key `k` lives on core `k % count`.
    /// #[derive(Clone)]
    /// struct Modulo(u32);
    ///
    /// impl Placement for Modulo {
    ///     fn lookup(&self, key: RouteKey) -> Lookup {
    ///         Lookup::Core(CoreId::new((key.get() % u64::from(self.0)) as u32))
    ///     }
    /// }
    ///
    /// for core in Core::group(4) {
    ///     let server = Server::builder()
    ///         .core(&core)
    ///         .route_by(Modulo(core.count()), |_path: &str, metadata: &MetadataMap| {
    ///             match metadata.get("shard-id").and_then(|v| v.to_str().ok()?.parse::<u64>().ok()) {
    ///                 Some(shard) => Route::Key(RouteKey::from(shard)),
    ///                 None => Route::Here,
    ///             }
    ///         });
    ///     // ... add services and serve, on that core's thread.
    /// #   drop(server);
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// Routing needs the core the server serves as: without
    /// [`core`](Self::core), every `serve*` method returns
    /// [`Error::Config`] before it binds or accepts anything. So does a
    /// server given a core another server serves as now (see
    /// [`core`](Self::core)).
    pub fn route_by(mut self, placement: impl Placement, router: impl RouteRouter) -> Self {
        self.core.set_route(placement, router);
        self.config.routing.route_by = true;
        self
    }
}
