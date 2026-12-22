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
            routes: SlotRoutes {
                observer: self.observer.clone(),
                layers: self.layers.clone(),
                authz: self.authz.clone(),
                call_filter: self.call_filter.clone(),
                propagator: self.propagator.clone(),
                slot: self.slot.clone(),
                handler_panics: self.handler_panics,
                ..SlotRoutes::default()
            },
        }
    }
}

/// Slot routing: see [`routing`](crate::routing).
impl Server {
    /// Serves as `slot`, one of the slots of a server that serves on
    /// several ([`PerSlot`](crate::server::PerSlot) passes
    /// each slot's closure its `Slot`; [`Slot::group`] makes them for slots
    /// you run yourself).
    ///
    /// Other slots can then hand this server calls whose key it owns (see
    /// [`route_by`](Self::route_by)). While it serves, the server takes
    /// them from its slot's inbox.
    ///
    /// Several servers can serve as one slot, one per listening port (its
    /// *lane*): say a port for clients and one for the servers' own traffic,
    /// sharing the slot's state with no locks, since they all run on the
    /// slot's thread. A call or a connection steered with `CONNECT slot-K`
    /// stays on the port it arrived on: it goes to the owner slot's server
    /// on that port, and ends `Unavailable` (a steered connection is
    /// closed) when the owner slot has no server there. Only when both
    /// slots have a single server does it go to the owner's one server on
    /// another port, as when each slot of a group listens on its own port.
    /// Listeners without a port (Unix sockets, in-process listeners, your
    /// own stream of connections) share one lane.
    ///
    /// # Errors
    ///
    /// A slot has one server per lane at a time: it takes the hand-offs and
    /// steered connections of that port. While a server serves as `slot`,
    /// every `serve*` method of another server given the same slot, on the
    /// same port (or also without one), returns [`Error::Config`] before it
    /// binds or accepts anything. Once a server stops serving, a new server
    /// can serve as its slot on its port. Every server of a slot runs on
    /// one thread, the slot's, which takes its hand-offs: a server given the
    /// slot on another thread while it is served fails the same way.
    pub fn slot(mut self, slot: &Slot) -> Self {
        self.slot.set_slot(slot);
        self.config.routing.slot = true;
        self
    }

    /// Runs each call on the slot that owns its key.
    ///
    /// For each new call, on the slot that accepted it, `router` gets the
    /// call's [`RouteRequest`](crate::routing::RouteRequest) (its service,
    /// path, authority and request metadata: headers only) and
    /// finds its key ([`Route::Key`](crate::routing::Route::Key)); the
    /// body isn't read yet. [`Route::Here`](crate::routing::Route::Here)
    /// runs the call where it arrived, and
    /// [`Route::Reject`](crate::routing::Route::Reject) answers it with the
    /// router's status at once, without running its handler. `placement`
    /// then names the key's owner slot: from this slot's copy, or, when
    /// that misses, by awaiting [`Placement::resolve`].
    ///
    /// A call for another slot is handed, unread, to that slot, which runs
    /// it through its own services and observer, with the same deadline.
    /// The connection stays on this slot, which passes the call's frames
    /// on. If the owner slot no longer owns the key when the call arrives,
    /// it gives the call back, and this slot looks the owner up again, a
    /// few times at most before failing the call with `Unavailable`. A call
    /// whose owner slot has stopped serving fails with `Unavailable`; one
    /// whose owner hasn't started yet waits in its inbox.
    ///
    /// Each call whose key has an owner slot names it in the response's
    /// `compio-owner-slot` header (in its first header block), whether it
    /// ran here or there, so a
    /// [`SlotAwareChannel`](crate::client::SlotAwareChannel) running the
    /// same router learns where each key lives.
    ///
    /// Without `route_by`, every call runs on the slot that accepted it.
    ///
    /// ```
    /// use grpc_compio::routing::{Slot, SlotId, Lookup, Placement, Route, RouteKey, RouteRequest};
    /// use grpc_compio::server::Server;
    ///
    /// /// Key `k` lives on slot `k % count`.
    /// #[derive(Clone)]
    /// struct Modulo(u32);
    ///
    /// impl Placement for Modulo {
    ///     fn lookup(&self, key: RouteKey) -> Lookup {
    ///         Lookup::Slot(SlotId::new((key.get() % u64::from(self.0)) as u32))
    ///     }
    /// }
    ///
    /// for slot in Slot::group(4) {
    ///     let server = Server::builder()
    ///         .slot(&slot)
    ///         .route_by(Modulo(slot.count()), |req: &RouteRequest| {
    ///             match req.metadata().get("shard-id").and_then(|v| v.to_str().ok()?.parse::<u64>().ok()) {
    ///                 Some(shard) => Route::Key(RouteKey::from(shard)),
    ///                 None => Route::Here,
    ///             }
    ///         });
    ///     // ... add services and serve, on that slot's thread.
    /// #   drop(server);
    /// }
    /// ```
    ///
    /// # Errors
    ///
    /// Routing needs the slot the server serves as: without
    /// [`slot`](Self::slot), every `serve*` method returns
    /// [`Error::Config`] before it binds or accepts anything. So does a
    /// server given a slot another server serves as now (see
    /// [`slot`](Self::slot)).
    pub fn route_by(mut self, placement: impl Placement, router: impl RouteRouter) -> Self {
        self.slot.set_route(placement, router);
        self.config.routing.route_by = true;
        self
    }
}
