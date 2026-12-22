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

/// The placement of [`Server::route`]: no key has an owner.
#[derive(Clone)]
struct NoOwners;

impl Placement for NoOwners {
    fn lookup(&self, _key: crate::routing::RouteKey) -> crate::routing::Lookup {
        crate::routing::Lookup::Here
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

    /// Routes calls that have no key: `router` says of each whether it runs
    /// where it arrived ([`Route::Here`](crate::routing::Route::Here)), is
    /// refused ([`Route::Reject`](crate::routing::Route::Reject)) or crosses
    /// the server's bridge ([`Route::Bridge`](crate::routing::Route::Bridge)).
    ///
    /// It is [`route_by`](Self::route_by) without a [`Placement`]: a call it
    /// gives a key ([`Route::Key`](crate::routing::Route::Key)) runs where it
    /// arrived, as nothing says which slot owns the key. The last of `route`
    /// and `route_by` counts.
    ///
    /// ```
    /// use grpc_compio::routing::{Route, RouteRequest};
    /// use grpc_compio::server::Server;
    ///
    /// let server = Server::builder().route(|req: &RouteRequest| match req.service() {
    ///     "acme.control.v1.Admin" => Route::Bridge,
    ///     _ => Route::Here,
    /// });
    /// # drop(server);
    /// ```
    ///
    /// # Errors
    ///
    /// As [`route_by`](Self::route_by), it needs a server on slots.
    pub fn route(self, router: impl RouteRouter) -> Self {
        self.route_by(NoOwners, router)
    }

    /// Joins the server to `bridge`: calls its router sends to
    /// [`Route::Bridge`](crate::routing::Route::Bridge) cross, unread, to
    /// the server at the bridge's other end, and calls from there arrive
    /// here. A call that arrives across a bridge is routed by this server's
    /// own [`route_by`](Self::route_by) (or runs on this slot, without
    /// one), and its response names no owner slot. It keeps the connection
    /// it arrived on: here, its [`Request::local_addr`](crate::Request::local_addr)
    /// is the port it was called on at the other end, and its
    /// [`remote_addr`](crate::Request::remote_addr) the client that called
    /// it. Authorization tells such calls apart by checking `local_addr()`
    /// against this server's own port.
    ///
    /// It's a migration aid: clients that still call a service on the port
    /// that served it before keep working, with no network hop, while they
    /// move to its new port. Give every per-slot server of one port the
    /// same bridge (they are one end), and the server at the other end a
    /// clone of it:
    ///
    /// ```
    /// use grpc_compio::metadata::MetadataMap;
    /// use grpc_compio::routing::{Lookup, Placement, Route, RouteKey, RouteRequest, Slot, SlotId};
    /// use grpc_compio::server::{ServerBridge, Server};
    /// use grpc_compio::{Request, Status};
    ///
    /// # #[derive(Clone)]
    /// # struct Modulo(u32);
    /// # impl Placement for Modulo {
    /// #     fn lookup(&self, key: RouteKey) -> Lookup {
    /// #         Lookup::Slot(SlotId::new((key.get() % u64::from(self.0)) as u32))
    /// #     }
    /// # }
    /// fn shard_of(metadata: &MetadataMap) -> RouteKey {
    ///     let shard = metadata.get("shard-id").and_then(|v| v.to_str().ok()?.parse().ok());
    ///     RouteKey::from(shard.unwrap_or(0u64))
    /// }
    ///
    /// let link = ServerBridge::new().label("data-to-control");
    /// // The data port, on every data slot: control calls cross the bridge.
    /// for slot in Slot::group(4) {
    ///     let data = Server::builder()
    ///         .slot(&slot)
    ///         .route_by(Modulo(slot.count()), |req: &RouteRequest| match req.service() {
    ///             "acme.control.v1.Admin" => Route::Bridge,
    ///             _ => Route::Key(shard_of(req.metadata())),
    ///         })
    ///         .bridge(&link);
    ///     // ... add the data services and serve, on that slot's thread.
    /// #   drop(data);
    /// }
    /// // The control port, on a slot of its own group.
    /// let control_slot = Slot::group(1).next().expect("a group of one slot");
    /// let control = Server::builder().slot(&control_slot).bridge(&link);
    /// // ... add the control services and serve.
    /// # drop(control);
    ///
    /// /// The control port: only calls made on it may change the cluster. A
    /// /// call that crossed the bridge keeps its connection, so its local
    /// /// address is the data port.
    /// const CONTROL_PORT: u16 = 7001;
    ///
    /// fn control_port_only(request: Request<()>) -> Result<Request<()>, Status> {
    ///     match request.local_addr() {
    ///         Some(addr) if addr.port() == CONTROL_PORT => Ok(request),
    ///         _ => Err(Status::permission_denied("call the control port")),
    ///     }
    /// }
    /// // Wrap the services only the control port serves:
    /// // `InterceptedService::new(admin_service, control_port_only)`.
    /// # let _ = control_port_only;
    /// ```
    ///
    /// - A bridge has exactly two ends: one group of slots on one port at
    ///   each. Give the two groups disjoint CPUs
    ///   ([`SlotPlacement::Explicit`](crate::server::SlotPlacement::Explicit)).
    /// - Until the other end's first server starts, a call waits for it at
    ///   most 1 second, never past its deadline, and not past this
    ///   server's shutdown; then it fails `Unavailable`. Once the other end
    ///   has stopped, calls fail `Unavailable` at once. Nothing waits on the
    ///   other end while holding a slot or a shutdown.
    /// - The crossing counts as one of the call's hand-offs between slots.
    ///   A call that crossed and is routed to `Route::Bridge` again fails
    ///   `Unavailable`. HTTP/3 calls can't cross: `Unavailable`.
    /// - Stop the end whose calls cross (the data port) before the other,
    ///   so the calls that crossed finish first.
    ///
    /// # Errors
    ///
    /// Every `serve*` method returns [`Error::Config`] before it accepts
    /// anything for a server given two bridges, a bridge without
    /// [`slot`](Self::slot) (or `PerSlot`), or a bridge that has two other
    /// ends already.
    pub fn bridge(mut self, bridge: &crate::server::ServerBridge) -> Self {
        self.slot.set_bridge(bridge);
        self
    }
}
