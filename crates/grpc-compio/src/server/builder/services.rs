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
                interceptors: self.interceptors.clone(),
                authz: self.authz.clone(),
                call_filter: self.call_filter.clone(),
                authenticate: self.authenticate.clone(),
                authenticate_twice: self.authenticate_twice,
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
    /// few times at most before failing the call with `Unavailable`. On
    /// slots with several servers, the call stays on the server (the port) it
    /// came to: the owner's runs it, and it fails with `Unavailable` if that
    /// one has stopped.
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
    /// use grpc_compio::routing::{Lookup, Placement, Route, RouteKey, RouteRequest, SlotId};
    /// use grpc_compio::server::{Server, Slots};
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
    /// fn by_shard(req: &RouteRequest) -> Route {
    ///     match req.metadata().get("shard-id").and_then(|v| v.to_str().ok()?.parse::<u64>().ok()) {
    ///         Some(shard) => Route::Key(RouteKey::from(shard)),
    ///         None => Route::Here,
    ///     }
    /// }
    ///
    /// # fn slots<S>(addr: std::net::SocketAddr, make: fn() -> S) -> Slots
    /// # where S: grpc_compio::server::Service + grpc_compio::server::NamedService {
    /// Slots::new("api", 4).add_server(move |slot| {
    ///     Server::builder()
    ///         .listen(addr)
    ///         .route_by(Modulo(slot.count()), by_shard)
    ///         .add_service(make())
    /// })
    /// # }
    /// ```
    ///
    /// # Errors
    ///
    /// Routing needs slots: a server that isn't given to
    /// [`Slots`](crate::server::Slots) fails with [`Error::Config`] before it
    /// binds anything.
    pub fn route_by(mut self, placement: impl Placement, router: impl RouteRouter) -> Self {
        self.slot.set_route(placement, router);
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
    /// move to its new port. Give the servers at each end a clone of the
    /// same bridge:
    ///
    /// ```
    /// use grpc_compio::Status;
    /// use grpc_compio::routing::{Route, RouteRequest};
    /// use grpc_compio::server::{Call, Server, ServerBridge, Slot, Slots};
    ///
    /// # fn slots<S>(data_addr: std::net::SocketAddr, control_addr: std::net::SocketAddr, data: fn() -> S, admin: fn() -> S)
    /// # where S: grpc_compio::server::Service + grpc_compio::server::NamedService {
    /// let control_link = ServerBridge::new().label("data-to-control");
    /// let link = control_link.clone();
    /// // The data port, on every data slot: control calls cross the bridge.
    /// let data = Slots::new("data", 4).add_server(move |_slot| {
    ///     Server::builder()
    ///         .listen(data_addr)
    ///         .route(|req: &RouteRequest| match req.service() {
    ///             "acme.control.v1.Admin" => Route::Bridge,
    ///             _ => Route::Here,
    ///         })
    ///         .bridge(&link)
    ///         .add_service(data())
    /// });
    /// // The control port, on a slot of its own.
    /// let control = Slot::new("control").add_server(move |_slot| {
    ///     Server::builder()
    ///         .listen(control_addr)
    ///         .bridge(&control_link)
    ///         .add_service(admin())
    /// });
    /// # let _ = (data, control);
    /// # }
    ///
    /// /// The control port: only calls made on it may change the cluster. A
    /// /// call that crossed the bridge keeps its connection, so its local
    /// /// address is the data port.
    /// const CONTROL_PORT: u16 = 7001;
    ///
    /// async fn control_port_only(call: &mut Call) -> Result<(), Status> {
    ///     match call.local_addr() {
    ///         Some(addr) if addr.port() == CONTROL_PORT => Ok(()),
    ///         _ => Err(Status::permission_denied("call the control port")),
    ///     }
    /// }
    /// // Wrap the services only the control port serves:
    /// // `InterceptedService::new(admin_service, control_port_only)`.
    /// # fn is_a_check(_: impl grpc_compio::service::Interceptor) {}
    /// # is_a_check(control_port_only);
    /// ```
    ///
    /// - A bridge has exactly two ends, each one server on every slot of its
    ///   set. Give the two sets disjoint CPUs
    ///   ([`Cpus::List`](crate::server::Cpus::List)).
    /// - A server with a bridge may have no [`listen`](Self::listen) address:
    ///   it then takes only the calls that cross to it.
    /// - Until the other end's first server starts, a call waits for it at
    ///   most 1 second, never past its deadline, and not past this
    ///   server's shutdown; then it fails `Unavailable`. Once the other end
    ///   has stopped, calls fail `Unavailable` at once. Nothing waits on the
    ///   other end while holding a slot or a shutdown.
    /// - The crossing counts as one of the call's hand-offs between slots.
    ///   A call that crossed and is routed to `Route::Bridge` again fails
    ///   `Unavailable`. HTTP/3 and HTTP/1.1 calls cross too: this slot
    ///   keeps their stream and relays it.
    /// - Stop the end whose calls cross (the data port) before the other,
    ///   so the calls that crossed finish first.
    ///
    /// # Errors
    ///
    /// A server given two bridges, a bridge without slots, or a bridge that
    /// has two other ends already, fails with [`Error::Config`].
    pub fn bridge(mut self, bridge: &crate::server::ServerBridge) -> Self {
        self.slot.set_bridge(bridge);
        self
    }
}
