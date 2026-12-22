//! [`Router::serve`]: serving where the server's settings say
//! ([`Server::listen`], [`Server::listener`]), on the current slot.

use super::*;
use crate::routing::{Lane, Slot};
use crate::server::slots::{Gate, Shape, Sockets};

/// A listener or socket in the server's settings, for the one server that
/// serves on it.
pub(in crate::server) struct Handover<T>(Rc<RefCell<Option<T>>>);

impl<T> Handover<T> {
    pub(super) fn new(value: T) -> Self {
        Handover(Rc::new(RefCell::new(Some(value))))
    }

    /// What `setting` gave, if it gave something.
    fn take(this: &Option<Self>, setting: &str) -> Result<Option<T>, Error> {
        let Some(this) = this else {
            return Ok(None);
        };
        match this.0.borrow_mut().take() {
            Some(value) => Ok(Some(value)),
            None => Err(Error::Config(format!(
                "another server serves on this {setting} already: give each server its own"
            ))),
        }
    }
}

impl<T> Clone for Handover<T> {
    fn clone(&self) -> Self {
        Handover(self.0.clone())
    }
}

impl<T> fmt::Debug for Handover<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = if self.0.borrow().is_some() {
            "given"
        } else {
            "taken"
        };
        f.write_str(state)
    }
}

/// A server of a slot, ready for its sockets.
pub(in crate::server) struct Prepared {
    router: Router,
    bound: Bound,
    shape: Option<Shape>,
}

impl Prepared {
    /// What it needs bound; `None` if it has its own.
    pub(in crate::server) fn shape(&self) -> Option<Shape> {
        self.shape
    }

    pub(in crate::server) fn shutdown_grace(&self) -> Option<Duration> {
        self.router.config.shutdown_grace
    }

    /// Serves on `sockets` once `gate` opens, until `signal`.
    pub(in crate::server) async fn serve(
        self,
        sockets: Option<Sockets>,
        signal: impl Future<Output = Option<Duration>>,
        gate: Gate,
    ) -> Result<(), Error> {
        let (router, mut bound) = (self.router, self.bound);
        if let Some(sockets) = sockets {
            if let Some(tcp) = sockets.tcp {
                bound.tcp = Some(Listener::from_std(tcp)?.with_tcp(router.config.tcp));
            }
            #[cfg(feature = "http3")]
            if let Some((udp, votes)) = sockets.udp {
                bound.udp = Some(crate::server::http3::from_std(udp)?);
                // Steering starts once every slot of the group issues
                // steered IDs.
                if router.config.http3_steering {
                    votes.vote();
                }
            }
        }
        router.run(bound, signal, gate).await
    }
}

/// What a server serves on.
#[derive(Default)]
struct Bound {
    tcp: Option<Listener>,
    #[cfg(feature = "http3")]
    udp: Option<compio::net::UdpSocket>,
}

impl Router {
    /// Serves on the server's address ([`Server::listen`]) or listener
    /// ([`Server::listener`]), on the caller's compio runtime, until the
    /// process ends or serving fails. To serve on several threads, give the
    /// server to [`Slots`](crate::server::Slots).
    ///
    /// # Errors
    ///
    /// [`Error::Config`] before anything is bound: for a server without an
    /// address, settings that can't be used together, or outside a compio
    /// runtime. [`Error::Bind`] when the address can't be bound.
    pub async fn serve(self) -> Result<(), Error> {
        self.serve_with_shutdown(std::future::pending()).await
    }

    /// As [`serve`](Self::serve), until `signal` completes: then it stops
    /// accepting, tells every client to open no more calls (GOAWAY), and
    /// returns once the calls in flight have ended.
    pub async fn serve_with_shutdown(self, signal: impl Future<Output = ()>) -> Result<(), Error> {
        // Boxed before it is passed on: each async fn keeps its arguments
        // beside the future it awaits, and debug builds copy both across the
        // caller's stack, so a large signal would overflow it.
        let signal = Box::pin(signal);
        Box::pin(self.serve_until(signal)).await
    }

    async fn serve_until(mut self, signal: impl Future<Output = ()>) -> Result<(), Error> {
        if !rt::in_runtime() {
            return Err(Error::Config(
                "a server serves on a compio runtime, and there is none on this thread: run it in \
                 compio's block_on, or give it to Slots"
                    .to_owned(),
            ));
        }
        let (mut bound, shape) = self.prepare_sockets()?;
        if let Some(shape) = shape {
            self.bind(shape, &mut bound).await?;
        }
        self.run(bound, no_override(signal), Gate::default()).await
    }

    /// This server, checked, to serve as `slot` with the sockets it needs.
    pub(in crate::server) fn prepare(mut self, slot: &Slot) -> Result<Prepared, Error> {
        self.routes.slot.set_slot(slot);
        self.config.routing.slot = true;
        let (bound, shape) = self.prepare_sockets()?;
        Ok(Prepared {
            router: self,
            bound,
            shape,
        })
    }

    /// The application's own sockets, and what is left to bind; checks the
    /// settings.
    fn prepare_sockets(&mut self) -> Result<(Bound, Option<Shape>), Error> {
        let bound = self.own_sockets()?;
        let shape = self.shape(&bound)?;
        if let Some(shape) = shape
            && shape.addr.port() != 0
        {
            self.routes.slot.set_lane(Lane::Port(shape.addr.port()));
        }
        self.check_settings()?;
        Ok((bound, shape))
    }

    /// Serves on what is `bound`. Each way is a large future: boxed, so this
    /// one isn't as large as the largest, wherever it is awaited.
    async fn run(
        self,
        bound: Bound,
        signal: impl Future<Output = Option<Duration>>,
        gate: Gate,
    ) -> Result<(), Error> {
        #[cfg(feature = "http3")]
        match (bound.tcp, bound.udp) {
            (Some(tcp), Some(udp)) => Box::pin(self.serve_h2_h3(tcp, udp, signal, gate)).await,
            (Some(tcp), None) => Box::pin(self.serve_listener(tcp, signal, gate)).await,
            (None, Some(udp)) => Box::pin(self.serve_h3(udp, signal, gate)).await,
            (None, None) => Box::pin(self.serve_crossing(signal, gate)).await,
        }
        #[cfg(not(feature = "http3"))]
        match bound.tcp {
            Some(tcp) => Box::pin(self.serve_listener(tcp, signal, gate)).await,
            None => Box::pin(self.serve_crossing(signal, gate)).await,
        }
    }

    /// Serves only the calls that cross the server's bridge: it listens
    /// nowhere ([`shape`](Self::shape) let it).
    async fn serve_crossing(
        mut self,
        signal: impl Future<Output = Option<Duration>>,
        gate: Gate,
    ) -> Result<(), Error> {
        let lane = self.routes.slot.bridge_lane();
        self.routes.slot.set_lane(lane.unwrap_or(Lane::Portless));
        self.check_settings()?;
        let (routes, config) = self.ready(None);
        crate::server::driver::run_slot(None, signal, routes, config, gate).await
    }

    /// The listener and socket the application gave.
    fn own_sockets(&self) -> Result<Bound, Error> {
        Ok(Bound {
            tcp: Handover::take(&self.config.listener, "listener")?,
            #[cfg(feature = "http3")]
            udp: match Handover::take(&self.config.http3_socket, "HTTP/3 socket")? {
                Some(socket) => Some(crate::server::http3::from_std(socket)?),
                None => None,
            },
        })
    }

    /// What is left to bind beside the application's `own` sockets; `None`
    /// for nothing.
    fn shape(&self, own: &Bound) -> Result<Option<Shape>, Error> {
        let listen = self.config.listen;
        if listen.is_some() && own.tcp.is_some() {
            return Err(Error::Config(
                "a server has an address (Server::listen) or a listener (Server::listener), not \
                 both"
                    .to_owned(),
            ));
        }
        #[cfg(feature = "http3")]
        let (tcp, udp, any_udp) = {
            let config = &self.config;
            let udp = (config.http3 || config.http3_only) && own.udp.is_none();
            let any_udp = udp || own.udp.is_some();
            (!config.http3_only, udp, any_udp)
        };
        #[cfg(not(feature = "http3"))]
        let (tcp, udp) = (true, false);
        #[cfg(feature = "http3")]
        if any_udp {
            self.check_http3()?;
            if !tcp && own.tcp.is_some() {
                return Err(Error::Config(
                    "Server::http3_only serves no TCP, so it takes no Server::listener".to_owned(),
                ));
            }
        }
        if let Some(addr) = listen {
            return Ok((tcp || udp).then_some(Shape { addr, tcp, udp }));
        }
        // HTTP/3 next to a listener of the application's own: on its port.
        let port = own.tcp.as_ref().and_then(|tcp| tcp.local_addr().ok());
        match port {
            Some(addr) if udp => Ok(Some(Shape {
                addr,
                tcp: false,
                udp,
            })),
            None if udp => Err(nothing_to_serve_on()),
            _ if own.tcp.is_some() => Ok(None),
            #[cfg(feature = "http3")]
            _ if own.udp.is_some() => Ok(None),
            // It takes the calls that cross to it.
            _ if self.routes.slot.bridge_lane().is_some() => Ok(None),
            _ => Err(nothing_to_serve_on()),
        }
    }

    /// Binds `shape` for a server without peers.
    async fn bind(&self, shape: Shape, bound: &mut Bound) -> Result<(), Error> {
        let addr = shape.addr;
        let options = || ListenerOptions::new().tcp(self.config.tcp);
        #[cfg(feature = "http3")]
        match (shape.tcp, shape.udp) {
            (true, true) => {
                let (tcp, udp) = crate::server::http3::bind_tcp_and_udp(addr, options).await?;
                (bound.tcp, bound.udp) = (Some(tcp), Some(udp));
                return Ok(());
            }
            (false, _) => {
                bound.udp = Some(crate::server::http3::bind_udp(addr)?);
                return Ok(());
            }
            (true, false) => {}
        }
        let listener = Listener::bind(addr, options())
            .await
            .map_err(|source| Error::Bind { addr, source })?;
        bound.tcp = Some(listener);
        Ok(())
    }
}

fn nothing_to_serve_on() -> Error {
    Error::Config(
        "the server has nothing to serve on: give it an address (Server::listen) or a listener \
         (Server::listener), or on slots, a bridge (Server::bridge)"
            .to_owned(),
    )
}
