//! Layers: async code around a whole call, on a server or a channel.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;

use crate::Status;
use crate::server::{Call, DynService, NamedService, RequestSettings, Service};
use crate::service::CallType;

/// Wraps every call a server serves: async code around the call that can
/// read and change the request metadata, attach a [`CallHook`] to see and
/// change the messages, response headers and final status, end the call
/// early with a status, and time it.
///
/// Add one to a server with [`Server::layer`](crate::server::Server::layer)
/// or [`Router::layer`](crate::server::Router::layer), or to one service
/// with [`Layered`]. The first layer added is the outermost: it sees the
/// call first and its status last.
///
/// A layer runs on the slot that runs the call's handler (the one a call is
/// handed to, with slot routing), after the server's
/// [call filters](crate::server::__internal::CallFilter), its observer's start and its
/// authorization policies, and before the service. Calls refused before
/// that (by a call filter, the policies, or for an unknown method) don't reach
/// it, nor do calls the server sheds for overload; an observer sees those.
/// A call waiting behind a connection's concurrency limit reaches it once
/// it runs.
///
/// Like an [`Interceptor`](super::Interceptor), it is async and takes
/// `&self`: one value serves the calls running at once, and keeps any state
/// in `Cell` or `RefCell` (never borrowed across an `.await`). The call's
/// deadline and the client's reset cut it short as they do the handler;
/// [`CallHook::on_end`] still runs then. A layer that panics ends the call
/// `Unknown`, as a panicking handler does.
///
/// ```
/// use std::cell::Cell;
/// use grpc_compio::server::Call;
/// use grpc_compio::service::{Layer, Next};
/// use grpc_compio::{Status, rt};
///
/// /// Refuses calls without a token; counts the slow ones.
/// #[derive(Default)]
/// struct Gatekeeper {
///     slow: Cell<u64>,
/// }
///
/// impl Layer for Gatekeeper {
///     async fn call(&self, call: Call, next: Next<'_>) -> Status {
///         if call.headers().get("authorization").is_none() {
///             return Status::unauthenticated("no token");
///         }
///         let start = rt::now();
///         let status = next.run(call).await;
///         if start.elapsed().as_millis() > 100 {
///             self.slow.set(self.slow.get() + 1);
///         }
///         status
///     }
/// }
///
/// let server = grpc_compio::server::Server::builder().layer(Gatekeeper::default());
/// ```
///
/// # A plain check
///
/// An async closure or function over [`&mut Call`](Call) is a layer too.
/// `Ok` lets the call on, with what the closure changed in it; `Err` ends it
/// with that status, and nothing after the layer runs.
///
/// ```
/// use grpc_compio::Status;
/// use grpc_compio::server::{Call, Server};
///
/// #[derive(Clone)]
/// struct User(&'static str);
///
/// let server = Server::builder().layer(async |call: &mut Call| {
///     // Health checks need no token.
///     if call.path().starts_with("/grpc.health.v1.Health/") {
///         return Ok(());
///     }
///     match call.headers().get("authorization") {
///         Some(token) if token == "Bearer secret" => {
///             // For the handler, in `Request::extensions`.
///             call.extensions_mut().insert(User("ann"));
///             Ok(())
///         }
///         _ => Err(Status::unauthenticated("no valid token")),
///     }
/// });
/// ```
///
/// [`CallHook`]: super::CallHook
/// [`CallHook::on_end`]: super::CallHook::on_end
pub trait Layer: 'static {
    /// Serves `call`: go on with [`next.run(call)`](Next::run), or return a
    /// status without it. What it returns is the status the call ends with.
    fn call<'a>(&'a self, call: Call, next: Next<'a>) -> impl Future<Output = Status> + 'a;
}

impl<F> Layer for F
where
    F: AsyncFn(&mut Call) -> Result<(), Status> + 'static,
{
    async fn call(&self, mut call: Call, next: Next<'_>) -> Status {
        match self(&mut call).await {
            Ok(()) => next.run(call).await,
            Err(status) => status,
        }
    }
}

/// The rest of a call's way: the layers after this one, then the service.
pub struct Next<'a> {
    layers: &'a [Rc<dyn DynLayer>],
    service: &'a dyn DynService,
}

impl fmt::Debug for Next<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Next")
            .field("layers", &self.layers.len())
            .finish_non_exhaustive()
    }
}

impl<'a> Next<'a> {
    pub(crate) fn new(layers: &'a [Rc<dyn DynLayer>], service: &'a dyn DynService) -> Self {
        Next { layers, service }
    }

    /// Runs the rest of the call, and returns the status it ends with.
    pub async fn run(self, call: Call) -> Status {
        match self.layers.split_first() {
            Some((layer, layers)) => {
                let next = Next {
                    layers,
                    service: self.service,
                };
                layer.call(call, next).await
            }
            None => self.service.call(call).await,
        }
    }
}

/// A layer, boxed so layers of different types can share a server.
pub(crate) trait DynLayer {
    fn call<'a>(&'a self, call: Call, next: Next<'a>)
    -> Pin<Box<dyn Future<Output = Status> + 'a>>;
}

impl<L: Layer> DynLayer for L {
    fn call<'a>(
        &'a self,
        call: Call,
        next: Next<'a>,
    ) -> Pin<Box<dyn Future<Output = Status> + 'a>> {
        Box::pin(Layer::call(self, call, next))
    }
}

/// A server's layers, outermost first.
#[derive(Clone, Default)]
pub(crate) struct ServerLayers(Option<Rc<[Rc<dyn DynLayer>]>>);

impl ServerLayers {
    /// These layers, then `layer`.
    pub(crate) fn push(&mut self, layer: impl Layer) {
        let mut layers: Vec<_> = self.0.as_deref().unwrap_or_default().to_vec();
        layers.push(Rc::new(layer));
        self.0 = Some(layers.into());
    }

    /// The layers, unless there are none.
    pub(crate) fn get(&self) -> Option<&Rc<[Rc<dyn DynLayer>]>> {
        self.0.as_ref()
    }
}

impl fmt::Debug for ServerLayers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}", self.0.as_ref().map_or(0, |layers| layers.len()))
    }
}

/// One service wrapped by a [`Layer`]: for a layer that only that service's
/// calls go through. Server-wide layers come first.
///
/// ```
/// # use grpc_compio::server::{Call, NamedService, Service};
/// # use grpc_compio::service::{Layer, Layered, Next};
/// # use grpc_compio::Status;
/// # struct Greeter;
/// # impl NamedService for Greeter { const NAME: &'static str = "helloworld.Greeter"; }
/// # impl Service for Greeter { async fn call(&self, _: Call) -> Status { Status::ok("") } }
/// struct Audit;
///
/// impl Layer for Audit {
///     async fn call(&self, call: Call, next: Next<'_>) -> Status {
///         let method = call.path().to_owned();
///         let status = next.run(call).await;
///         println!("{method}: {:?}", status.code());
///         status
///     }
/// }
///
/// let router = grpc_compio::server::Server::builder().add_service(Layered::new(Greeter, Audit));
/// ```
pub struct Layered<S, L> {
    inner: S,
    layer: L,
}

impl<S, L> Layered<S, L> {
    /// `inner`, whose calls go through `layer` first.
    pub fn new(inner: S, layer: L) -> Self {
        Layered { inner, layer }
    }

    /// The wrapped service.
    pub fn inner(&self) -> &S {
        &self.inner
    }

    /// The layer.
    pub fn layer(&self) -> &L {
        &self.layer
    }
}

impl<S: fmt::Debug, L> fmt::Debug for Layered<S, L> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Layered")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl<S: NamedService, L> NamedService for Layered<S, L> {
    const NAME: &'static str = S::NAME;
}

impl<S: Service, L: Layer> Service for Layered<S, L> {
    fn call_type(&self, method: &str) -> Option<CallType> {
        self.inner.call_type(method)
    }

    fn is_idempotent(&self, method: &str) -> bool {
        self.inner.is_idempotent(method)
    }

    fn request_settings(&self) -> RequestSettings {
        self.inner.request_settings()
    }

    fn call<'a>(&'a self, call: Call) -> impl Future<Output = Status> + 'a {
        self.layer.call(call, Next::new(&[], &self.inner))
    }
}
