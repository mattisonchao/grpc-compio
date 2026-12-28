//! Interceptors: async code around a whole call on a server.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;

use crate::Status;
use crate::server::{Call, DynService};

/// Wraps every call a server serves: async code around the call that can
/// read and change the request metadata, attach a [`CallHook`] to see and
/// change the messages, response headers and final status, end the call
/// early with a status, and time it.
///
/// Add one to a server with
/// [`Server::interceptor`](crate::server::Server::interceptor) or
/// [`Router::interceptor`](crate::server::Router::interceptor), or to one
/// service with [`InterceptedService`](super::InterceptedService) (a generated
/// server's `with_interceptor`). The first interceptor added is the outermost:
/// it sees the call first and its status last.
///
/// An interceptor runs on the slot that runs the call's handler (the one a call
/// is handed to, with slot routing), after the server's
/// [call filters](crate::server::__internal::CallFilter), its
/// [`Authenticate`](crate::server::Authenticate) check, its observer's start
/// and its authorization policies, and before the service. Calls refused before
/// that (by a call filter, the check, the policies, or for an unknown service)
/// don't reach it, nor do calls the server sheds for overload; an observer sees
/// those. A call waiting behind a connection's concurrency limit reaches it
/// once it runs.
///
/// One value serves the calls running at once: it takes `&self`, and keeps any
/// state in `Cell` or `RefCell` (never borrowed across an `.await`). The call's
/// deadline and the client's reset cut it short as they do the handler;
/// [`CallHook::on_end`] still runs then. Around a shielded service
/// ([`Service::is_shielded`](crate::server::Service::is_shielded)) it runs on
/// with the handler instead, though the call has ended. An interceptor that
/// panics ends the call `Unknown`, as a panicking handler does.
///
/// ```
/// use std::cell::Cell;
/// use grpc_compio::server::Call;
/// use grpc_compio::service::{Interceptor, Next};
/// use grpc_compio::{Status, rt};
///
/// /// Refuses calls without a token; counts the slow ones.
/// #[derive(Default)]
/// struct Gatekeeper {
///     slow: Cell<u64>,
/// }
///
/// impl Interceptor for Gatekeeper {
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
/// let server = grpc_compio::server::Server::builder().interceptor(Gatekeeper::default());
/// ```
///
/// # A plain check
///
/// An async closure or function over [`&mut Call`](Call) is an interceptor too.
/// `Ok` lets the call on, with what the closure changed in it; `Err` ends it
/// with that status, and nothing after the interceptor runs. This is what an
/// interceptor of tonic's does, a closure over a `Request<()>` that it returns:
/// here it changes the call in place, sees its method too, and may wait.
///
/// ```
/// use grpc_compio::Status;
/// use grpc_compio::server::{Call, Server};
///
/// #[derive(Clone)]
/// struct User(&'static str);
///
/// let server = Server::builder().interceptor(async |call: &mut Call| {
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
#[doc(alias = "Layer")]
pub trait Interceptor: 'static {
    /// Serves `call`: go on with [`next.run(call)`](Next::run), or return a
    /// status without it. What it returns is the status the call ends with.
    fn call<'a>(&'a self, call: Call, next: Next<'a>) -> impl Future<Output = Status> + 'a;
}

impl<F> Interceptor for F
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

/// The rest of a call's way: the interceptors after this one, then the service.
pub struct Next<'a> {
    interceptors: &'a [Rc<dyn DynInterceptor>],
    service: &'a dyn DynService,
}

impl fmt::Debug for Next<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Next")
            .field("interceptors", &self.interceptors.len())
            .finish_non_exhaustive()
    }
}

impl<'a> Next<'a> {
    pub(crate) fn new(
        interceptors: &'a [Rc<dyn DynInterceptor>],
        service: &'a dyn DynService,
    ) -> Self {
        Next {
            interceptors,
            service,
        }
    }

    /// Runs the rest of the call, and returns the status it ends with.
    pub async fn run(self, call: Call) -> Status {
        match self.interceptors.split_first() {
            Some((interceptor, interceptors)) => {
                let next = Next {
                    interceptors,
                    service: self.service,
                };
                interceptor.call(call, next).await
            }
            None => self.service.call(call).await,
        }
    }
}

/// An interceptor, boxed so interceptors of different types can share a server.
pub(crate) trait DynInterceptor {
    fn call<'a>(&'a self, call: Call, next: Next<'a>)
    -> Pin<Box<dyn Future<Output = Status> + 'a>>;
}

impl<I: Interceptor> DynInterceptor for I {
    fn call<'a>(
        &'a self,
        call: Call,
        next: Next<'a>,
    ) -> Pin<Box<dyn Future<Output = Status> + 'a>> {
        Box::pin(Interceptor::call(self, call, next))
    }
}

/// A server's interceptors, outermost first.
#[derive(Clone, Default)]
pub(crate) struct ServerInterceptors(Option<Rc<[Rc<dyn DynInterceptor>]>>);

impl ServerInterceptors {
    /// These interceptors, then `interceptor`.
    pub(crate) fn push(&mut self, interceptor: impl Interceptor) {
        let mut interceptors: Vec<_> = self.0.as_deref().unwrap_or_default().to_vec();
        interceptors.push(Rc::new(interceptor));
        self.0 = Some(interceptors.into());
    }

    /// The interceptors, unless there are none.
    pub(crate) fn get(&self) -> Option<&Rc<[Rc<dyn DynInterceptor>]>> {
        self.0.as_ref()
    }
}

impl fmt::Debug for ServerInterceptors {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{}",
            self.0.as_ref().map_or(0, |interceptors| interceptors.len())
        )
    }
}
