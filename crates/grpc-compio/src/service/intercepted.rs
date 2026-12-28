//! One service or one channel, wrapped by an interceptor.

use std::fmt;
#[cfg(any(feature = "client", feature = "server"))]
use std::future::Future;
#[cfg(feature = "client")]
use std::pin::{Pin, pin};
use std::rc::Rc;

#[cfg(feature = "client")]
use super::client_interceptor::{CallTarget, caught, guarded};
#[cfg(feature = "server")]
use super::{CallType, Interceptor, Next};
#[cfg(feature = "client")]
use super::{ClientInterceptor, ClientNext};
#[cfg(feature = "client")]
use crate::client::{ClientStream, GrpcService};
#[cfg(feature = "server")]
use crate::server::{Call, NamedService, RequestSettings, Service};
#[cfg(feature = "client")]
use crate::{Request, Status};

/// One service, or one channel, whose calls go through an interceptor first;
/// named as tonic's. A generated server's and client's `with_interceptor` make
/// one. For every call of a server or a channel, add the interceptor to it:
/// [`Server::interceptor`](crate::server::Server::interceptor),
/// [`Channel::interceptor`](crate::client::Channel::interceptor).
///
/// On a server, wrap a [`Service`](crate::server::Service) with an
/// [`Interceptor`](super::Interceptor), a type or an async closure. The
/// server's and the router's interceptors come first.
///
/// ```
/// # use grpc_compio::server::{NamedService, Service};
/// # struct Greeter;
/// # impl NamedService for Greeter { const NAME: &'static str = "helloworld.Greeter"; }
/// # impl Service for Greeter { async fn call(&self, _: Call) -> Status { Status::ok("") } }
/// use grpc_compio::Status;
/// use grpc_compio::server::{Call, Server};
/// use grpc_compio::service::{InterceptedService, Interceptor, Next};
///
/// struct Audit;
///
/// impl Interceptor for Audit {
///     async fn call(&self, call: Call, next: Next<'_>) -> Status {
///         let method = call.path().to_owned();
///         let status = next.run(call).await;
///         println!("{method}: {:?}", status.code());
///         status
///     }
/// }
///
/// let router = Server::builder().add_service(InterceptedService::new(Greeter, Audit));
/// ```
///
/// On a client, wrap a channel, or anything else calls can be made on
/// ([`GrpcService`](crate::client::GrpcService)), with a
/// [`ClientInterceptor`](super::ClientInterceptor), and make calls on it as on
/// the channel. The interceptor runs before all the channel does for a call:
/// its observers don't see a call the interceptor refuses. Clones share the
/// interceptor.
///
/// ```
/// use grpc_compio::Request;
/// use grpc_compio::client::{Endpoint, Grpc};
/// use grpc_compio::metadata::MetadataValue;
/// use grpc_compio::service::InterceptedService;
///
/// let channel = Endpoint::from_static("http://[::1]:50051").connect_lazy();
/// let token = MetadataValue::from_static("Bearer secret");
/// let client = Grpc::new(InterceptedService::new(
///     channel,
///     async move |_: &str, request: &mut Request<()>| {
///         request.metadata_mut().insert("authorization", token.clone());
///         Ok(())
///     },
/// ));
/// ```
pub struct InterceptedService<S, I> {
    inner: S,
    interceptor: Rc<I>,
}

/// The old name of [`InterceptedService`], around a service.
#[cfg(feature = "server")]
#[deprecated(since = "0.14.0", note = "renamed to `InterceptedService`")]
pub type Layered<S, I> = InterceptedService<S, I>;

impl<S, I> InterceptedService<S, I> {
    /// `inner`, whose calls go through `interceptor` first.
    pub fn new(inner: S, interceptor: I) -> Self {
        InterceptedService {
            inner,
            interceptor: Rc::new(interceptor),
        }
    }

    /// The wrapped service or channel.
    pub fn inner(&self) -> &S {
        &self.inner
    }

    /// The interceptor.
    pub fn interceptor(&self) -> &I {
        &self.interceptor
    }
}

impl<S: Clone, I> Clone for InterceptedService<S, I> {
    fn clone(&self) -> Self {
        InterceptedService {
            inner: self.inner.clone(),
            interceptor: self.interceptor.clone(),
        }
    }
}

impl<S: fmt::Debug, I> fmt::Debug for InterceptedService<S, I> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InterceptedService")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

#[cfg(feature = "server")]
impl<S: NamedService, I> NamedService for InterceptedService<S, I> {
    const NAME: &'static str = S::NAME;
}

#[cfg(feature = "server")]
impl<S: Service, I: Interceptor> Service for InterceptedService<S, I> {
    fn call_type(&self, method: &str) -> Option<CallType> {
        self.inner.call_type(method)
    }

    fn is_idempotent(&self, method: &str) -> bool {
        self.inner.is_idempotent(method)
    }

    fn request_settings(&self) -> RequestSettings {
        self.inner.request_settings()
    }

    fn is_shielded(&self) -> bool {
        self.inner.is_shielded()
    }

    fn call<'a>(&'a self, call: Call) -> impl Future<Output = crate::Status> + 'a {
        self.interceptor.call(call, Next::new(&[], &self.inner))
    }
}

#[cfg(feature = "client")]
impl<S: GrpcService, I: ClientInterceptor> CallTarget for InterceptedService<S, I> {
    /// Opens a call past the interceptor.
    fn open<'a>(
        &'a self,
        path: &'a str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Pin<Box<dyn Future<Output = Result<ClientStream, Status>> + 'a>> {
        Box::pin(self.inner.call(path, request, max_response_size))
    }
}

#[cfg(feature = "client")]
impl<S: GrpcService, I: ClientInterceptor> GrpcService for InterceptedService<S, I> {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let next = ClientNext::new(&[], self, max_response_size);
        let opening = caught(|| self.interceptor.call(path, request, next))?;
        guarded(pin!(opening)).await
    }
}
