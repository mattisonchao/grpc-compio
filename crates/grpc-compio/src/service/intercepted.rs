//! A service or channel wrapped by an interceptor.

use std::fmt;
use std::rc::Rc;

#[cfg(feature = "server")]
use super::CallType;
use super::Interceptor;
#[cfg(feature = "client")]
use crate::client::{ClientStream, GrpcService};
#[cfg(feature = "server")]
use crate::metadata::MetadataMap;
#[cfg(feature = "server")]
use crate::server::{Call, NamedService, RequestSettings, Service};
use crate::{Request, Status};

/// A service (server side) or a channel (client side) whose calls go
/// through an [`Interceptor`] first, as tonic's `InterceptedService`.
///
/// On the server, wrap a service to serve:
///
/// ```
/// # use grpc_compio::server::{Call, NamedService, Service};
/// # use grpc_compio::service::InterceptedService;
/// # use grpc_compio::{Request, Status};
/// # struct Greeter;
/// # impl NamedService for Greeter { const NAME: &'static str = "helloworld.Greeter"; }
/// # impl Service for Greeter { async fn call(&self, _: Call) -> Status { Status::ok("") } }
/// fn check(request: Request<()>) -> Result<Request<()>, Status> {
///     match request.metadata().get("authorization") {
///         Some(_) => Ok(request),
///         None => Err(Status::unauthenticated("no token")),
///     }
/// }
///
/// let service = InterceptedService::new(Greeter, check);
/// # fn is_service(_: impl Service + NamedService) {}
/// # is_service(service);
/// ```
///
/// On the client, wrap a channel, and make calls on it as on the channel.
/// The interceptor sees each outgoing call before it is sent, and a
/// rejection fails the call without sending it:
///
/// ```no_run
/// # use grpc_compio::client::{Endpoint, Grpc};
/// # use grpc_compio::service::InterceptedService;
/// # use grpc_compio::metadata::MetadataValue;
/// # use grpc_compio::{Request, Status};
/// let channel = Endpoint::from_static("http://[::1]:50051").connect_lazy();
/// let token = MetadataValue::from_static("Bearer secret");
/// let client = Grpc::new(InterceptedService::new(channel, move |mut req: Request<()>| {
///     req.metadata_mut().insert("authorization", token.clone());
///     Ok(req)
/// }));
/// ```
///
/// On the server, the interceptor runs inside the call: the call's deadline and the
/// client's reset cut it short as they do the handler.
pub struct InterceptedService<S, I> {
    inner: S,
    interceptor: Rc<I>,
}

impl<S, I> InterceptedService<S, I> {
    /// Wraps `inner` so its calls go through `interceptor` first.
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

    async fn call(&self, mut call: Call) -> Status {
        match intercept(&*self.interceptor, &mut call).await {
            Ok(()) => self.inner.call(call).await,
            Err(status) => status,
        }
    }
}

#[cfg(feature = "client")]
impl<S: GrpcService, I: Interceptor> GrpcService for InterceptedService<S, I> {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let request = self.interceptor.call(request).await?;
        self.inner.call(path, request, max_response_size).await
    }
}

/// An [`Interceptor`] as a layer: on a server
/// ([`Server::layer`](crate::server::Server::layer)) it checks every
/// call the router serves, where [`InterceptedService`] wraps one service;
/// on a channel ([`Channel::layer`](crate::client::Channel::layer)) it
/// checks every call the channel makes.
///
/// ```
/// use grpc_compio::service::InterceptorLayer;
/// use grpc_compio::{Request, Status};
///
/// fn check(request: Request<()>) -> Result<Request<()>, Status> {
///     match request.metadata().get("authorization") {
///         Some(_) => Ok(request),
///         None => Err(Status::unauthenticated("no token")),
///     }
/// }
///
/// let server = grpc_compio::server::Server::builder().layer(InterceptorLayer::new(check));
/// ```
#[derive(Debug, Clone, Copy, Default)]
pub struct InterceptorLayer<I>(pub I);

impl<I> InterceptorLayer<I> {
    /// A layer that runs `interceptor` on every call.
    pub fn new(interceptor: I) -> Self {
        InterceptorLayer(interceptor)
    }
}

/// A layer that runs `interceptor` on every call:
/// [`InterceptorLayer::new`], as tonic's `service::interceptor`.
pub fn interceptor<I>(interceptor: I) -> InterceptorLayer<I> {
    InterceptorLayer(interceptor)
}

/// The old name of [`InterceptorLayer`].
#[deprecated(since = "0.13.0", note = "renamed to `InterceptorLayer`, tonic's name")]
pub type Intercept<I> = InterceptorLayer<I>;

/// The old constructor of [`InterceptorLayer`], for `Intercept(f)`.
#[deprecated(since = "0.13.0", note = "use `InterceptorLayer::new`, tonic's name")]
#[allow(non_snake_case)]
pub fn Intercept<I>(interceptor: I) -> InterceptorLayer<I> {
    InterceptorLayer(interceptor)
}

#[cfg(feature = "server")]
impl<I: Interceptor> super::Layer for InterceptorLayer<I> {
    async fn call(&self, mut call: Call, next: super::Next<'_>) -> Status {
        match intercept(&self.0, &mut call).await {
            Ok(()) => next.run(call).await,
            Err(status) => status,
        }
    }
}

#[cfg(feature = "client")]
impl<I: Interceptor> super::ClientLayer for InterceptorLayer<I> {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        next: super::ClientNext<'_>,
    ) -> Result<ClientStream, Status> {
        let request = self.0.call(request).await?;
        next.run(path, request).await
    }
}

/// Runs `interceptor` on the metadata, extensions and deadline of `call`,
/// and puts back what it returns.
#[cfg(feature = "server")]
async fn intercept(interceptor: &impl Interceptor, call: &mut Call) -> Result<(), Status> {
    let (headers, extensions) = call.take_parts();
    let mut request = Request::from_parts(MetadataMap::from_headers(headers), extensions, ());
    if let Some(deadline) = call.deadline() {
        request.set_deadline(deadline);
    }
    let (metadata, extensions, ()) = interceptor.call(request).await?.into_parts();
    call.set_parts(metadata.into_headers(), extensions);
    Ok(())
}
