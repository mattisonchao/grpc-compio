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
use crate::server::{Call, NamedService, Service};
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

    async fn call(&self, mut call: Call) -> Status {
        let (headers, extensions) = call.take_parts();
        let mut request = Request::from_parts(MetadataMap::from_headers(headers), extensions, ());
        if let Some(deadline) = call.deadline() {
            request.set_deadline(deadline);
        }
        let request = match self.interceptor.call(request).await {
            Ok(request) => request,
            Err(status) => return status,
        };
        let (metadata, extensions, ()) = request.into_parts();
        call.set_parts(metadata.into_headers(), extensions);
        self.inner.call(call).await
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
