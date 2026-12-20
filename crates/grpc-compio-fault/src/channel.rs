use grpc_compio::client::{ClientStream, GrpcService};
use grpc_compio::{Request, Status};

use super::FaultInjector;

/// A channel (or any [`GrpcService`]) injecting faults into the calls
/// made on it. An injected fault counts as active until the call ends.
#[derive(Clone, Debug)]
pub struct FaultChannel<S> {
    inner: S,
    injector: FaultInjector,
}

impl<S> FaultChannel<S> {
    /// Wraps `inner`, injecting `injector`'s faults.
    pub fn new(inner: S, injector: FaultInjector) -> Self {
        FaultChannel { inner, injector }
    }

    /// The wrapped channel.
    pub fn inner(&self) -> &S {
        &self.inner
    }

    /// The injector.
    pub fn injector(&self) -> &FaultInjector {
        &self.injector
    }
}

impl<S: GrpcService> GrpcService for FaultChannel<S> {
    async fn call(
        &self,
        path: &str,
        mut request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let active = self.injector.apply(&mut request).await?;
        let stream = self.inner.call(path, request, max_response_size).await?;
        if let Some(active) = active {
            stream.on_end(move |_| drop(active));
        }
        Ok(stream)
    }
}
