use std::cell::Cell;

use grpc_compio::client::ClientStream;
use grpc_compio::service::{CallHook, ClientInterceptor, ClientNext};
use grpc_compio::{Request, Status};

use super::{ActiveFault, FaultInjector};

/// A [`ClientInterceptor`] injecting faults into the calls a channel makes: it
/// waits out a call's delay (within its deadline), then fails the call or
/// opens it. An injected fault counts as active until the call ends.
///
/// ```no_run
/// use grpc_compio::Code;
/// use grpc_compio::client::Endpoint;
/// use grpc_compio_fault::{
///     AbortSource, FaultAbort, FaultConfig, FaultInjector, FaultInterceptor, FractionalPercent,
/// };
///
/// // Fail one call in ten with UNAVAILABLE.
/// let config = FaultConfig::new().abort(FaultAbort::new(
///     AbortSource::Grpc(Code::Unavailable),
///     FractionalPercent::from_percent(10),
/// ));
/// let channel = Endpoint::from_static("http://[::1]:50051")
///     .connect_lazy()
///     .interceptor(FaultInterceptor::new(FaultInjector::new(config)));
/// // Make generated clients with `channel` as usual.
/// ```
#[derive(Clone, Debug)]
pub struct FaultInterceptor {
    injector: FaultInjector,
}

/// The old name of [`FaultInterceptor`].
#[deprecated(since = "0.14.0", note = "renamed to `FaultInterceptor`")]
pub type FaultLayer = FaultInterceptor;

impl FaultInterceptor {
    /// An interceptor injecting `injector`'s faults.
    pub fn new(injector: FaultInjector) -> Self {
        FaultInterceptor { injector }
    }

    /// The injector.
    pub fn injector(&self) -> &FaultInjector {
        &self.injector
    }
}

impl ClientInterceptor for FaultInterceptor {
    async fn call(
        &self,
        path: &str,
        mut request: Request<()>,
        next: ClientNext<'_>,
    ) -> Result<ClientStream, Status> {
        let active = self.injector.apply(&mut request).await?;
        let stream = next.run(path, request).await?;
        if let Some(active) = active {
            stream.hook(EndsFault(Cell::new(Some(active))));
        }
        Ok(stream)
    }
}

/// Keeps a call's fault active until the call ends.
struct EndsFault(Cell<Option<ActiveFault>>);

impl CallHook for EndsFault {
    fn on_end(&self, _: &mut Status) {
        drop(self.0.take());
    }
}
