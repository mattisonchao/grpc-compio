//! Hooks around calls: interceptors, which see a call's metadata before
//! the handler (server) or the transport (client), and observers, which see
//! every call on a server start and end.
//!
//! There is no tower here. An [`Interceptor`] covers what tonic's covers
//! (checking credentials, adding metadata), and a [`CallObserver`] covers
//! what metrics and tracing need.

#[cfg(feature = "client")]
mod client_layer;
mod hook;
mod intercepted;
mod interceptor;
#[cfg(feature = "server")]
mod layer;
mod observer;
mod propagator;
#[cfg(test)]
mod service_tests;

#[cfg(feature = "client")]
pub(crate) use self::client_layer::{CallTarget, ClientLayers};
#[cfg(feature = "client")]
pub use self::client_layer::{ClientLayer, ClientNext};
pub use self::hook::CallHook;
pub(crate) use self::hook::{HANDLER_PANICKED, Hooks, panic_message};
#[allow(deprecated)]
pub use self::intercepted::{Intercept, InterceptedService, InterceptorLayer, interceptor};
pub use self::interceptor::Interceptor;
#[cfg(feature = "server")]
pub(crate) use self::layer::{DynLayer, ServerLayers};
#[cfg(feature = "server")]
pub use self::layer::{Layer, Layered, Next};
pub use self::observer::{CallInfo, CallObserver, CallSpan, CallType, OverloadEvent};
#[cfg(feature = "client")]
pub(crate) use self::observer::{ClientSpan, DynObserver, DynSpan, Spans};
#[cfg(feature = "server")]
pub(crate) use self::observer::{ObservedCall, Observer};
pub(crate) use self::propagator::Propagator;
pub use self::propagator::TracePropagator;
