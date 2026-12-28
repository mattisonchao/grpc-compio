//! Hooks around calls: interceptors, which wrap each call of a server or a
//! channel, and observers, which see every call start and end.
//!
//! There is no tower here. An [`Interceptor`] (a [`ClientInterceptor`] on a
//! channel) covers what tonic's interceptors and tower's layers do (checking
//! credentials, adding metadata, timing calls, rewriting messages), and a
//! [`CallObserver`] covers what metrics and tracing need.

#[cfg(feature = "client")]
mod client_interceptor;
mod hook;
mod intercepted;
#[cfg(feature = "server")]
mod interceptor;
mod observer;
mod propagator;
#[cfg(test)]
mod service_tests;

#[cfg(feature = "client")]
pub(crate) use self::client_interceptor::{CallTarget, ClientInterceptors};
#[cfg(feature = "client")]
pub use self::client_interceptor::{ClientInterceptor, ClientNext};
pub use self::hook::CallHook;
pub(crate) use self::hook::{HANDLER_PANICKED, Hooks, panic_message};
pub use self::intercepted::InterceptedService;
#[cfg(feature = "server")]
#[allow(deprecated)]
pub use self::intercepted::Layered;
#[cfg(feature = "server")]
pub(crate) use self::interceptor::{DynInterceptor, ServerInterceptors};
#[cfg(feature = "server")]
pub use self::interceptor::{Interceptor, Next};
pub use self::observer::{CallInfo, CallObserver, CallSpan, CallType, OverloadEvent};
#[cfg(feature = "client")]
pub(crate) use self::observer::{ClientSpan, DynObserver, DynSpan, Spans};
#[cfg(feature = "server")]
pub(crate) use self::observer::{ObservedCall, Observer};
pub(crate) use self::propagator::Propagator;
pub use self::propagator::TracePropagator;
