//! Hooks around calls: layers, which wrap each call of a server or a
//! channel, and observers, which see every call start and end.
//!
//! There is no tower here. A [`Layer`] (a [`ClientLayer`] on a channel)
//! covers what tonic's interceptors and tower's layers do (checking
//! credentials, adding metadata, timing calls, rewriting messages), and a
//! [`CallObserver`] covers what metrics and tracing need.

#[cfg(feature = "client")]
mod client_layer;
mod hook;
mod intercepted;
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
pub use self::intercepted::InterceptedService;
#[cfg(feature = "server")]
pub(crate) use self::layer::{DynLayer, ServerLayers};
#[cfg(feature = "server")]
pub use self::layer::{Layer, Next};
pub use self::observer::{CallInfo, CallObserver, CallSpan, CallType, OverloadEvent};
#[cfg(feature = "client")]
pub(crate) use self::observer::{ClientSpan, DynObserver, DynSpan, Spans};
#[cfg(feature = "server")]
pub(crate) use self::observer::{ObservedCall, Observer};
pub(crate) use self::propagator::Propagator;
pub use self::propagator::TracePropagator;
