//! Hooks around calls: interceptors, which see a call's metadata before
//! the handler (server) or the transport (client).
//!
//! There is no tower here. An [`Interceptor`] covers what tonic's covers:
//! checking credentials and adding metadata.

mod intercepted;
mod interceptor;

pub use self::intercepted::InterceptedService;
pub use self::interceptor::Interceptor;
