//! A gRPC framework for the [compio] runtime.
//!
//! grpc-compio is built for compio's model: one runtime and one thread per
//! core. Handlers are plain `async fn` with no `Send` bound and run on the
//! core that accepted the call. The protocol comes from [`h2`], and the API is
//! similar to [tonic]'s, changed where the per-core model needs it. See
//! the README.
//!
//! ```
//! // See the README for an overview and the examples.
//! assert_eq!(2 + 2, 4);
//! ```
//!
//! [compio]: https://github.com/compio-rs/compio
//! [`h2`]: https://github.com/hyperium/h2
//! [tonic]: https://github.com/hyperium/tonic

// The metadata module is forked from tonic and keeps its `unsafe` casts between
// `#[repr(transparent)]` wrappers and `http` header types. No other module uses
// `unsafe`.
#[allow(unsafe_code)]
#[allow(dead_code)] // Includes client-side helpers.
pub mod metadata;

pub mod client;
pub mod codec;
#[doc(hidden)]
pub mod codegen;
pub mod routing;
#[doc(hidden)]
pub mod rt;
pub mod server;
pub mod service;
pub mod transport;

mod extensions;
mod macros;
#[allow(dead_code)] // Includes client-side helpers.
mod request;
#[allow(dead_code)] // Includes client-side helpers.
mod response;
#[allow(dead_code)] // Includes client-side helpers.
mod status;
#[allow(dead_code)] // Includes client-side helpers.
mod timeout;
mod trace;
mod util;

pub use extensions::GrpcMethod;
pub use request::{CancellationHandle, IntoRequest, IntoStreamingRequest, Request};
pub use response::Response;
pub use status::{Code, ConnectError, Status, TimeoutExpired};

/// A boxed error, as used by tonic.
pub type BoxError = Box<dyn std::error::Error + Send + Sync + 'static>;
