//! xDS-enabled servers ([gRFC A36]): the listener of a serving address
//! from the management server, its filter chains, TLS (gRFC A29) and HTTP
//! filters (RBAC, gRFC A41; the router).
//!
//! [gRFC A36]: https://github.com/grpc/proposal/blob/master/A36-xds-for-servers.md

pub(crate) mod certs;
pub mod chain;
pub(crate) mod filter;
pub mod listener;
pub mod rbac;
mod serve;
pub mod state;

pub use serve::{DEFAULT_DRAIN_GRACE, XdsServer, XdsServerError};
pub use state::ServingStatus;
