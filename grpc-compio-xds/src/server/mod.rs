//! xDS-enabled servers ([gRFC A36]): the listener of a serving address
//! from the management server, its filter chains, TLS (gRFC A29) and HTTP
//! filters (RBAC, gRFC A41; the router).
//!
//! [gRFC A36]: https://github.com/grpc/proposal/blob/master/A36-xds-for-servers.md

pub mod chain;
pub mod listener;
pub mod rbac;
