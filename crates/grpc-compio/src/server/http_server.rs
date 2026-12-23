//! [`HttpServer`]: plain HTTP/1.1 services, such as `/metrics` or a status
//! page, beside the gRPC servers of a slot, on hyper.
//!
//! A server serves the [`HttpService`]s added at a path, and checks every
//! request first with the same `authenticate` value a gRPC
//! [`Server`](crate::server::Server) takes. It accepts connections as
//! `Server` does (limits, TLS, the connection gate, shutdown), on its own
//! port.

mod auth;
mod body;
mod builder;
mod exchange;
mod request_ext;
mod routes;
mod serve;
mod service;

pub use self::body::{HttpBody, HttpBodyError};
pub use self::builder::HttpServer;
pub(in crate::server) use self::exchange::serve_connection;
pub use self::request_ext::HttpRequestExt;
pub(in crate::server) use self::routes::HttpRoutes;
pub use self::service::HttpService;

#[cfg(test)]
mod tests;
