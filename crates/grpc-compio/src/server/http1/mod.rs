//! HTTP/1.1 on the server ([`Server::accept_http1`]), served by hyper:
//! requests that an [`HttpAdapter`] translates into calls, such as grpc-web
//! from browsers, one at a time per connection.
//!
//! [`Server::accept_http1`]: crate::server::Server::accept_http1
//! [`HttpAdapter`]: crate::server::HttpAdapter

mod connection;
mod exchange;
mod exchanges;
mod sniff;
mod watched;

pub(crate) use self::connection::{Peer, serve};
pub(crate) use self::sniff::{Prefixed, Protocol, sniff};
