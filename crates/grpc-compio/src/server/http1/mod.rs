//! HTTP/1.1 on the server, served by hyper: requests that an
//! [`HttpAdapter`] translates into calls, such as grpc-web from browsers
//! ([`Server::accept_http1`]), and the requests of an
//! [`HttpServer`](crate::server::HttpServer); one at a time per connection.
//!
//! [`Server::accept_http1`]: crate::server::Server::accept_http1
//! [`HttpAdapter`]: crate::server::HttpAdapter

mod connection;
mod exchange;
mod exchanges;
mod sniff;
mod watched;

pub(crate) use self::connection::{Peer, request_uri, serve, serve_with};
pub(crate) use self::exchanges::{Exchanges, Flight};
pub(crate) use self::sniff::{Prefixed, Protocol, sniff};
