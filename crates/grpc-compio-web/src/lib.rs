//! grpc-web for grpc-compio servers: browsers call gRPC services directly,
//! over HTTP/1.1 or HTTP/2, without a proxy.
//!
//! [`GrpcWebLayer`] is an [`HttpAdapter`](grpc_compio::server::HttpAdapter):
//! it turns grpc-web and grpc-web-text requests into gRPC calls and their
//! responses back, and answers CORS preflights ([`Cors`]). Services don't
//! change.
//!
//! ```no_run
//! use grpc_compio::server::Server;
//! use grpc_compio_web::GrpcWebLayer;
//!
//! # async fn run<S>(greeter: S) -> Result<(), grpc_compio::transport::Error>
//! # where S: grpc_compio::server::Service + grpc_compio::server::NamedService {
//! Server::builder().listen("[::]:8080".parse().unwrap())
//!     .accept_http1(true)
//!     .http_adapter(GrpcWebLayer::new())
//!     .add_service(greeter)
//!     .serve()
//!     .await
//! # }
//! ```
//!
//! The protocol is gRPC's [PROTOCOL-WEB]: unary and server-streaming
//! calls (browsers can't stream requests), trailers in the body.
//!
//! [PROTOCOL-WEB]: https://github.com/grpc/grpc/blob/master/doc/PROTOCOL-WEB.md

#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod content_type;
mod cors;
mod layer;
mod translator;

pub use self::cors::Cors;
pub use self::layer::GrpcWebLayer;
