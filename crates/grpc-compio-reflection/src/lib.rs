//! gRPC [server reflection] for grpc-compio, in both the current
//! `grpc.reflection.v1` and the deprecated `grpc.reflection.v1alpha`
//! flavours. With it, tools like `grpcurl` and `grpc_cli` can find out what
//! a server offers without having its `.proto` files.
//!
//! Hand the encoded `FileDescriptorSet` of every service you serve to a
//! [`server::Builder`]. Building indexes them once into a
//! [`server::Reflection`], which is `Send + Sync`; each slot then adds the
//! servers it makes:
//!
//! ```no_run
//! use grpc_compio::server::Server;
//! use grpc_compio_reflection::server::Builder;
//!
//! # async fn serve_one_slot() -> Result<(), Box<dyn std::error::Error>> {
//! let reflection = Builder::configure()
//!     .register_encoded_file_descriptor_set(grpc_compio_health::pb::FILE_DESCRIPTOR_SET)
//!     .build()?;
//!
//! Server::builder().listen("[::1]:50051".parse()?)
//!     .add_service(reflection.v1())
//!     .add_service(reflection.v1alpha())
//!     .serve()
//!     .await?;
//! # Ok(())
//! # }
//! ```
//!
//! A file is answered together with every file it imports, directly or
//! indirectly, except those the same call already received. When a lookup
//! finds nothing, the answer is an `ErrorResponse` with `NOT_FOUND` and the
//! call stays open for further requests.
//!
//! [server reflection]: https://github.com/grpc/grpc/blob/master/doc/server-reflection.md

#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

pub mod pb;
#[cfg(feature = "server")]
pub mod server;
