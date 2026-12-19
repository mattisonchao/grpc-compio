/*
 *
 * Copyright 2025 gRPC authors.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to
 * deal in the Software without restriction, including without limitation the
 * rights to use, copy, modify, merge, publish, distribute, sublicense, and/or
 * sell copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
 * FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
 * IN THE SOFTWARE.
 *
 */

// Adapted from tonic-reflection 0.14.11 `src/lib.rs` for grpc-compio.

//! The [gRPC server reflection service] (`grpc.reflection.v1` and the
//! older `grpc.reflection.v1alpha`) for grpc-compio, so tools such as
//! grpcurl can discover the services a server serves.
//!
//! Register the encoded `FileDescriptorSet` of each service with the
//! [`Builder`](server::Builder), build a [`Reflection`](server::Reflection)
//! once, and add its servers on each core:
//!
//! ```no_run
//! use grpc_compio::transport::Server;
//! use grpc_compio_reflection::server::Builder;
//!
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let reflection = Builder::configure()
//!     .register_encoded_file_descriptor_set(grpc_compio_health::pb::FILE_DESCRIPTOR_SET)
//!     .build()?;
//!
//! // On each core:
//! Server::builder()
//!     .add_service(reflection.v1())
//!     .add_service(reflection.v1alpha())
//!     .serve("127.0.0.1:50051".parse()?)
//!     .await?;
//! # Ok(())
//! # }
//! ```
//!
//! A file is served with the files it imports that the call hasn't sent
//! yet. A lookup that fails answers an `ErrorResponse` with `NOT_FOUND` and
//! the call goes on.
//!
//! [gRPC server reflection service]: https://github.com/grpc/grpc/blob/master/doc/server-reflection.md

pub mod pb;
pub mod server;
