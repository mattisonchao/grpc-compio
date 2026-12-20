//! Typed gRPC rich error details for grpc-compio: the standard
//! `google.rpc` error details of [`error_details.proto`] (`BadRequest`,
//! `RetryInfo`, `ErrorInfo`, ...) carried in a status, as tonic-types does
//! for tonic.
//!
//! The details travel as an encoded `google.rpc.Status` in the status's
//! details, sent in the `grpc-status-details-bin` trailer, so every gRPC
//! implementation that reads rich errors (gRPC C++, grpc-go, grpc-java,
//! tonic) reads them too.
//!
//! A server answers with details through [`StatusExt`]'s writers, and a
//! client reads them back with its readers:
//!
//! ```
//! use grpc_compio::{Code, Status};
//! use grpc_compio_types::{ErrorDetails, StatusExt};
//!
//! // In a handler:
//! let mut details = ErrorDetails::with_bad_request_violation("email", "not an address");
//! details.set_localized_message("en-US", "Please enter a valid email address.");
//! let status = Status::with_error_details(Code::InvalidArgument, "invalid request", details);
//!
//! // On the client, from the call's error:
//! match status.check_error_details() {
//!     Ok(details) => {
//!         if let Some(bad_request) = details.bad_request() {
//!             assert_eq!(bad_request.field_violations[0].field, "email");
//!         }
//!     }
//!     Err(err) => eprintln!("details that don't decode: {err}"),
//! }
//! ```
//!
//! - [`ErrorDetails`] holds at most one detail of each standard type, and
//!   [`ErrorDetail`] is one detail; the `_vec` writers and readers keep a
//!   list in its order. A detail of a type this crate doesn't know comes
//!   back as [`ErrorDetail::Unknown`], as it came.
//! - The readers that start with `check_` fail with [`DetailsError`] on
//!   details that don't decode; the others skip them. A status without
//!   details reads as empty, not as an error.
//! - As in gRPC C++, the `google.rpc.Status` a writer encodes carries the
//!   status's own code and message.
//! - [`RpcStatusExt`] has the same readers on a decoded [`pb::Status`].
//!
//! [`error_details.proto`]: https://github.com/googleapis/googleapis/blob/master/google/rpc/error_details.proto

#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod detail;
mod details;
mod error;
mod ext;
pub mod pb;

pub use detail::ErrorDetail;
pub use details::ErrorDetails;
pub use error::DetailsError;
pub use ext::{RpcStatusExt, StatusExt};
