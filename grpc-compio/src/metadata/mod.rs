//! Custom metadata sent with gRPC calls.
//!
//! Metadata is a list of name/value pairs carried in HTTP/2 headers and
//! trailers. Names ending in `-bin` carry binary values, which travel
//! base64-encoded; all other names carry printable text. [`MetadataMap`]
//! holds both kinds, and [`MetadataKey`] and [`MetadataValue`] are tagged
//! with [`Ascii`] or [`Binary`] so the two cannot be mixed up.

mod encoding;
mod key;
mod map;
mod value;

pub use self::encoding::{Ascii, Binary};
pub use self::key::{AsciiMetadataKey, BinaryMetadataKey, MetadataKey};
pub use self::map::{
    Entry, GetAll, Iter, IterMut, KeyAndMutValueRef, KeyAndValueRef, KeyRef, Keys, MetadataMap,
    OccupiedEntry, VacantEntry, ValueDrain, ValueIter, ValueRef, ValueRefMut, Values, ValuesMut,
};
pub use self::value::{AsciiMetadataValue, BinaryMetadataValue, MetadataValue};

pub(crate) use self::map::GRPC_TIMEOUT_HEADER;

use http::HeaderValue;

/// The `content-type` header value of a gRPC call.
pub const GRPC_CONTENT_TYPE: HeaderValue = HeaderValue::from_static("application/grpc");

/// Errors from building metadata names and values.
pub mod errors {
    pub use super::encoding::{InvalidMetadataValue, InvalidMetadataValueBytes};
    pub use super::key::InvalidMetadataKey;
    pub use super::value::ToStrError;
}
