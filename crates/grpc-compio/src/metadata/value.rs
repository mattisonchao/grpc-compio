use std::cmp::Ordering;
use std::error::Error;
use std::fmt;
use std::hash::{Hash, Hasher};
use std::marker::PhantomData;
use std::str::FromStr;

use bytes::Bytes;
use http::header::HeaderValue;

use super::encoding::{
    Ascii, Binary, InvalidMetadataValue, InvalidMetadataValueBytes, ValueEncoding,
};
use super::key::MetadataKey;

/// The value of one metadata entry, as stored in a
/// [`MetadataMap`](super::MetadataMap).
///
/// The type parameter says whether this is a text value ([`Ascii`]) or a
/// binary one ([`Binary`]). A binary value is kept in its base64 wire form
/// and decoded on demand.
#[derive(Clone)]
#[repr(transparent)]
pub struct MetadataValue<VE: ValueEncoding> {
    // Must stay the only non-zero-sized field: references to a `HeaderValue`
    // are reinterpreted as references to `Self` below.
    wire: HeaderValue,
    encoding: PhantomData<VE>,
}

/// Returned by [`MetadataValue::to_str`] when the value holds bytes that
/// are not visible ASCII.
#[derive(Debug)]
pub struct ToStrError {
    _private: (),
}

/// A text metadata value.
pub type AsciiMetadataValue = MetadataValue<Ascii>;
/// A binary metadata value.
pub type BinaryMetadataValue = MetadataValue<Binary>;

impl<VE: ValueEncoding> MetadataValue<VE> {
    fn from_wire(wire: HeaderValue) -> Self {
        MetadataValue {
            wire,
            encoding: PhantomData,
        }
    }

    /// Builds a value from a string constant that is already in wire form.
    ///
    /// For a text value the string is the value itself. For a binary value
    /// it is the base64 form, with or without padding.
    ///
    /// # Panics
    ///
    /// Panics if the string is not allowed in a header or, for a binary
    /// value, is not base64.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// let text = AsciiMetadataValue::from_static("gzip");
    /// assert_eq!(text, "gzip");
    ///
    /// let binary = BinaryMetadataValue::from_static("AQID");
    /// assert_eq!(binary, [1u8, 2, 3].as_slice());
    /// ```
    #[inline]
    pub fn from_static(src: &'static str) -> Self {
        Self::from_wire(VE::wire_from_static(src))
    }

    /// Builds a value from bytes already in wire form, without checking them.
    ///
    /// # Safety
    ///
    /// `src` must be a legal header value, and for a binary value it should
    /// be base64. Nothing else is checked; a value that breaks these rules
    /// may be rejected or misread by the peer.
    #[inline]
    #[allow(unsafe_code)]
    pub unsafe fn from_shared_unchecked(src: Bytes) -> Self {
        // SAFETY: the caller promises `src` holds legal header bytes.
        Self::from_wire(unsafe { HeaderValue::from_maybe_shared_unchecked(src) })
    }

    /// Reports whether the value is empty. A binary value made only of
    /// padding counts as empty.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// assert!(AsciiMetadataValue::from_static("").is_empty());
    /// assert!(BinaryMetadataValue::from_bytes(b"").is_empty());
    /// assert!(!BinaryMetadataValue::from_bytes(b"\0").is_empty());
    /// ```
    #[inline]
    pub fn is_empty(&self) -> bool {
        VE::wire_is_empty(self.wire.as_bytes())
    }

    /// Returns the value's bytes, decoding base64 for a binary value.
    ///
    /// Fails only for a binary value whose wire form is not base64, which
    /// can happen with values received from a peer.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// let value = BinaryMetadataValue::from_bytes(b"\x00\xff");
    /// assert_eq!(&value.to_bytes().unwrap()[..], b"\x00\xff");
    /// ```
    #[inline]
    pub fn to_bytes(&self) -> Result<Bytes, InvalidMetadataValueBytes> {
        VE::unwire(self.wire.as_bytes())
    }

    /// Marks the value as sensitive (or not). Sensitive values are hidden
    /// from `Debug` output and are never added to the HPACK compression
    /// table.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// let mut token = AsciiMetadataValue::from_static("Bearer secret");
    /// token.set_sensitive(true);
    /// assert!(token.is_sensitive());
    /// assert_eq!(format!("{token:?}"), "Sensitive");
    /// ```
    #[inline]
    pub fn set_sensitive(&mut self, val: bool) {
        self.wire.set_sensitive(val);
    }

    /// Reports whether the value is marked sensitive.
    #[inline]
    pub fn is_sensitive(&self) -> bool {
        self.wire.is_sensitive()
    }

    /// Returns the bytes as they go on the wire: the text itself for a text
    /// value, the base64 form for a binary one.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// let value = BinaryMetadataValue::from_bytes(b"hi");
    /// assert_eq!(value.as_encoded_bytes(), b"aGk");
    /// ```
    #[inline]
    pub fn as_encoded_bytes(&self) -> &[u8] {
        self.wire.as_bytes()
    }

    /// Unwraps the header value that goes on the wire.
    #[inline]
    pub(crate) fn into_header_value(self) -> HeaderValue {
        self.wire
    }

    /// Wraps a header value without checking it against the encoding.
    #[inline]
    pub(crate) fn unchecked_from_header_value(value: HeaderValue) -> Self {
        Self::from_wire(value)
    }

    /// Views a header value as a metadata value without checking it.
    #[inline]
    #[allow(unsafe_code)]
    pub(crate) fn unchecked_from_header_value_ref(header_value: &HeaderValue) -> &Self {
        // SAFETY: `Self` is `repr(transparent)` over `HeaderValue` (the other
        // field is zero-sized), so both types share one layout.
        unsafe { &*(header_value as *const HeaderValue as *const Self) }
    }

    /// Mutable form of [`unchecked_from_header_value_ref`](Self::unchecked_from_header_value_ref).
    #[inline]
    #[allow(unsafe_code)]
    pub(crate) fn unchecked_from_mut_header_value_ref(header_value: &mut HeaderValue) -> &mut Self {
        // SAFETY: as above; the layouts match.
        unsafe { &mut *(header_value as *mut HeaderValue as *mut Self) }
    }
}

impl MetadataValue<Ascii> {
    /// Makes a text value holding a key's name.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// let key = AsciiMetadataKey::from_static("x-request-id");
    /// assert_eq!(AsciiMetadataValue::from_key(key), "x-request-id");
    /// ```
    #[inline]
    pub fn from_key<KeyVE: ValueEncoding>(key: MetadataKey<KeyVE>) -> Self {
        // A key's name is always a legal header value.
        Self::from_wire(HeaderValue::from_str(key.as_str()).expect("key names are header-safe"))
    }

    /// Returns the length of the value in bytes.
    #[inline]
    pub fn len(&self) -> usize {
        self.wire.len()
    }

    /// Returns the value as a string slice if it is visible ASCII only.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// let plain = AsciiMetadataValue::from_static("deflate");
    /// assert_eq!(plain.to_str().unwrap(), "deflate");
    ///
    /// let latin1 = AsciiMetadataValue::try_from(b"caf\xe9").unwrap();
    /// assert!(latin1.to_str().is_err());
    /// ```
    #[inline]
    pub fn to_str(&self) -> Result<&str, ToStrError> {
        self.wire.to_str().map_err(|_| ToStrError::new())
    }

    /// Returns the raw bytes of the value.
    #[inline]
    pub fn as_bytes(&self) -> &[u8] {
        self.wire.as_bytes()
    }
}

impl MetadataValue<Binary> {
    /// Makes a binary value from any bytes.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// let value = BinaryMetadataValue::from_bytes(&[0xde, 0xad]);
    /// assert_eq!(value, [0xde, 0xad].as_slice());
    /// ```
    #[inline]
    pub fn from_bytes(src: &[u8]) -> Self {
        Self::from_wire(Binary::wire_from_slice(src).expect("base64 text is header-safe"))
    }
}

// ----- errors -----

impl ToStrError {
    pub(crate) fn new() -> Self {
        ToStrError { _private: () }
    }
}

impl fmt::Display for ToStrError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("metadata value holds bytes that are not visible ASCII")
    }
}

impl Error for ToStrError {}

mod cmp;
mod convert;

#[cfg(test)]
mod tests;
