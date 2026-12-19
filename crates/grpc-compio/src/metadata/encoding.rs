//! The two flavours of gRPC metadata.
//!
//! gRPC carries custom metadata in HTTP/2 headers. Entries whose name ends
//! in `-bin` hold arbitrary bytes that travel base64-encoded; every other
//! entry holds printable text that travels unchanged. The marker types here
//! select which of the two rules a key or value follows.

use std::error::Error;
use std::fmt;
use std::hash::{Hash, Hasher};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD_NO_PAD;
use bytes::Bytes;
use http::HeaderValue;

/// Suffix that marks a metadata name as carrying binary data.
const BINARY_NAME_SUFFIX: &str = "-bin";

mod sealed {
    pub trait Sealed {}
}

/// The rules for one flavour of metadata. Only [`Ascii`] and [`Binary`]
/// implement it.
pub trait ValueEncoding: Clone + Eq + Hash + sealed::Sealed {
    /// Reports whether `key` names an entry of this flavour.
    fn is_valid_key(key: &str) -> bool;

    /// Turns caller-supplied bytes into the header value sent on the wire.
    #[doc(hidden)]
    fn wire_from_slice(raw: &[u8]) -> Result<HeaderValue, InvalidMetadataValueBytes>;

    /// Like [`wire_from_slice`](Self::wire_from_slice), reusing `raw` when
    /// it can be stored as is.
    #[doc(hidden)]
    fn wire_from_bytes(raw: Bytes) -> Result<HeaderValue, InvalidMetadataValueBytes>;

    /// Wraps text that is already in wire form. Panics if it is not valid.
    #[doc(hidden)]
    fn wire_from_static(wire: &'static str) -> HeaderValue;

    /// Recovers the caller-level bytes from the wire form.
    #[doc(hidden)]
    fn unwire(wire: &[u8]) -> Result<Bytes, InvalidMetadataValueBytes>;

    /// Reports whether the wire form stands for an empty value.
    #[doc(hidden)]
    fn wire_is_empty(wire: &[u8]) -> bool;

    /// Compares two wire forms by the value they stand for.
    #[doc(hidden)]
    fn wire_eq(left: &[u8], right: &[u8]) -> bool;

    /// Compares a wire form with caller-level bytes.
    #[doc(hidden)]
    fn wire_eq_raw(wire: &[u8], raw: &[u8]) -> bool;

    /// Feeds the value a wire form stands for into `state`, consistently
    /// with [`wire_eq`](Self::wire_eq).
    #[doc(hidden)]
    fn wire_hash<H: Hasher>(wire: &[u8], state: &mut H);

    /// Writes a human-readable form of `value`.
    #[doc(hidden)]
    fn wire_debug(value: &HeaderValue, f: &mut fmt::Formatter<'_>) -> fmt::Result;
}

/// Marker for text metadata: values are visible ASCII and are sent as they
/// are; names must not end in `-bin`.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub enum Ascii {}

/// Marker for binary metadata: values are arbitrary bytes, sent
/// base64-encoded; names must end in `-bin`.
#[derive(Clone, Debug, Eq, PartialEq, Hash)]
pub enum Binary {}

impl sealed::Sealed for Ascii {}

impl ValueEncoding for Ascii {
    fn is_valid_key(key: &str) -> bool {
        !key.ends_with(BINARY_NAME_SUFFIX)
    }

    fn wire_from_slice(raw: &[u8]) -> Result<HeaderValue, InvalidMetadataValueBytes> {
        HeaderValue::from_bytes(raw).map_err(|_| InvalidMetadataValueBytes::new())
    }

    fn wire_from_bytes(raw: Bytes) -> Result<HeaderValue, InvalidMetadataValueBytes> {
        HeaderValue::from_maybe_shared(raw).map_err(|_| InvalidMetadataValueBytes::new())
    }

    fn wire_from_static(wire: &'static str) -> HeaderValue {
        HeaderValue::from_static(wire)
    }

    fn unwire(wire: &[u8]) -> Result<Bytes, InvalidMetadataValueBytes> {
        Ok(Bytes::copy_from_slice(wire))
    }

    fn wire_is_empty(wire: &[u8]) -> bool {
        wire.is_empty()
    }

    fn wire_eq(left: &[u8], right: &[u8]) -> bool {
        left == right
    }

    fn wire_eq_raw(wire: &[u8], raw: &[u8]) -> bool {
        wire == raw
    }

    fn wire_hash<H: Hasher>(wire: &[u8], state: &mut H) {
        wire.hash(state);
    }

    fn wire_debug(value: &HeaderValue, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(value, f)
    }
}

/// Strips the optional `=` padding so padded and unpadded input decode alike.
fn without_padding(wire: &[u8]) -> &[u8] {
    let end = wire
        .iter()
        .rposition(|&b| b != b'=')
        .map_or(0, |last| last + 1);
    &wire[..end]
}

impl sealed::Sealed for Binary {}

impl ValueEncoding for Binary {
    fn is_valid_key(key: &str) -> bool {
        key.ends_with(BINARY_NAME_SUFFIX)
    }

    fn wire_from_slice(raw: &[u8]) -> Result<HeaderValue, InvalidMetadataValueBytes> {
        // Senders emit unpadded base64; its alphabet is always a legal header value.
        let text = STANDARD_NO_PAD.encode(raw);
        HeaderValue::from_maybe_shared(Bytes::from(text))
            .map_err(|_| InvalidMetadataValueBytes::new())
    }

    fn wire_from_bytes(raw: Bytes) -> Result<HeaderValue, InvalidMetadataValueBytes> {
        Self::wire_from_slice(&raw)
    }

    fn wire_from_static(wire: &'static str) -> HeaderValue {
        if Self::unwire(wire.as_bytes()).is_err() {
            panic!("binary metadata value {wire:?} is not base64");
        }
        HeaderValue::from_static(wire)
    }

    fn unwire(wire: &[u8]) -> Result<Bytes, InvalidMetadataValueBytes> {
        STANDARD_NO_PAD
            .decode(without_padding(wire))
            .map(Bytes::from)
            .map_err(|_| InvalidMetadataValueBytes::new())
    }

    fn wire_is_empty(wire: &[u8]) -> bool {
        without_padding(wire).is_empty()
    }

    fn wire_eq(left: &[u8], right: &[u8]) -> bool {
        // Undecodable values all compare equal to each other and to nothing else.
        match (Self::unwire(left), Self::unwire(right)) {
            (Ok(l), Ok(r)) => l == r,
            (Err(_), Err(_)) => true,
            _ => false,
        }
    }

    fn wire_eq_raw(wire: &[u8], raw: &[u8]) -> bool {
        Self::unwire(wire).is_ok_and(|decoded| decoded == raw)
    }

    fn wire_hash<H: Hasher>(wire: &[u8], state: &mut H) {
        match Self::unwire(wire) {
            Ok(decoded) => {
                state.write_u8(1);
                decoded.hash(state);
            }
            Err(_) => state.write_u8(0),
        }
    }

    fn wire_debug(value: &HeaderValue, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if value.is_sensitive() {
            return f.write_str("Sensitive");
        }
        match Self::unwire(value.as_bytes()) {
            Ok(decoded) => fmt::Debug::fmt(&decoded, f),
            Err(_) => fmt::Debug::fmt(value, f),
        }
    }
}

/// The text given for a metadata value is not allowed in a header.
#[derive(Debug, Hash)]
pub struct InvalidMetadataValue {
    _private: (),
}

impl InvalidMetadataValue {
    pub(crate) fn new() -> Self {
        InvalidMetadataValue { _private: () }
    }
}

impl fmt::Display for InvalidMetadataValue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid gRPC metadata value")
    }
}

impl Error for InvalidMetadataValue {}

/// The bytes given for a metadata value cannot be used: they are not
/// allowed in a header, or they are not valid base64.
#[derive(Debug, Hash)]
pub struct InvalidMetadataValueBytes(InvalidMetadataValue);

impl InvalidMetadataValueBytes {
    pub(crate) fn new() -> Self {
        InvalidMetadataValueBytes(InvalidMetadataValue::new())
    }
}

impl fmt::Display for InvalidMetadataValueBytes {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl Error for InvalidMetadataValueBytes {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_split_by_the_bin_suffix() {
        for name in ["user-agent", "x-trace", "bin", "x-binary"] {
            assert!(Ascii::is_valid_key(name), "{name}");
            assert!(!Binary::is_valid_key(name), "{name}");
        }
        for name in ["x-trace-bin", "-bin", "a-b-bin"] {
            assert!(!Ascii::is_valid_key(name), "{name}");
            assert!(Binary::is_valid_key(name), "{name}");
        }
    }

    #[test]
    fn binary_round_trips_through_unpadded_base64() {
        let wire = Binary::wire_from_slice(&[0, 1, 2, 0xfe, 0xff]).unwrap();
        assert_eq!(wire.as_bytes(), b"AAEC/v8");
        assert_eq!(
            &Binary::unwire(wire.as_bytes()).unwrap()[..],
            &[0, 1, 2, 0xfe, 0xff]
        );
    }

    #[test]
    fn binary_decoding_accepts_padding() {
        assert_eq!(&Binary::unwire(b"eHk=").unwrap()[..], b"xy");
        assert_eq!(&Binary::unwire(b"eHk").unwrap()[..], b"xy");
        assert!(Binary::unwire(b"e!k").is_err());
    }

    #[test]
    fn ascii_rejects_control_bytes() {
        assert!(Ascii::wire_from_slice(b"line\nbreak").is_err());
        assert!(Ascii::wire_from_slice(b"fine text").is_ok());
    }

    #[test]
    #[should_panic(expected = "not base64")]
    fn binary_static_value_must_decode() {
        Binary::wire_from_static("**");
    }
}
