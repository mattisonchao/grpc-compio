use std::borrow::Borrow;
use std::error::Error;
use std::fmt;
use std::marker::PhantomData;
use std::str::FromStr;

use bytes::Bytes;
use http::header::HeaderName;

use super::encoding::{Ascii, Binary, ValueEncoding};

/// The name of a metadata entry.
///
/// Names are lowercase header names. The type parameter fixes which kind of
/// value the name may carry: names of [`Binary`] entries end in `-bin`,
/// names of [`Ascii`] entries do not.
#[derive(Clone, Eq, PartialEq, Hash)]
#[repr(transparent)]
pub struct MetadataKey<VE: ValueEncoding> {
    // Must stay the only non-zero-sized field: references to a `HeaderName`
    // are reinterpreted as references to `Self` below.
    name: HeaderName,
    encoding: PhantomData<VE>,
}

/// Returned when bytes are not a valid metadata name for the requested
/// kind of entry.
#[derive(Debug, Default)]
pub struct InvalidMetadataKey {
    _private: (),
}

/// The name of a text entry.
pub type AsciiMetadataKey = MetadataKey<Ascii>;
/// The name of a binary (`-bin`) entry.
pub type BinaryMetadataKey = MetadataKey<Binary>;

impl<VE: ValueEncoding> MetadataKey<VE> {
    fn from_name(name: HeaderName) -> Self {
        MetadataKey {
            name,
            encoding: PhantomData,
        }
    }

    /// Parses a name. Uppercase letters are folded to lowercase.
    ///
    /// Fails if the bytes are not a valid header name, or if the `-bin`
    /// suffix does not match the kind of entry.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// let key = AsciiMetadataKey::from_bytes(b"X-Request-Id").unwrap();
    /// assert_eq!(key.as_str(), "x-request-id");
    ///
    /// assert!(AsciiMetadataKey::from_bytes(b"trace-bin").is_err());
    /// assert!(BinaryMetadataKey::from_bytes(b"trace-bin").is_ok());
    /// assert!(BinaryMetadataKey::from_bytes(b"has space-bin").is_err());
    /// ```
    pub fn from_bytes(src: &[u8]) -> Result<Self, InvalidMetadataKey> {
        match HeaderName::from_bytes(src) {
            Ok(name) if VE::is_valid_key(name.as_str()) => Ok(Self::from_name(name)),
            _ => Err(InvalidMetadataKey::new()),
        }
    }

    /// Makes a key from a string constant, without allocating.
    ///
    /// # Panics
    ///
    /// Panics if `src` is not a valid lowercase header name, or if the
    /// `-bin` suffix does not match the kind of entry.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// let key = BinaryMetadataKey::from_static("checksum-bin");
    /// assert_eq!(key, "checksum-bin");
    /// ```
    ///
    /// ```should_panic
    /// # use grpc_compio::metadata::*;
    /// let wrong_kind = AsciiMetadataKey::from_static("checksum-bin");
    /// ```
    pub fn from_static(src: &'static str) -> Self {
        let name = HeaderName::from_static(src);
        assert!(
            VE::is_valid_key(name.as_str()),
            "metadata key {src:?} does not fit this kind of entry"
        );
        Self::from_name(name)
    }

    /// Returns the name as a string slice.
    #[inline]
    pub fn as_str(&self) -> &str {
        self.name.as_str()
    }

    /// Views a header name as a metadata key without checking the suffix.
    #[inline]
    #[allow(unsafe_code)]
    pub(crate) fn unchecked_from_header_name_ref(header_name: &HeaderName) -> &Self {
        // SAFETY: `Self` is `repr(transparent)` over `HeaderName` (the other
        // field is zero-sized), so both types share one layout.
        unsafe { &*(header_name as *const HeaderName as *const Self) }
    }

    /// Wraps a header name without checking the suffix.
    #[inline]
    pub(crate) fn unchecked_from_header_name(name: HeaderName) -> Self {
        Self::from_name(name)
    }

    /// Unwraps the underlying header name.
    #[inline]
    pub(crate) fn into_header_name(self) -> HeaderName {
        self.name
    }

    /// Borrows the underlying header name.
    #[inline]
    pub(crate) fn as_header_name(&self) -> &HeaderName {
        &self.name
    }
}

impl<VE: ValueEncoding> FromStr for MetadataKey<VE> {
    type Err = InvalidMetadataKey;

    fn from_str(s: &str) -> Result<Self, InvalidMetadataKey> {
        Self::from_bytes(s.as_bytes())
    }
}

impl<VE: ValueEncoding> AsRef<str> for MetadataKey<VE> {
    fn as_ref(&self) -> &str {
        self.as_str()
    }
}

impl<VE: ValueEncoding> AsRef<[u8]> for MetadataKey<VE> {
    fn as_ref(&self) -> &[u8] {
        self.as_str().as_bytes()
    }
}

impl<VE: ValueEncoding> Borrow<str> for MetadataKey<VE> {
    fn borrow(&self) -> &str {
        self.as_str()
    }
}

impl<VE: ValueEncoding> fmt::Debug for MetadataKey<VE> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(self.as_str(), f)
    }
}

impl<VE: ValueEncoding> fmt::Display for MetadataKey<VE> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl<'a, VE: ValueEncoding> From<&'a MetadataKey<VE>> for MetadataKey<VE> {
    fn from(key: &'a MetadataKey<VE>) -> Self {
        key.clone()
    }
}

impl<VE: ValueEncoding> From<MetadataKey<VE>> for Bytes {
    #[inline]
    fn from(key: MetadataKey<VE>) -> Bytes {
        Bytes::copy_from_slice(key.as_str().as_bytes())
    }
}

impl<'a, VE: ValueEncoding> PartialEq<&'a MetadataKey<VE>> for MetadataKey<VE> {
    #[inline]
    fn eq(&self, other: &&'a MetadataKey<VE>) -> bool {
        self == *other
    }
}

impl<VE: ValueEncoding> PartialEq<MetadataKey<VE>> for &MetadataKey<VE> {
    #[inline]
    fn eq(&self, other: &MetadataKey<VE>) -> bool {
        *self == other
    }
}

/// Compares with a string the way header names compare: ASCII case is
/// ignored.
///
/// ```
/// # use grpc_compio::metadata::*;
/// let key = AsciiMetadataKey::from_static("x-tenant");
/// assert!(key == *"X-Tenant");
/// assert!(key != *"x-tenant-id");
/// ```
impl<VE: ValueEncoding> PartialEq<str> for MetadataKey<VE> {
    #[inline]
    fn eq(&self, other: &str) -> bool {
        self.name == *other
    }
}

/// See the comparison of a key with `str`.
impl<VE: ValueEncoding> PartialEq<MetadataKey<VE>> for str {
    #[inline]
    fn eq(&self, other: &MetadataKey<VE>) -> bool {
        other == self
    }
}

/// See the comparison of a key with `str`.
impl<'a, VE: ValueEncoding> PartialEq<&'a str> for MetadataKey<VE> {
    #[inline]
    fn eq(&self, other: &&'a str) -> bool {
        *self == **other
    }
}

/// See the comparison of a key with `str`.
impl<VE: ValueEncoding> PartialEq<MetadataKey<VE>> for &str {
    #[inline]
    fn eq(&self, other: &MetadataKey<VE>) -> bool {
        *other == **self
    }
}

impl InvalidMetadataKey {
    /// Makes a new error value.
    pub fn new() -> InvalidMetadataKey {
        InvalidMetadataKey { _private: () }
    }
}

impl fmt::Display for InvalidMetadataKey {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("invalid gRPC metadata key")
    }
}

impl Error for InvalidMetadataKey {}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn text_keys_reject_bad_names_and_the_bin_suffix() {
        for bad in [&b""[..], b"\x80", b"a:b", b"tab\tname", b"blob-bin"] {
            assert!(AsciiMetadataKey::from_bytes(bad).is_err(), "{bad:?}");
        }
        let key = AsciiMetadataKey::from_bytes(b"blob").unwrap();
        assert_eq!(key.as_str(), "blob");
    }

    #[test]
    fn binary_keys_need_the_bin_suffix() {
        for bad in [&b""[..], b"\x80-bin", b"blob", b"blob-binary"] {
            assert!(BinaryMetadataKey::from_bytes(bad).is_err(), "{bad:?}");
        }
        let key = BinaryMetadataKey::from_bytes(b"Blob-Bin").unwrap();
        assert_eq!(key.as_str(), "blob-bin");
    }

    #[test]
    fn parsing_and_display_agree() {
        let key: AsciiMetadataKey = "x-zone".parse().unwrap();
        assert_eq!(key.to_string(), "x-zone");
        assert_eq!(format!("{key:?}"), "\"x-zone\"");
        assert_eq!(Bytes::from(key.clone()), Bytes::from_static(b"x-zone"));
        assert_eq!(AsciiMetadataKey::from(&key), key);
        assert!("x-zone" == key);
        let by_ref = &key;
        assert!(by_ref == key);
        assert!(key == by_ref);
    }

    #[test]
    #[should_panic]
    fn static_binary_key_needs_suffix() {
        BinaryMetadataKey::from_static("plain");
    }

    #[test]
    fn errors_are_printable() {
        let err = "bad key".parse::<AsciiMetadataKey>().unwrap_err();
        assert!(!err.to_string().is_empty());
    }
}
