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

// ----- conversions into a value -----

/// Checks text bytes, or base64-encodes binary bytes.
impl<VE: ValueEncoding> TryFrom<&[u8]> for MetadataValue<VE> {
    type Error = InvalidMetadataValueBytes;

    #[inline]
    fn try_from(src: &[u8]) -> Result<Self, Self::Error> {
        VE::wire_from_slice(src).map(Self::from_wire)
    }
}

/// Same as the conversion from `&[u8]`.
impl<VE: ValueEncoding, const N: usize> TryFrom<&[u8; N]> for MetadataValue<VE> {
    type Error = InvalidMetadataValueBytes;

    #[inline]
    fn try_from(src: &[u8; N]) -> Result<Self, Self::Error> {
        Self::try_from(src.as_slice())
    }
}

/// Same as the conversion from `&[u8]`, reusing the buffer when possible.
impl<VE: ValueEncoding> TryFrom<Bytes> for MetadataValue<VE> {
    type Error = InvalidMetadataValueBytes;

    #[inline]
    fn try_from(src: Bytes) -> Result<Self, Self::Error> {
        VE::wire_from_bytes(src).map(Self::from_wire)
    }
}

/// Same as the conversion from `Bytes`.
impl<VE: ValueEncoding> TryFrom<Vec<u8>> for MetadataValue<VE> {
    type Error = InvalidMetadataValueBytes;

    #[inline]
    fn try_from(src: Vec<u8>) -> Result<Self, Self::Error> {
        Self::try_from(Bytes::from(src))
    }
}

/// Checks that the text is allowed in a header.
impl<'a> TryFrom<&'a str> for MetadataValue<Ascii> {
    type Error = InvalidMetadataValue;

    #[inline]
    fn try_from(s: &'a str) -> Result<Self, Self::Error> {
        s.parse()
    }
}

/// Same as the conversion from `&str`.
impl<'a> TryFrom<&'a String> for MetadataValue<Ascii> {
    type Error = InvalidMetadataValue;

    #[inline]
    fn try_from(s: &'a String) -> Result<Self, Self::Error> {
        s.parse()
    }
}

/// Same as the conversion from `&str`, reusing the buffer when possible.
impl TryFrom<String> for MetadataValue<Ascii> {
    type Error = InvalidMetadataValue;

    #[inline]
    fn try_from(s: String) -> Result<Self, Self::Error> {
        Ascii::wire_from_bytes(Bytes::from(s))
            .map(Self::from_wire)
            .map_err(|_| InvalidMetadataValue::new())
    }
}

impl FromStr for MetadataValue<Ascii> {
    type Err = InvalidMetadataValue;

    #[inline]
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Ascii::wire_from_slice(s.as_bytes())
            .map(Self::from_wire)
            .map_err(|_| InvalidMetadataValue::new())
    }
}

impl<KeyVE: ValueEncoding> From<MetadataKey<KeyVE>> for MetadataValue<Ascii> {
    #[inline]
    fn from(key: MetadataKey<KeyVE>) -> Self {
        Self::from_key(key)
    }
}

impl<'a, VE: ValueEncoding> From<&'a MetadataValue<VE>> for MetadataValue<VE> {
    #[inline]
    fn from(value: &'a MetadataValue<VE>) -> Self {
        value.clone()
    }
}

/// Integers become their decimal text. `u8` is left out on purpose: a byte
/// literal such as `b'7'` would read as a character but turn into `"55"`.
macro_rules! decimal_text_from {
    ($($int:ty),* $(,)?) => {
        $(
            impl From<$int> for MetadataValue<Ascii> {
                #[inline]
                fn from(n: $int) -> Self {
                    Self::from_wire(HeaderValue::from(n))
                }
            }
        )*
    };
}

decimal_text_from!(u16, i16, u32, i32, u64, i64, usize, isize);

// ----- conversions out of a value -----

/// The wire form, as from [`MetadataValue::as_encoded_bytes`].
impl<VE: ValueEncoding> AsRef<[u8]> for MetadataValue<VE> {
    #[inline]
    fn as_ref(&self) -> &[u8] {
        self.as_encoded_bytes()
    }
}

/// The wire form, as from [`MetadataValue::as_encoded_bytes`].
impl<VE: ValueEncoding> From<MetadataValue<VE>> for Bytes {
    #[inline]
    fn from(value: MetadataValue<VE>) -> Bytes {
        Bytes::copy_from_slice(value.wire.as_bytes())
    }
}

impl<VE: ValueEncoding> fmt::Debug for MetadataValue<VE> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        VE::wire_debug(&self.wire, f)
    }
}

// ----- equality, ordering and hashing -----
//
// Equality and hashing look at the value a wire form stands for, so two
// binary values that differ only in padding are equal. Ordering compares
// the wire bytes.

impl<VE: ValueEncoding> PartialEq for MetadataValue<VE> {
    #[inline]
    fn eq(&self, other: &Self) -> bool {
        VE::wire_eq(self.wire.as_bytes(), other.wire.as_bytes())
    }
}

impl<VE: ValueEncoding> Eq for MetadataValue<VE> {}

impl<VE: ValueEncoding> Hash for MetadataValue<VE> {
    fn hash<H: Hasher>(&self, state: &mut H) {
        VE::wire_hash(self.wire.as_bytes(), state);
    }
}

impl<VE: ValueEncoding> Ord for MetadataValue<VE> {
    #[inline]
    fn cmp(&self, other: &Self) -> Ordering {
        self.wire.as_bytes().cmp(other.wire.as_bytes())
    }
}

impl<VE: ValueEncoding> PartialOrd for MetadataValue<VE> {
    #[inline]
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

/// Compares the value (decoded, for binary) with the raw bytes `other`.
impl<VE: ValueEncoding> PartialEq<[u8]> for MetadataValue<VE> {
    #[inline]
    fn eq(&self, other: &[u8]) -> bool {
        VE::wire_eq_raw(self.wire.as_bytes(), other)
    }
}

/// Compares the wire bytes with `other`.
impl<VE: ValueEncoding> PartialOrd<[u8]> for MetadataValue<VE> {
    #[inline]
    fn partial_cmp(&self, other: &[u8]) -> Option<Ordering> {
        self.wire.as_bytes().partial_cmp(other)
    }
}

/// Compares the value (decoded, for binary) with the bytes of `other`.
impl<VE: ValueEncoding> PartialEq<str> for MetadataValue<VE> {
    #[inline]
    fn eq(&self, other: &str) -> bool {
        *self == *other.as_bytes()
    }
}

/// Compares the wire bytes with the bytes of `other`.
impl<VE: ValueEncoding> PartialOrd<str> for MetadataValue<VE> {
    #[inline]
    fn partial_cmp(&self, other: &str) -> Option<Ordering> {
        self.partial_cmp(other.as_bytes())
    }
}

impl<VE: ValueEncoding> PartialEq<String> for MetadataValue<VE> {
    #[inline]
    fn eq(&self, other: &String) -> bool {
        *self == **other
    }
}

impl<VE: ValueEncoding> PartialOrd<String> for MetadataValue<VE> {
    #[inline]
    fn partial_cmp(&self, other: &String) -> Option<Ordering> {
        self.partial_cmp(other.as_str())
    }
}

impl<'a, VE: ValueEncoding, T: ?Sized> PartialEq<&'a T> for MetadataValue<VE>
where
    MetadataValue<VE>: PartialEq<T>,
{
    #[inline]
    fn eq(&self, other: &&'a T) -> bool {
        *self == **other
    }
}

impl<'a, VE: ValueEncoding, T: ?Sized> PartialOrd<&'a T> for MetadataValue<VE>
where
    MetadataValue<VE>: PartialOrd<T>,
{
    #[inline]
    fn partial_cmp(&self, other: &&'a T) -> Option<Ordering> {
        self.partial_cmp(*other)
    }
}

impl<VE: ValueEncoding> PartialEq<MetadataValue<VE>> for &MetadataValue<VE> {
    #[inline]
    fn eq(&self, other: &MetadataValue<VE>) -> bool {
        **self == *other
    }
}

impl<VE: ValueEncoding> PartialOrd<MetadataValue<VE>> for &MetadataValue<VE> {
    #[inline]
    fn partial_cmp(&self, other: &MetadataValue<VE>) -> Option<Ordering> {
        (**self).partial_cmp(other)
    }
}

/// Mirror images of the comparisons above, with the value on the right.
macro_rules! value_on_the_right {
    ($($lhs:ty),* $(,)?) => {
        $(
            impl<VE: ValueEncoding> PartialEq<MetadataValue<VE>> for $lhs {
                #[inline]
                fn eq(&self, other: &MetadataValue<VE>) -> bool {
                    other == self
                }
            }

            impl<VE: ValueEncoding> PartialOrd<MetadataValue<VE>> for $lhs {
                #[inline]
                fn partial_cmp(&self, other: &MetadataValue<VE>) -> Option<Ordering> {
                    other.partial_cmp(self).map(Ordering::reverse)
                }
            }
        )*
    };
}

value_on_the_right!(str, [u8], String, &str);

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

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::hash_map::DefaultHasher;

    type Text = AsciiMetadataValue;
    type Raw = BinaryMetadataValue;

    fn digest<T: Hash>(value: &T) -> u64 {
        let mut hasher = DefaultHasher::new();
        value.hash(&mut hasher);
        hasher.finish()
    }

    #[allow(unsafe_code)]
    fn raw_wire(wire: &'static [u8]) -> Raw {
        // SAFETY: every test input is printable ASCII, so a legal header value.
        unsafe { Raw::from_shared_unchecked(Bytes::from_static(wire)) }
    }

    #[test]
    fn text_debug_escapes_like_a_header() {
        let quoted = Text::try_from(br#"say "hi""#).unwrap();
        assert_eq!(format!("{quoted:?}"), r#""say \"hi\"""#);
        let high = Text::try_from(b"\xc3\xa9t\xc3\xa9").unwrap();
        assert_eq!(format!("{high:?}"), r#""\xc3\xa9t\xc3\xa9""#);
    }

    #[test]
    fn sensitive_values_are_hidden() {
        let mut text = Text::from_static("hunter2");
        text.set_sensitive(true);
        assert_eq!(format!("{text:?}"), "Sensitive");

        let mut raw = Raw::from_bytes(b"\x01\x02");
        assert!(!raw.is_sensitive());
        raw.set_sensitive(true);
        assert_eq!(format!("{raw:?}"), "Sensitive");
    }

    #[test]
    fn emptiness_follows_the_encoding() {
        assert!(Text::unchecked_from_header_value(HeaderValue::from_static("")).is_empty());
        assert!(!Text::unchecked_from_header_value(HeaderValue::from_static("==")).is_empty());
        assert!(raw_wire(b"").is_empty());
        assert!(raw_wire(b"==").is_empty());
        assert!(raw_wire(b"====").is_empty());
        assert!(!raw_wire(b"Zg").is_empty());
        assert!(!raw_wire(b"?").is_empty());
    }

    #[test]
    fn binary_conversions_encode() {
        let from_shared = Raw::try_from(Bytes::from_static(b"\xffkey")).unwrap();
        assert_eq!(from_shared.as_encoded_bytes(), b"/2tleQ");
        let from_vec = Raw::try_from(vec![0xff, b'k', b'e', b'y']).unwrap();
        assert_eq!(from_vec, from_shared);
        assert_eq!(Bytes::from(from_vec), Bytes::from_static(b"/2tleQ"));
    }

    #[test]
    fn text_conversions_validate() {
        assert!(Text::try_from("tab\tok").is_ok());
        assert!(Text::try_from("nul\0").is_err());
        assert!(Text::try_from(String::from("cr\r")).is_err());
        assert!(Text::try_from(&b"lf\n"[..]).is_err());
        assert_eq!("v1".parse::<Text>().unwrap(), "v1");
    }

    #[test]
    fn integers_become_decimal_text() {
        assert_eq!(Text::from(7u16), "7");
        assert_eq!(Text::from(-12i32), "-12");
        assert_eq!(Text::from(u64::MAX), u64::MAX.to_string());
        assert_eq!(Text::from(i64::MIN), i64::MIN.to_string());
        assert_eq!(Text::from(usize::MAX), usize::MAX.to_string());
        assert_eq!(Text::from(isize::MIN), isize::MIN.to_string());
    }

    #[test]
    fn keys_become_text_values() {
        let key = MetadataKey::<Binary>::from_static("trace-bin");
        let value: Text = key.into();
        assert_eq!(value, "trace-bin");
    }

    #[test]
    fn text_equality_is_exact() {
        let value = Text::from_static("Accept");
        assert_eq!(value, Text::from_static("Accept"));
        assert_ne!(value, Text::from_static("accept"));
        assert_eq!(value, "Accept");
        assert_eq!("Accept", value);
        assert_eq!(value, *b"Accept".as_slice());
        assert_eq!(String::from("Accept"), value);
        assert_ne!(value, "accept");
    }

    #[test]
    fn binary_equality_uses_decoded_bytes() {
        let padded = Raw::from_static("aGVsbG8=");
        let bare = Raw::from_static("aGVsbG8");
        assert_eq!(padded, bare);
        assert_eq!(digest(&padded), digest(&bare));
        assert_eq!(padded, "hello");
        assert_eq!(*b"hello".as_slice(), bare);
        assert_ne!(padded, "aGVsbG8=");
        assert_ne!(padded, Raw::from_bytes(b"Hello"));
    }

    #[test]
    fn undecodable_binary_values_form_one_class() {
        let a = raw_wire(b"#%");
        let b = raw_wire(b"%%%#");
        assert_eq!(a, b);
        assert_eq!(digest(&a), digest(&b));

        let good = Raw::from_bytes(b"#%");
        assert_ne!(a, good);
        assert_ne!(digest(&a), digest(&good));
        assert_ne!(a, "#%");
    }

    #[test]
    fn hashes_separate_different_values() {
        assert_ne!(
            digest(&Text::from_static("one")),
            digest(&Text::from_static("two"))
        );
        assert_ne!(
            digest(&Raw::from_bytes(b"1")),
            digest(&Raw::from_bytes(b"2"))
        );
    }

    #[test]
    fn ordering_uses_wire_bytes() {
        assert!(Text::from_static("a") < Text::from_static("b"));
        assert!(Text::from_static("b") > "a");
        assert!("a" < Text::from_static("b"));
        assert!(Raw::from_static("QQ") < Raw::from_static("Qg"));
    }

    #[test]
    fn binary_debug_shows_decoded_bytes() {
        assert_eq!(format!("{:?}", Raw::from_bytes(b"ok\x00")), r#"b"ok\0""#);
    }
}
