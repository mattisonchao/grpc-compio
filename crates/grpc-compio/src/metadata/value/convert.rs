use super::*;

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
