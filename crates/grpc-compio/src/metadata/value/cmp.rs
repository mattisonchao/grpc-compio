use super::*;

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
