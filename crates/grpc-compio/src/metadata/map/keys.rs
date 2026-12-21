use super::*;

/// Whether a header carries binary metadata.
pub(super) fn is_binary(name: &HeaderName) -> bool {
    Binary::is_valid_key(name.as_str())
}

pub(super) fn text_key(name: &HeaderName) -> &MetadataKey<Ascii> {
    MetadataKey::unchecked_from_header_name_ref(name)
}

pub(super) fn binary_key(name: &HeaderName) -> &MetadataKey<Binary> {
    MetadataKey::unchecked_from_header_name_ref(name)
}

pub(super) fn value_ref<VE: ValueEncoding>(value: &HeaderValue) -> &MetadataValue<VE> {
    MetadataValue::unchecked_from_header_value_ref(value)
}

pub(super) fn value_mut<VE: ValueEncoding>(value: &mut HeaderValue) -> &mut MetadataValue<VE> {
    MetadataValue::unchecked_from_mut_header_value_ref(value)
}

pub(super) fn owned_value<VE: ValueEncoding>(value: HeaderValue) -> MetadataValue<VE> {
    MetadataValue::unchecked_from_header_value(value)
}

// ===== what can be used as a key =====

mod sealed {
    use http::header::HeaderName;

    use super::super::{MetadataKey, ValueEncoding};

    /// Looks a name up. Implemented by keys that may be borrowed.
    pub trait Lookup<VE: ValueEncoding> {
        /// The header name to look for, or `None` if this cannot name an
        /// entry of kind `VE`.
        fn lookup_name(&self) -> Option<&str>;
    }

    /// Stores under a name. Implemented by keys that can become an owned
    /// header name.
    pub trait Store<VE: ValueEncoding> {
        /// The header name to store under. Panics on an invalid static name.
        fn into_header_name(self) -> HeaderName;
    }

    /// Looks a name up regardless of kind.
    pub trait AnyKind {
        /// The header name to look for.
        fn name_str(&self) -> &str;
    }

    impl<VE: ValueEncoding> Lookup<VE> for MetadataKey<VE> {
        fn lookup_name(&self) -> Option<&str> {
            Some(self.as_str())
        }
    }

    impl<VE: ValueEncoding> Lookup<VE> for &MetadataKey<VE> {
        fn lookup_name(&self) -> Option<&str> {
            Some(self.as_str())
        }
    }

    impl<VE: ValueEncoding> Lookup<VE> for &str {
        fn lookup_name(&self) -> Option<&str> {
            VE::is_valid_key(self).then_some(*self)
        }
    }

    impl<VE: ValueEncoding> Lookup<VE> for String {
        fn lookup_name(&self) -> Option<&str> {
            VE::is_valid_key(self).then_some(self.as_str())
        }
    }

    impl<VE: ValueEncoding> Lookup<VE> for &String {
        fn lookup_name(&self) -> Option<&str> {
            VE::is_valid_key(self).then_some(self.as_str())
        }
    }

    impl<VE: ValueEncoding> Store<VE> for MetadataKey<VE> {
        fn into_header_name(self) -> HeaderName {
            MetadataKey::into_header_name(self)
        }
    }

    impl<VE: ValueEncoding> Store<VE> for &MetadataKey<VE> {
        fn into_header_name(self) -> HeaderName {
            self.as_header_name().clone()
        }
    }

    impl<VE: ValueEncoding> Store<VE> for &'static str {
        fn into_header_name(self) -> HeaderName {
            MetadataKey::<VE>::from_static(self).into_header_name()
        }
    }

    impl<VE: ValueEncoding> AnyKind for MetadataKey<VE> {
        fn name_str(&self) -> &str {
            self.as_str()
        }
    }

    impl<VE: ValueEncoding> AnyKind for &MetadataKey<VE> {
        fn name_str(&self) -> &str {
            self.as_str()
        }
    }

    impl AnyKind for &str {
        fn name_str(&self) -> &str {
            self
        }
    }

    impl AnyKind for String {
        fn name_str(&self) -> &str {
            self
        }
    }

    impl AnyKind for &String {
        fn name_str(&self) -> &str {
            self
        }
    }
}

/// Types that can name an entry of kind `VE` for lookup: a
/// [`MetadataKey`], a reference to one, `&str`, `String` or `&String`.
/// A string that is not a valid name of that kind matches nothing.
pub trait AsMetadataKey<VE: ValueEncoding>: sealed::Lookup<VE> {}

impl<VE: ValueEncoding, K: sealed::Lookup<VE>> AsMetadataKey<VE> for K {}

/// Types that can name an entry of kind `VE` for storing: a
/// [`MetadataKey`], a reference to one, or a `&'static str` (which panics
/// if it is not a valid name of that kind).
pub trait IntoMetadataKey<VE: ValueEncoding>: sealed::Store<VE> {}

impl<VE: ValueEncoding, K: sealed::Store<VE>> IntoMetadataKey<VE> for K {}

/// Types that can name an entry of either kind: the same set as
/// [`AsMetadataKey`].
pub trait AsEncodingAgnosticMetadataKey: sealed::AnyKind {}

impl<K: sealed::AnyKind> AsEncodingAgnosticMetadataKey for K {}

impl MetadataMap {
    // ----- shared by the text and binary forms above -----

    pub(super) fn find<VE: ValueEncoding>(
        &self,
        key: &impl AsMetadataKey<VE>,
    ) -> Option<&MetadataValue<VE>> {
        let name = key.lookup_name()?;
        self.headers.get(name).map(value_ref)
    }

    pub(super) fn find_mut<VE: ValueEncoding>(
        &mut self,
        key: &impl AsMetadataKey<VE>,
    ) -> Option<&mut MetadataValue<VE>> {
        let name = key.lookup_name()?;
        self.headers.get_mut(name).map(value_mut)
    }

    pub(super) fn find_all<VE: ValueEncoding>(
        &self,
        key: &impl AsMetadataKey<VE>,
    ) -> GetAll<'_, VE> {
        GetAll {
            inner: key.lookup_name().map(|name| self.headers.get_all(name)),
            encoding: PhantomData,
        }
    }

    pub(super) fn find_entry<VE: ValueEncoding>(
        &mut self,
        key: &impl AsMetadataKey<VE>,
    ) -> Result<Entry<'_, VE>, InvalidMetadataKey> {
        let name = key.lookup_name().ok_or_else(InvalidMetadataKey::new)?;
        let entry = self
            .headers
            .try_entry(name)
            .map_err(|_| InvalidMetadataKey::new())?;
        Ok(match entry {
            header::Entry::Occupied(inner) => Entry::Occupied(OccupiedEntry {
                inner,
                encoding: PhantomData,
            }),
            header::Entry::Vacant(inner) => Entry::Vacant(VacantEntry {
                inner,
                encoding: PhantomData,
            }),
        })
    }

    pub(super) fn take<VE: ValueEncoding>(
        &mut self,
        key: &impl AsMetadataKey<VE>,
    ) -> Option<MetadataValue<VE>> {
        let name = key.lookup_name()?;
        self.headers.remove(name).map(owned_value)
    }

    pub(super) fn put<VE: ValueEncoding>(
        &mut self,
        name: HeaderName,
        value: MetadataValue<VE>,
    ) -> Option<MetadataValue<VE>> {
        self.headers
            .insert(name, value.into_header_value())
            .map(owned_value)
    }
}
