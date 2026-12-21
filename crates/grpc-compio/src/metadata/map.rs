use std::marker::PhantomData;

use http::header::{self, HeaderName, HeaderValue};

use super::encoding::{Ascii, Binary, ValueEncoding};
use super::key::{InvalidMetadataKey, MetadataKey};
use super::value::MetadataValue;

/// Name of the header that carries a call's deadline.
pub(crate) const GRPC_TIMEOUT_HEADER: &str = "grpc-timeout";

/// The custom metadata of a request or response: a multimap from
/// [`MetadataKey`] to [`MetadataValue`].
///
/// Text entries (`Ascii`) and binary entries (names ending in `-bin`) live
/// side by side. Methods ending in `_bin` work on binary entries; the
/// others work on text entries. A name of the wrong kind never matches.
///
/// The map is a thin layer over an [`http::HeaderMap`], which is what goes
/// on the wire.
///
/// ```
/// # use grpc_compio::metadata::*;
/// let mut md = MetadataMap::new();
/// md.insert("x-tenant", "blue".parse().unwrap());
/// md.insert_bin("x-sig-bin", MetadataValue::from_bytes(&[0xab, 0xcd]));
///
/// assert_eq!(md.get("x-tenant").unwrap(), "blue");
/// assert_eq!(md.get_bin("x-sig-bin").unwrap(), [0xab, 0xcd].as_slice());
/// assert!(md.get("x-sig-bin").is_none());
/// ```
#[derive(Clone, Debug, Default)]
pub struct MetadataMap {
    headers: http::HeaderMap,
}

impl AsRef<http::HeaderMap> for MetadataMap {
    fn as_ref(&self) -> &http::HeaderMap {
        &self.headers
    }
}

impl AsMut<http::HeaderMap> for MetadataMap {
    fn as_mut(&mut self) -> &mut http::HeaderMap {
        &mut self.headers
    }
}

impl MetadataMap {
    /// Headers that belong to the gRPC protocol or its transport and are
    /// never sent as user metadata. The transport frames the body, so a
    /// `content-length` from the application would contradict it; gRPC C++
    /// drops it too (src/core/lib/surface/call_utils.cc:85-86,
    /// filter_stack_call.cc:427-430).
    pub(crate) const GRPC_RESERVED_HEADERS: [HeaderName; 6] = [
        HeaderName::from_static("te"),
        HeaderName::from_static("content-length"),
        HeaderName::from_static("content-type"),
        HeaderName::from_static("grpc-message"),
        HeaderName::from_static("grpc-message-type"),
        HeaderName::from_static("grpc-status"),
    ];

    /// Makes an empty map. Does not allocate.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// let md = MetadataMap::new();
    /// assert!(md.is_empty());
    /// assert_eq!(md.capacity(), 0);
    /// ```
    pub fn new() -> Self {
        Self::with_capacity(0)
    }

    /// Makes an empty map with room for about `capacity` entries.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// let md = MetadataMap::with_capacity(8);
    /// assert!(md.is_empty());
    /// assert!(md.capacity() >= 8);
    /// ```
    pub fn with_capacity(capacity: usize) -> MetadataMap {
        MetadataMap {
            headers: http::HeaderMap::with_capacity(capacity),
        }
    }

    /// Wraps HTTP headers, keeping all of them.
    pub fn from_headers(headers: http::HeaderMap) -> Self {
        MetadataMap { headers }
    }

    /// Unwraps the map into HTTP headers, keeping all entries.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// let mut md = MetadataMap::new();
    /// md.insert("x-zone", "eu-1".parse().unwrap());
    /// let headers = md.into_headers();
    /// assert_eq!(headers["x-zone"], "eu-1");
    /// ```
    pub fn into_headers(self) -> http::HeaderMap {
        self.headers
    }

    /// Unwraps the map into HTTP headers, dropping the headers that the
    /// gRPC protocol reserves for itself.
    pub(crate) fn into_sanitized_headers(mut self) -> http::HeaderMap {
        for reserved in &Self::GRPC_RESERVED_HEADERS {
            self.headers.remove(reserved);
        }
        self.headers
    }

    /// Counts values, so a name with three values counts three times.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// let mut md = MetadataMap::new();
    /// md.append("x-hop", "a".parse().unwrap());
    /// md.append("x-hop", "b".parse().unwrap());
    /// md.insert("x-zone", "c".parse().unwrap());
    /// assert_eq!(md.len(), 3);
    /// assert_eq!(md.keys_len(), 2);
    /// ```
    pub fn len(&self) -> usize {
        self.headers.len()
    }

    /// Counts distinct names.
    pub fn keys_len(&self) -> usize {
        self.headers.keys_len()
    }

    /// Reports whether the map holds no entries.
    pub fn is_empty(&self) -> bool {
        self.headers.is_empty()
    }

    /// Removes every entry, keeping the allocated room.
    pub fn clear(&mut self) {
        self.headers.clear();
    }

    /// Returns how many entries fit before the map has to grow.
    pub fn capacity(&self) -> usize {
        self.headers.capacity()
    }

    /// Makes room for at least `additional` more entries.
    ///
    /// # Panics
    ///
    /// Panics if the new size would exceed what the header map supports.
    pub fn reserve(&mut self, additional: usize) {
        self.headers.reserve(additional);
    }

    /// Returns the first value of a text entry, if any.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// let mut md = MetadataMap::new();
    /// md.append("x-hop", "first".parse().unwrap());
    /// md.append("x-hop", "second".parse().unwrap());
    /// assert_eq!(md.get("x-hop").unwrap(), "first");
    /// assert!(md.get("x-missing").is_none());
    /// ```
    pub fn get<K>(&self, key: K) -> Option<&MetadataValue<Ascii>>
    where
        K: AsMetadataKey<Ascii>,
    {
        self.find(&key)
    }

    /// Returns the first value of a binary entry, if any.
    pub fn get_bin<K>(&self, key: K) -> Option<&MetadataValue<Binary>>
    where
        K: AsMetadataKey<Binary>,
    {
        self.find(&key)
    }

    /// Returns the first value of a text entry for changing in place.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// let mut md = MetadataMap::new();
    /// md.insert("x-retry", "0".parse().unwrap());
    /// *md.get_mut("x-retry").unwrap() = "1".parse().unwrap();
    /// assert_eq!(md.get("x-retry").unwrap(), "1");
    /// ```
    pub fn get_mut<K>(&mut self, key: K) -> Option<&mut MetadataValue<Ascii>>
    where
        K: AsMetadataKey<Ascii>,
    {
        self.find_mut(&key)
    }

    /// Returns the first value of a binary entry for changing in place.
    pub fn get_bin_mut<K>(&mut self, key: K) -> Option<&mut MetadataValue<Binary>>
    where
        K: AsMetadataKey<Binary>,
    {
        self.find_mut(&key)
    }

    /// Returns all values of a text entry, in insertion order.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// let mut md = MetadataMap::new();
    /// md.append("x-hop", "a".parse().unwrap());
    /// md.append("x-hop", "b".parse().unwrap());
    /// let hops: Vec<_> = md.get_all("x-hop").iter().collect();
    /// assert_eq!(hops, ["a", "b"]);
    /// ```
    pub fn get_all<K>(&self, key: K) -> GetAll<'_, Ascii>
    where
        K: AsMetadataKey<Ascii>,
    {
        self.find_all(&key)
    }

    /// Returns all values of a binary entry, in insertion order.
    pub fn get_all_bin<K>(&self, key: K) -> GetAll<'_, Binary>
    where
        K: AsMetadataKey<Binary>,
    {
        self.find_all(&key)
    }

    /// Reports whether an entry of either kind exists under this name.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// let mut md = MetadataMap::new();
    /// md.insert_bin("x-sig-bin", MetadataValue::from_bytes(b"\x01"));
    /// assert!(md.contains_key("x-sig-bin"));
    /// assert!(!md.contains_key("x-sig"));
    /// ```
    pub fn contains_key<K>(&self, key: K) -> bool
    where
        K: AsEncodingAgnosticMetadataKey,
    {
        self.headers.contains_key(key.name_str())
    }

    /// Visits every value with its name, sorted into text and binary.
    /// A name with several values is visited once per value.
    pub fn iter(&self) -> Iter<'_> {
        Iter {
            inner: self.headers.iter(),
        }
    }

    /// Like [`iter`](Self::iter), with mutable values.
    pub fn iter_mut(&mut self) -> IterMut<'_> {
        IterMut {
            inner: self.headers.iter_mut(),
        }
    }

    /// Visits each distinct name once, sorted into text and binary.
    pub fn keys(&self) -> Keys<'_> {
        Keys {
            inner: self.headers.keys(),
        }
    }

    /// Visits every value, sorted into text and binary.
    pub fn values(&self) -> Values<'_> {
        Values {
            inner: self.headers.iter(),
        }
    }

    /// Like [`values`](Self::values), with mutable values.
    pub fn values_mut(&mut self) -> ValuesMut<'_> {
        ValuesMut {
            inner: self.headers.iter_mut(),
        }
    }

    /// Looks up a text entry for in-place handling.
    ///
    /// Fails if `key` is not a valid text metadata name.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// let mut md = MetadataMap::new();
    /// for word in ["a", "b", "a"] {
    ///     let seen = md.entry(word).unwrap().or_insert(0u32.into());
    ///     let n: u32 = seen.to_str().unwrap().parse().unwrap();
    ///     *seen = (n + 1).into();
    /// }
    /// assert_eq!(md.get("a").unwrap(), "2");
    /// assert!(md.entry("a-bin").is_err());
    /// ```
    pub fn entry<K>(&mut self, key: K) -> Result<Entry<'_, Ascii>, InvalidMetadataKey>
    where
        K: AsMetadataKey<Ascii>,
    {
        self.find_entry(&key)
    }

    /// Looks up a binary entry for in-place handling.
    ///
    /// Fails if `key` is not a valid binary metadata name.
    pub fn entry_bin<K>(&mut self, key: K) -> Result<Entry<'_, Binary>, InvalidMetadataKey>
    where
        K: AsMetadataKey<Binary>,
    {
        self.find_entry(&key)
    }

    /// Sets a text entry to a single value. Any values it had are dropped,
    /// and the first of them is returned.
    ///
    /// # Panics
    ///
    /// Panics if `key` is a string that is not a valid text metadata name.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// let mut md = MetadataMap::new();
    /// assert!(md.insert("x-lang", "en".parse().unwrap()).is_none());
    /// let old = md.insert("x-lang", "fr".parse().unwrap()).unwrap();
    /// assert_eq!(old, "en");
    /// assert_eq!(md.get("x-lang").unwrap(), "fr");
    /// ```
    pub fn insert<K>(&mut self, key: K, val: MetadataValue<Ascii>) -> Option<MetadataValue<Ascii>>
    where
        K: IntoMetadataKey<Ascii>,
    {
        self.put(key.into_header_name(), val)
    }

    /// Sets a binary entry to a single value; see [`insert`](Self::insert).
    ///
    /// # Panics
    ///
    /// Panics if `key` is a string that is not a valid binary metadata name.
    pub fn insert_bin<K>(
        &mut self,
        key: K,
        val: MetadataValue<Binary>,
    ) -> Option<MetadataValue<Binary>>
    where
        K: IntoMetadataKey<Binary>,
    {
        self.put(key.into_header_name(), val)
    }

    /// Adds a value to a text entry, after any it already has. Returns
    /// whether the entry already existed.
    ///
    /// # Panics
    ///
    /// Panics if `key` is a string that is not a valid text metadata name.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// let mut md = MetadataMap::new();
    /// assert!(!md.append("x-hop", "a".parse().unwrap()));
    /// assert!(md.append("x-hop", "b".parse().unwrap()));
    /// assert_eq!(md.get_all("x-hop").iter().count(), 2);
    /// ```
    pub fn append<K>(&mut self, key: K, value: MetadataValue<Ascii>) -> bool
    where
        K: IntoMetadataKey<Ascii>,
    {
        self.headers
            .append(key.into_header_name(), value.into_header_value())
    }

    /// Adds a value to a binary entry; see [`append`](Self::append).
    ///
    /// # Panics
    ///
    /// Panics if `key` is a string that is not a valid binary metadata name.
    pub fn append_bin<K>(&mut self, key: K, value: MetadataValue<Binary>) -> bool
    where
        K: IntoMetadataKey<Binary>,
    {
        self.headers
            .append(key.into_header_name(), value.into_header_value())
    }

    /// Removes a text entry with all its values and returns the first one.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// let mut md = MetadataMap::new();
    /// md.append("x-hop", "a".parse().unwrap());
    /// md.append("x-hop", "b".parse().unwrap());
    /// assert_eq!(md.remove("x-hop").unwrap(), "a");
    /// assert!(md.is_empty());
    /// ```
    pub fn remove<K>(&mut self, key: K) -> Option<MetadataValue<Ascii>>
    where
        K: AsMetadataKey<Ascii>,
    {
        self.take(&key)
    }

    /// Removes a binary entry with all its values and returns the first one.
    pub fn remove_bin<K>(&mut self, key: K) -> Option<MetadataValue<Binary>>
    where
        K: AsMetadataKey<Binary>,
    {
        self.take(&key)
    }

    /// Appends every value of `other` to this map. Names already present
    /// keep their values; the new ones go after them.
    pub(crate) fn merge(&mut self, other: MetadataMap) {
        // A header map hands out each name once, followed by `None` for the
        // rest of that name's values.
        let mut name: Option<HeaderName> = None;
        for (next_name, value) in other.headers {
            if next_name.is_some() {
                name = next_name;
            }
            if let Some(name) = &name {
                self.headers.append(name.clone(), value);
            } // coverage: unreachable (a header map's iterator always names the first value)
        }
    }
}

mod entry;
mod iter;
mod keys;

pub use self::entry::*;
pub use self::iter::*;
pub use self::keys::*;

#[cfg(test)]
mod tests;
