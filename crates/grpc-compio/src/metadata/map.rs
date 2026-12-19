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

/// Whether a header carries binary metadata.
fn is_binary(name: &HeaderName) -> bool {
    Binary::is_valid_key(name.as_str())
}

fn text_key(name: &HeaderName) -> &MetadataKey<Ascii> {
    MetadataKey::unchecked_from_header_name_ref(name)
}

fn binary_key(name: &HeaderName) -> &MetadataKey<Binary> {
    MetadataKey::unchecked_from_header_name_ref(name)
}

fn value_ref<VE: ValueEncoding>(value: &HeaderValue) -> &MetadataValue<VE> {
    MetadataValue::unchecked_from_header_value_ref(value)
}

fn value_mut<VE: ValueEncoding>(value: &mut HeaderValue) -> &mut MetadataValue<VE> {
    MetadataValue::unchecked_from_mut_header_value_ref(value)
}

fn owned_value<VE: ValueEncoding>(value: HeaderValue) -> MetadataValue<VE> {
    MetadataValue::unchecked_from_header_value(value)
}

impl MetadataMap {
    /// Headers that belong to the gRPC protocol itself and are never sent
    /// as user metadata.
    pub(crate) const GRPC_RESERVED_HEADERS: [HeaderName; 5] = [
        HeaderName::from_static("te"),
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
            }
        }
    }

    // ----- shared by the text and binary forms above -----

    fn find<VE: ValueEncoding>(&self, key: &impl AsMetadataKey<VE>) -> Option<&MetadataValue<VE>> {
        let name = key.lookup_name()?;
        self.headers.get(name).map(value_ref)
    }

    fn find_mut<VE: ValueEncoding>(
        &mut self,
        key: &impl AsMetadataKey<VE>,
    ) -> Option<&mut MetadataValue<VE>> {
        let name = key.lookup_name()?;
        self.headers.get_mut(name).map(value_mut)
    }

    fn find_all<VE: ValueEncoding>(&self, key: &impl AsMetadataKey<VE>) -> GetAll<'_, VE> {
        GetAll {
            inner: key.lookup_name().map(|name| self.headers.get_all(name)),
            encoding: PhantomData,
        }
    }

    fn find_entry<VE: ValueEncoding>(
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

    fn take<VE: ValueEncoding>(
        &mut self,
        key: &impl AsMetadataKey<VE>,
    ) -> Option<MetadataValue<VE>> {
        let name = key.lookup_name()?;
        self.headers.remove(name).map(owned_value)
    }

    fn put<VE: ValueEncoding>(
        &mut self,
        name: HeaderName,
        value: MetadataValue<VE>,
    ) -> Option<MetadataValue<VE>> {
        self.headers
            .insert(name, value.into_header_value())
            .map(owned_value)
    }
}

// ===== iterators over the whole map =====

/// Iterator over every name/value pair of a [`MetadataMap`].
#[derive(Debug)]
pub struct Iter<'a> {
    inner: header::Iter<'a, HeaderValue>,
}

/// One name/value pair, sorted by kind.
#[derive(Debug)]
pub enum KeyAndValueRef<'a> {
    /// A text entry.
    Ascii(&'a MetadataKey<Ascii>, &'a MetadataValue<Ascii>),
    /// A binary entry.
    Binary(&'a MetadataKey<Binary>, &'a MetadataValue<Binary>),
}

/// One name/value pair with a mutable value, sorted by kind.
#[derive(Debug)]
pub enum KeyAndMutValueRef<'a> {
    /// A text entry.
    Ascii(&'a MetadataKey<Ascii>, &'a mut MetadataValue<Ascii>),
    /// A binary entry.
    Binary(&'a MetadataKey<Binary>, &'a mut MetadataValue<Binary>),
}

impl<'a> Iterator for Iter<'a> {
    type Item = KeyAndValueRef<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let (name, value) = self.inner.next()?;
        Some(if is_binary(name) {
            KeyAndValueRef::Binary(binary_key(name), value_ref(value))
        } else {
            KeyAndValueRef::Ascii(text_key(name), value_ref(value))
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

/// Iterator over every name/value pair of a [`MetadataMap`], with mutable
/// values.
#[derive(Debug)]
pub struct IterMut<'a> {
    inner: header::IterMut<'a, HeaderValue>,
}

impl<'a> Iterator for IterMut<'a> {
    type Item = KeyAndMutValueRef<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let (name, value) = self.inner.next()?;
        Some(if is_binary(name) {
            KeyAndMutValueRef::Binary(binary_key(name), value_mut(value))
        } else {
            KeyAndMutValueRef::Ascii(text_key(name), value_mut(value))
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

/// Iterator over the distinct names of a [`MetadataMap`].
#[derive(Debug)]
pub struct Keys<'a> {
    inner: header::Keys<'a, HeaderValue>,
}

/// A name, sorted by kind.
#[derive(Debug)]
pub enum KeyRef<'a> {
    /// The name of a text entry.
    Ascii(&'a MetadataKey<Ascii>),
    /// The name of a binary entry.
    Binary(&'a MetadataKey<Binary>),
}

impl<'a> Iterator for Keys<'a> {
    type Item = KeyRef<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let name = self.inner.next()?;
        Some(if is_binary(name) {
            KeyRef::Binary(binary_key(name))
        } else {
            KeyRef::Ascii(text_key(name))
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

impl ExactSizeIterator for Keys<'_> {}

/// Iterator over every value of a [`MetadataMap`].
#[derive(Debug)]
pub struct Values<'a> {
    inner: header::Iter<'a, HeaderValue>,
}

/// A value, sorted by kind.
#[derive(Debug)]
pub enum ValueRef<'a> {
    /// A text value.
    Ascii(&'a MetadataValue<Ascii>),
    /// A binary value.
    Binary(&'a MetadataValue<Binary>),
}

impl<'a> Iterator for Values<'a> {
    type Item = ValueRef<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let (name, value) = self.inner.next()?;
        Some(if is_binary(name) {
            ValueRef::Binary(value_ref(value))
        } else {
            ValueRef::Ascii(value_ref(value))
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

/// Iterator over every value of a [`MetadataMap`], mutably.
#[derive(Debug)]
pub struct ValuesMut<'a> {
    inner: header::IterMut<'a, HeaderValue>,
}

/// A mutable value, sorted by kind.
#[derive(Debug)]
pub enum ValueRefMut<'a> {
    /// A text value.
    Ascii(&'a mut MetadataValue<Ascii>),
    /// A binary value.
    Binary(&'a mut MetadataValue<Binary>),
}

impl<'a> Iterator for ValuesMut<'a> {
    type Item = ValueRefMut<'a>;

    fn next(&mut self) -> Option<Self::Item> {
        let (name, value) = self.inner.next()?;
        Some(if is_binary(name) {
            ValueRefMut::Binary(value_mut(value))
        } else {
            ValueRefMut::Ascii(value_mut(value))
        })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

// ===== iterators over one name's values =====

/// All values stored under one name, from [`MetadataMap::get_all`] or
/// [`MetadataMap::get_all_bin`].
#[derive(Debug)]
pub struct GetAll<'a, VE: ValueEncoding> {
    // `None` when the name given was not valid for this kind of entry.
    inner: Option<header::GetAll<'a, HeaderValue>>,
    encoding: PhantomData<VE>,
}

impl<'a, VE: ValueEncoding> GetAll<'a, VE> {
    /// Iterates over the values, in insertion order.
    pub fn iter(&self) -> ValueIter<'a, VE> {
        ValueIter {
            inner: self.inner.as_ref().map(|all| all.iter()),
            encoding: PhantomData,
        }
    }
}

/// Two lists are equal when they hold the same wire values in the same
/// order.
impl<VE: ValueEncoding> PartialEq for GetAll<'_, VE> {
    fn eq(&self, other: &Self) -> bool {
        self.iter()
            .map(MetadataValue::as_encoded_bytes)
            .eq(other.iter().map(MetadataValue::as_encoded_bytes))
    }
}

impl<'a, VE: ValueEncoding> IntoIterator for GetAll<'a, VE>
where
    VE: 'a,
{
    type Item = &'a MetadataValue<VE>;
    type IntoIter = ValueIter<'a, VE>;

    fn into_iter(self) -> ValueIter<'a, VE> {
        ValueIter {
            inner: self.inner.map(IntoIterator::into_iter),
            encoding: PhantomData,
        }
    }
}

impl<'a, 'b: 'a, VE: ValueEncoding> IntoIterator for &'b GetAll<'a, VE> {
    type Item = &'a MetadataValue<VE>;
    type IntoIter = ValueIter<'a, VE>;

    fn into_iter(self) -> ValueIter<'a, VE> {
        self.iter()
    }
}

/// Iterator over the values stored under one name.
#[derive(Debug)]
pub struct ValueIter<'a, VE: ValueEncoding> {
    inner: Option<header::ValueIter<'a, HeaderValue>>,
    encoding: PhantomData<VE>,
}

impl<'a, VE: ValueEncoding> Iterator for ValueIter<'a, VE>
where
    VE: 'a,
{
    type Item = &'a MetadataValue<VE>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.as_mut()?.next().map(value_ref)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner
            .as_ref()
            .map_or((0, Some(0)), Iterator::size_hint)
    }
}

impl<'a, VE: ValueEncoding> DoubleEndedIterator for ValueIter<'a, VE>
where
    VE: 'a,
{
    fn next_back(&mut self) -> Option<Self::Item> {
        self.inner.as_mut()?.next_back().map(value_ref)
    }
}

/// Iterator over the values stored under one name, mutably.
#[derive(Debug)]
pub struct ValueIterMut<'a, VE: ValueEncoding> {
    inner: header::ValueIterMut<'a, HeaderValue>,
    encoding: PhantomData<VE>,
}

impl<'a, VE: ValueEncoding> Iterator for ValueIterMut<'a, VE>
where
    VE: 'a,
{
    type Item = &'a mut MetadataValue<VE>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next().map(value_mut)
    }
}

impl<'a, VE: ValueEncoding> DoubleEndedIterator for ValueIterMut<'a, VE>
where
    VE: 'a,
{
    fn next_back(&mut self) -> Option<Self::Item> {
        self.inner.next_back().map(value_mut)
    }
}

/// Values removed from the map, handed out one at a time.
#[derive(Debug)]
pub struct ValueDrain<'a, VE: ValueEncoding> {
    inner: header::ValueDrain<'a, HeaderValue>,
    encoding: PhantomData<VE>,
}

impl<VE: ValueEncoding> Iterator for ValueDrain<'_, VE> {
    type Item = MetadataValue<VE>;

    fn next(&mut self) -> Option<Self::Item> {
        self.inner.next().map(owned_value)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.inner.size_hint()
    }
}

// ===== entries =====

/// A name in a [`MetadataMap`] that may or may not have values yet, from
/// [`MetadataMap::entry`] or [`MetadataMap::entry_bin`].
#[derive(Debug)]
pub enum Entry<'a, VE: ValueEncoding> {
    /// The name has at least one value.
    Occupied(OccupiedEntry<'a, VE>),
    /// The name has no value.
    Vacant(VacantEntry<'a, VE>),
}

/// A name with no value yet.
#[derive(Debug)]
pub struct VacantEntry<'a, VE: ValueEncoding> {
    inner: header::VacantEntry<'a, HeaderValue>,
    encoding: PhantomData<VE>,
}

/// A name with one or more values.
#[derive(Debug)]
pub struct OccupiedEntry<'a, VE: ValueEncoding> {
    inner: header::OccupiedEntry<'a, HeaderValue>,
    encoding: PhantomData<VE>,
}

impl<'a, VE: ValueEncoding> Entry<'a, VE> {
    /// Returns the first value, storing `default` first if there was none.
    pub fn or_insert(self, default: MetadataValue<VE>) -> &'a mut MetadataValue<VE> {
        self.or_insert_with(|| default)
    }

    /// Returns the first value, storing the result of `default` first if
    /// there was none. `default` only runs when it is needed.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// let mut md = MetadataMap::new();
    /// md.insert("x-id", "kept".parse().unwrap());
    /// let value = md
    ///     .entry("x-id")
    ///     .unwrap()
    ///     .or_insert_with(|| unreachable!());
    /// assert_eq!(*value, "kept");
    /// ```
    pub fn or_insert_with<F: FnOnce() -> MetadataValue<VE>>(
        self,
        default: F,
    ) -> &'a mut MetadataValue<VE> {
        match self {
            Entry::Occupied(occupied) => occupied.into_mut(),
            Entry::Vacant(vacant) => vacant.insert(default()),
        }
    }

    /// Returns the entry's name.
    pub fn key(&self) -> &MetadataKey<VE> {
        match self {
            Entry::Occupied(occupied) => occupied.key(),
            Entry::Vacant(vacant) => vacant.key(),
        }
    }
}

impl<'a, VE: ValueEncoding> VacantEntry<'a, VE> {
    /// Returns the name the entry would be stored under.
    pub fn key(&self) -> &MetadataKey<VE> {
        MetadataKey::unchecked_from_header_name_ref(self.inner.key())
    }

    /// Gives back the name without storing anything.
    pub fn into_key(self) -> MetadataKey<VE> {
        MetadataKey::unchecked_from_header_name(self.inner.into_key())
    }

    /// Stores `value` under the name and returns it for further changes.
    pub fn insert(self, value: MetadataValue<VE>) -> &'a mut MetadataValue<VE> {
        value_mut(self.inner.insert(value.into_header_value()))
    }

    /// Stores `value` under the name and returns the now-occupied entry.
    pub fn insert_entry(self, value: MetadataValue<VE>) -> OccupiedEntry<'a, VE> {
        OccupiedEntry {
            inner: self.inner.insert_entry(value.into_header_value()),
            encoding: PhantomData,
        }
    }
}

impl<'a, VE: ValueEncoding> OccupiedEntry<'a, VE> {
    /// Returns the entry's name.
    pub fn key(&self) -> &MetadataKey<VE> {
        MetadataKey::unchecked_from_header_name_ref(self.inner.key())
    }

    /// Returns the first value.
    pub fn get(&self) -> &MetadataValue<VE> {
        value_ref(self.inner.get())
    }

    /// Returns the first value for changing in place.
    pub fn get_mut(&mut self) -> &mut MetadataValue<VE> {
        value_mut(self.inner.get_mut())
    }

    /// Turns the entry into a reference to its first value that lives as
    /// long as the map borrow.
    pub fn into_mut(self) -> &'a mut MetadataValue<VE> {
        value_mut(self.inner.into_mut())
    }

    /// Replaces all values with `value` and returns the old first value.
    pub fn insert(&mut self, value: MetadataValue<VE>) -> MetadataValue<VE> {
        owned_value(self.inner.insert(value.into_header_value()))
    }

    /// Replaces all values with `value` and returns all the old ones.
    ///
    /// ```
    /// # use grpc_compio::metadata::*;
    /// let mut md = MetadataMap::new();
    /// md.append("x-hop", "a".parse().unwrap());
    /// md.append("x-hop", "b".parse().unwrap());
    /// if let Ok(Entry::Occupied(mut hops)) = md.entry("x-hop") {
    ///     let old: Vec<_> = hops.insert_mult("c".parse().unwrap()).collect();
    ///     assert_eq!(old, ["a", "b"]);
    /// }
    /// assert_eq!(md.get_all("x-hop").iter().count(), 1);
    /// ```
    pub fn insert_mult(&mut self, value: MetadataValue<VE>) -> ValueDrain<'_, VE> {
        ValueDrain {
            inner: self.inner.insert_mult(value.into_header_value()),
            encoding: PhantomData,
        }
    }

    /// Adds `value` after the existing values.
    pub fn append(&mut self, value: MetadataValue<VE>) {
        self.inner.append(value.into_header_value());
    }

    /// Removes the entry and returns its first value.
    pub fn remove(self) -> MetadataValue<VE> {
        owned_value(self.inner.remove())
    }

    /// Removes the entry and returns its name and first value.
    pub fn remove_entry(self) -> (MetadataKey<VE>, MetadataValue<VE>) {
        let (name, value) = self.inner.remove_entry();
        (
            MetadataKey::unchecked_from_header_name(name),
            owned_value(value),
        )
    }

    /// Removes the entry and returns its name and all its values.
    pub fn remove_entry_mult(self) -> (MetadataKey<VE>, ValueDrain<'a, VE>) {
        let (name, values) = self.inner.remove_entry_mult();
        (
            MetadataKey::unchecked_from_header_name(name),
            ValueDrain {
                inner: values,
                encoding: PhantomData,
            },
        )
    }

    /// Iterates over the values.
    pub fn iter(&self) -> ValueIter<'_, VE> {
        ValueIter {
            inner: Some(self.inner.iter()),
            encoding: PhantomData,
        }
    }

    /// Iterates over the values, mutably.
    pub fn iter_mut(&mut self) -> ValueIterMut<'_, VE> {
        ValueIterMut {
            inner: self.inner.iter_mut(),
            encoding: PhantomData,
        }
    }
}

impl<'a, VE: ValueEncoding> IntoIterator for OccupiedEntry<'a, VE>
where
    VE: 'a,
{
    type Item = &'a mut MetadataValue<VE>;
    type IntoIter = ValueIterMut<'a, VE>;

    fn into_iter(self) -> ValueIterMut<'a, VE> {
        ValueIterMut {
            inner: self.inner.into_iter(),
            encoding: PhantomData,
        }
    }
}

impl<'a, 'b: 'a, VE: ValueEncoding> IntoIterator for &'b OccupiedEntry<'a, VE> {
    type Item = &'a MetadataValue<VE>;
    type IntoIter = ValueIter<'a, VE>;

    fn into_iter(self) -> ValueIter<'a, VE> {
        self.iter()
    }
}

impl<'a, 'b: 'a, VE: ValueEncoding> IntoIterator for &'b mut OccupiedEntry<'a, VE> {
    type Item = &'a mut MetadataValue<VE>;
    type IntoIter = ValueIterMut<'a, VE>;

    fn into_iter(self) -> ValueIterMut<'a, VE> {
        self.iter_mut()
    }
}

// ===== what can be used as a key =====

mod sealed {
    use http::header::HeaderName;

    use super::{MetadataKey, ValueEncoding};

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

#[cfg(test)]
mod tests {
    use super::*;

    fn text(s: &'static str) -> MetadataValue<Ascii> {
        MetadataValue::from_static(s)
    }

    fn sample() -> MetadataMap {
        let mut md = MetadataMap::new();
        md.append("x-color", text("red"));
        md.append("x-color", text("green"));
        md.insert_bin("x-blob-bin", MetadataValue::from_bytes(b"\x00\x01"));
        md.insert("x-size", text("9"));
        md
    }

    #[test]
    fn wraps_existing_headers() {
        let mut headers = http::HeaderMap::new();
        headers.insert("x-origin", HeaderValue::from_static("edge"));
        headers.insert("x-proof-bin", HeaderValue::from_static("AQ"));
        let md = MetadataMap::from_headers(headers);
        assert_eq!(md.get("x-origin").unwrap(), "edge");
        assert_eq!(md.get_bin("x-proof-bin").unwrap(), [1u8].as_slice());
        assert_eq!(md.as_ref().len(), 2);
    }

    #[test]
    fn sanitizing_drops_only_reserved_headers() {
        let mut md = sample();
        for reserved in &MetadataMap::GRPC_RESERVED_HEADERS {
            md.insert(
                MetadataKey::unchecked_from_header_name(reserved.clone()),
                text("x"),
            );
        }
        md.insert(GRPC_TIMEOUT_HEADER, text("1S"));
        let headers = md.into_sanitized_headers();
        for reserved in &MetadataMap::GRPC_RESERVED_HEADERS {
            assert!(!headers.contains_key(reserved), "{reserved}");
        }
        assert!(headers.contains_key(GRPC_TIMEOUT_HEADER));
        assert_eq!(headers.get_all("x-color").iter().count(), 2);
        assert!(headers.contains_key("x-blob-bin"));
    }

    #[test]
    fn names_of_the_wrong_kind_never_match() {
        let mut md = sample();
        assert!(md.get("x-blob-bin").is_none());
        assert!(md.get_bin("x-color").is_none());
        assert!(md.get_mut("x-blob-bin").is_none());
        assert_eq!(md.get_all_bin("x-color").iter().count(), 0);
        assert!(md.remove("x-blob-bin").is_none());
        assert!(md.remove_bin("x-size").is_none());
        assert!(md.entry_bin("x-size").is_err());
        assert!(md.entry("x-blob-bin").is_err());
        assert!(md.entry("not a name").is_err());
        assert!(md.contains_key("x-blob-bin"));
        assert!(md.contains_key(String::from("x-size")));
        assert_eq!(md.len(), 4);
    }

    #[test]
    fn every_key_form_works_for_lookup() {
        let md = sample();
        let key = AsciiMetadataKeyAlias::from_static("x-size");
        let owned = String::from("x-size");
        assert_eq!(md.get(&key).unwrap(), "9");
        assert_eq!(md.get(key.clone()).unwrap(), "9");
        assert_eq!(md.get(&owned).unwrap(), "9");
        assert_eq!(md.get(owned).unwrap(), "9");
        assert!(md.contains_key(&key));
        assert!(md.contains_key(key));
    }

    type AsciiMetadataKeyAlias = MetadataKey<Ascii>;

    #[test]
    #[should_panic]
    fn inserting_under_a_wrong_kind_static_name_panics() {
        MetadataMap::new().insert_bin("x-plain", MetadataValue::from_bytes(b""));
    }

    #[test]
    fn iteration_sorts_entries_by_kind() {
        let mut md = sample();
        let mut text_names = Vec::new();
        let mut binary_names = Vec::new();
        for item in md.iter() {
            match item {
                KeyAndValueRef::Ascii(k, _) => text_names.push(k.as_str().to_owned()),
                KeyAndValueRef::Binary(k, v) => {
                    assert_eq!(v, [0u8, 1].as_slice());
                    binary_names.push(k.as_str().to_owned())
                }
            }
        }
        assert_eq!(text_names, ["x-color", "x-color", "x-size"]);
        assert_eq!(binary_names, ["x-blob-bin"]);

        let keys: Vec<_> = md
            .keys()
            .map(|k| match k {
                KeyRef::Ascii(_) => 'a',
                KeyRef::Binary(_) => 'b',
            })
            .collect();
        assert_eq!(keys.len(), md.keys().len());
        assert_eq!(keys.iter().filter(|&&c| c == 'b').count(), 1);

        let binaries = md
            .values()
            .filter(|v| matches!(v, ValueRef::Binary(_)))
            .count();
        assert_eq!(binaries, 1);

        for item in md.iter_mut() {
            if let KeyAndMutValueRef::Ascii(k, v) = item
                && k == "x-size"
            {
                *v = text("10");
            }
        }
        for value in md.values_mut() {
            if let ValueRefMut::Binary(v) = value {
                *v = MetadataValue::from_bytes(b"\xff");
            }
        }
        assert_eq!(md.get("x-size").unwrap(), "10");
        assert_eq!(md.get_bin("x-blob-bin").unwrap(), [0xffu8].as_slice());
    }

    #[test]
    fn get_all_walks_both_ways() {
        let md = sample();
        let colors = md.get_all("x-color");
        let forward: Vec<_> = colors.iter().collect();
        let backward: Vec<_> = colors.iter().rev().collect();
        assert_eq!(forward, ["red", "green"]);
        assert_eq!(backward, ["green", "red"]);
        assert!(colors == md.get_all("x-color"));
        assert!(colors != md.get_all("x-size"));
        assert_eq!((&colors).into_iter().count(), 2);
        assert_eq!(colors.into_iter().count(), 2);
    }

    #[test]
    fn entries_cover_the_occupied_and_vacant_cases() {
        let mut md = sample();

        match md.entry("x-new").unwrap() {
            Entry::Vacant(vacant) => {
                assert_eq!(vacant.key(), "x-new");
                let mut occupied = vacant.insert_entry(text("1"));
                occupied.append(text("2"));
                assert_eq!(occupied.iter().count(), 2);
            }
            Entry::Occupied(_) => panic!("x-new should be vacant"),
        }

        let Ok(Entry::Occupied(mut colors)) = md.entry("x-color") else {
            panic!("x-color should be occupied");
        };
        assert_eq!(colors.get(), "red");
        *colors.get_mut() = text("crimson");
        for value in colors.iter_mut() {
            value.set_sensitive(true);
        }
        assert!((&colors).into_iter().all(MetadataValue::is_sensitive));
        let (key, drained) = colors.remove_entry_mult();
        assert_eq!(key, "x-color");
        assert_eq!(drained.collect::<Vec<_>>(), ["crimson", "green"]);
        assert!(!md.contains_key("x-color"));

        let Ok(Entry::Vacant(vacant)) = md.entry_bin("x-key-bin") else {
            panic!("x-key-bin should be vacant");
        };
        assert_eq!(vacant.into_key().as_str(), "x-key-bin");

        let Ok(Entry::Occupied(mut size)) = md.entry("x-size") else {
            panic!("x-size should be occupied");
        };
        assert_eq!(size.insert(text("11")), "9");
        let (key, value) = size.remove_entry();
        assert_eq!((key.as_str(), value), ("x-size", text("11")));

        let e = md.entry("x-new").unwrap();
        assert_eq!(e.key(), "x-new");
        assert_eq!(*e.or_insert(text("ignored")), "1");
        let Ok(Entry::Occupied(new)) = md.entry("x-new") else {
            panic!("x-new should be occupied");
        };
        assert_eq!(new.remove(), "1");

        let Ok(Entry::Occupied(mut blob)) = md.entry_bin("x-blob-bin") else {
            panic!("x-blob-bin should be occupied");
        };
        for value in &mut blob {
            *value = MetadataValue::from_bytes(b"\x02");
        }
        assert_eq!(md.get_bin("x-blob-bin").unwrap(), [2u8].as_slice());
    }

    #[test]
    fn size_and_capacity_track_contents() {
        let mut md = MetadataMap::with_capacity(4);
        assert!(md.capacity() >= 4);
        md.reserve(32);
        assert!(md.capacity() >= 32);
        md.append("x-a", text("1"));
        md.append("x-a", text("2"));
        assert_eq!((md.len(), md.keys_len()), (2, 1));
        md.clear();
        assert!(md.is_empty());
    }

    #[test]
    fn merge_appends_and_keeps_existing_values() {
        let mut md = sample();
        let mut extra = MetadataMap::new();
        extra.append("x-color", text("blue"));
        extra.append("x-color", text("black"));
        extra.insert("x-shape", text("round"));
        extra.insert_bin("x-blob-bin", MetadataValue::from_bytes(b"\x09"));
        md.merge(extra);

        let colors: Vec<_> = md.get_all("x-color").iter().collect();
        assert_eq!(colors, ["red", "green", "blue", "black"]);
        assert_eq!(md.get("x-shape").unwrap(), "round");
        assert_eq!(md.get("x-size").unwrap(), "9");
        let blobs: Vec<_> = md.get_all_bin("x-blob-bin").iter().collect();
        assert_eq!(blobs.len(), 2);
        assert_eq!(blobs[1], [9u8].as_slice());
        assert_eq!(md.len(), 8);

        md.merge(MetadataMap::new());
        assert_eq!(md.len(), 8);
    }

    #[test]
    fn value_drain_is_send_and_sync() {
        fn check<T: Send + Sync>() {}
        check::<ValueDrain<'static, Ascii>>();
        check::<ValueDrain<'static, Binary>>();
    }
}
