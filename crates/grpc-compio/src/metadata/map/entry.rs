use super::*;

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
    pub(super) inner: header::VacantEntry<'a, HeaderValue>,
    pub(super) encoding: PhantomData<VE>,
}

/// A name with one or more values.
#[derive(Debug)]
pub struct OccupiedEntry<'a, VE: ValueEncoding> {
    pub(super) inner: header::OccupiedEntry<'a, HeaderValue>,
    pub(super) encoding: PhantomData<VE>,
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
