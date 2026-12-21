use super::*;

// ===== iterators over the whole map =====

/// Iterator over every name/value pair of a [`MetadataMap`].
#[derive(Debug)]
pub struct Iter<'a> {
    pub(super) inner: header::Iter<'a, HeaderValue>,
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
    pub(super) inner: header::IterMut<'a, HeaderValue>,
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
    pub(super) inner: header::Keys<'a, HeaderValue>,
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
    pub(super) inner: header::Iter<'a, HeaderValue>,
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
    pub(super) inner: header::IterMut<'a, HeaderValue>,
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
    pub(super) inner: Option<header::GetAll<'a, HeaderValue>>,
    pub(super) encoding: PhantomData<VE>,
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
    pub(super) inner: Option<header::ValueIter<'a, HeaderValue>>,
    pub(super) encoding: PhantomData<VE>,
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
    pub(super) inner: header::ValueIterMut<'a, HeaderValue>,
    pub(super) encoding: PhantomData<VE>,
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
    pub(super) inner: header::ValueDrain<'a, HeaderValue>,
    pub(super) encoding: PhantomData<VE>,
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
