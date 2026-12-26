use bytes::buf::UninitSlice;
use bytes::{Buf, BufMut, Bytes, BytesMut};

/// The bytes of one received message, handed to a [`Decoder`].
///
/// It reads as a [`Buf`] that ends where the message ends, even if more
/// data follows in the buffer it reads from. It reads the message where
/// it is: [`Buf::copy_to_bytes`] gives a slice of the received bytes, not
/// a copy, so a decoder that keeps `bytes` fields as [`Bytes`] shares them.
/// Such a field keeps the whole received buffer alive while it lives, as
/// in tonic: copy it (`Bytes::copy_from_slice`) before keeping it for long.
///
/// [`Decoder`]: super::Decoder
#[derive(Debug)]
pub struct DecodeBuf<'a> {
    source: &'a mut Bytes,
    left: usize,
}

/// Where an [`Encoder`] writes one outgoing message.
///
/// It is a growable [`BufMut`]; the framing prefix is added separately.
///
/// [`Encoder`]: super::Encoder
#[derive(Debug)]
pub struct EncodeBuf<'a> {
    sink: &'a mut BytesMut,
}

impl<'a> DecodeBuf<'a> {
    /// Exposes the first `len` bytes of `source`. Bytes the decoder reads
    /// are removed from `source`.
    pub(crate) fn new(source: &'a mut Bytes, len: usize) -> Self {
        debug_assert!(len <= source.len(), "message is longer than its buffer");
        DecodeBuf { source, left: len }
    }

    fn check(&self, wanted: usize) {
        assert!(
            wanted <= self.left,
            "tried to read {wanted} bytes with only {} left in the message",
            self.left
        );
    }
}

impl Buf for DecodeBuf<'_> {
    #[inline]
    fn remaining(&self) -> usize {
        self.left
    }

    #[inline]
    fn chunk(&self) -> &[u8] {
        let available = self.source.chunk();
        &available[..available.len().min(self.left)]
    }

    #[inline]
    fn advance(&mut self, cnt: usize) {
        self.check(cnt);
        self.source.advance(cnt);
        self.left -= cnt;
    }

    #[inline]
    fn copy_to_bytes(&mut self, len: usize) -> Bytes {
        self.check(len);
        self.left -= len;
        self.source.split_to(len)
    }
}

impl<'a> EncodeBuf<'a> {
    pub(crate) fn new(sink: &'a mut BytesMut) -> Self {
        EncodeBuf { sink }
    }

    /// Makes room for at least `additional` more bytes, possibly more, so a
    /// large message can be written without repeated reallocation.
    #[inline]
    pub fn reserve(&mut self, additional: usize) {
        self.sink.reserve(additional);
    }
}

// SAFETY: every method forwards to the wrapped `BytesMut`, which upholds the
// `BufMut` contract itself.
unsafe impl BufMut for EncodeBuf<'_> {
    #[inline]
    fn remaining_mut(&self) -> usize {
        self.sink.remaining_mut()
    }

    #[inline]
    unsafe fn advance_mut(&mut self, cnt: usize) {
        // SAFETY: the caller guarantees `cnt` bytes of `chunk_mut` were
        // initialised, which is the same promise `BytesMut` needs.
        unsafe { self.sink.advance_mut(cnt) }
    }

    #[inline]
    fn chunk_mut(&mut self) -> &mut UninitSlice {
        self.sink.chunk_mut()
    }

    #[inline]
    fn put<B: Buf>(&mut self, src: B)
    where
        Self: Sized,
    {
        self.sink.put(src);
    }

    #[inline]
    fn put_slice(&mut self, src: &[u8]) {
        self.sink.extend_from_slice(src);
    }

    #[inline]
    fn put_bytes(&mut self, val: u8, cnt: usize) {
        self.sink.put_bytes(val, cnt);
    }
}

#[cfg(test)]
mod tests;
