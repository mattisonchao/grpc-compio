use bytes::buf::UninitSlice;
use bytes::{Buf, BufMut, Bytes, BytesMut};

/// The bytes of one received message, handed to a [`Decoder`].
///
/// It reads as a [`Buf`] that ends where the message ends, even if more
/// data follows in the connection's buffer.
///
/// [`Decoder`]: super::Decoder
#[derive(Debug)]
pub struct DecodeBuf<'a> {
    source: &'a mut BytesMut,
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
    pub(crate) fn new(source: &'a mut BytesMut, len: usize) -> Self {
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
        self.source.split_to(len).freeze()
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
mod tests {
    use super::*;

    #[test]
    fn decode_buf_stops_at_the_message_end() {
        let mut wire = BytesMut::from(&b"hello|next"[..]);
        {
            let mut msg = DecodeBuf::new(&mut wire, 5);
            assert_eq!(msg.remaining(), 5);
            assert_eq!(msg.chunk(), b"hello");
            assert_eq!(msg.get_u8(), b'h');
            assert_eq!(msg.copy_to_bytes(3), &b"ell"[..]);
            assert_eq!(msg.chunk(), b"o");
            msg.advance(1);
            assert!(!msg.has_remaining());
            assert!(msg.chunk().is_empty());
        }
        assert_eq!(&wire[..], b"|next");
    }

    #[test]
    #[should_panic(expected = "only 2 left")]
    fn decode_buf_refuses_to_read_past_the_message() {
        let mut wire = BytesMut::from(&b"abcdef"[..]);
        let mut msg = DecodeBuf::new(&mut wire, 2);
        msg.advance(3);
    }

    #[test]
    fn encode_buf_appends_to_the_frame() {
        let mut frame = BytesMut::from(&b">>"[..]);
        {
            let mut out = EncodeBuf::new(&mut frame);
            out.reserve(1024);
            assert!(out.chunk_mut().len() >= 1024);
            out.put_slice(b"ab");
            out.put_u16(0x6364);
            out.put_bytes(b'!', 2);
            out.put(&b"--"[..]);
        }
        assert_eq!(&frame[..], b">>abcd!!--");
        assert!(frame.capacity() >= 1024);
    }
}
