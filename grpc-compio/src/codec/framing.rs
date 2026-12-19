// Copyright 2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Adapted from Oxia crates/oxia-common/src/rpc/grpc.rs (at f07ffb00) for grpc-compio.

//! gRPC message framing: a one-byte compression flag and a four-byte
//! big-endian length before each message.

use std::collections::VecDeque;
use std::io::IoSlice;

use bytes::{Buf, Bytes, BytesMut};

use super::compression::{CompressionEncoding, decompress};
use super::{DecodeBuf, Decoder, EncodeBuf, Encoder};
use crate::{Code, Status};

/// The length of the prefix of a message: a byte that says whether it is
/// compressed, then its length in four bytes, big-endian.
pub const PREFIX_LEN: usize = 5;

/// The largest message that can be sent: grpc-go's limit, `i32::MAX`, less
/// the prefix, so a message with its prefix fits in what h2 takes at once.
pub const MAX_SEND_MESSAGE_LEN: usize = i32::MAX as usize - PREFIX_LEN;

/// The prefix of an uncompressed message of `len` bytes.
///
/// Fails with `ResourceExhausted`, as grpc-go does, for a message longer than
/// [`MAX_SEND_MESSAGE_LEN`].
pub fn message_prefix(len: usize) -> Result<[u8; PREFIX_LEN], Status> {
    if len > MAX_SEND_MESSAGE_LEN {
        return Err(Status::new(
            Code::ResourceExhausted,
            format!("message of {len} bytes is over the limit of {MAX_SEND_MESSAGE_LEN} bytes"),
        ));
    }
    let len = u32::try_from(len).expect("checked: at most MAX_SEND_MESSAGE_LEN");
    let [a, b, c, d] = len.to_be_bytes();
    Ok([0, a, b, c, d])
}

/// Encodes `item` with `encoder` into a message without its prefix, in a
/// buffer sized to the message (for an encoder that reserves what it needs,
/// as prost's does).
///
/// Fails with `ResourceExhausted` when the encoded message is longer than
/// `max_len`, as tonic does for `max_encoding_message_size`.
pub fn encode_message<E>(encoder: &mut E, item: E::Item, max_len: usize) -> Result<Bytes, Status>
where
    E: Encoder<Error = Status>,
{
    encode_message_in(encoder, item, max_len, &mut BytesMut::new())
}

/// As [`encode_message`], but in `buf`, a buffer kept for the messages of a
/// stream: each message is split off it, so small messages share one
/// allocation (of the encoder's buffer size) instead of one each. `buf`
/// is left empty.
pub(crate) fn encode_message_in<E>(
    encoder: &mut E,
    item: E::Item,
    max_len: usize,
    buf: &mut BytesMut,
) -> Result<Bytes, Status>
where
    E: Encoder<Error = Status>,
{
    debug_assert!(buf.is_empty());
    if buf.capacity() == 0 {
        buf.reserve(encoder.buffer_settings().buffer_size);
    }
    if let Err(status) = encoder.encode(item, &mut EncodeBuf::new(buf)) {
        buf.clear();
        return Err(status);
    }
    let limit = max_len.min(MAX_SEND_MESSAGE_LEN);
    if buf.len() > limit {
        let len = buf.len();
        buf.clear();
        return Err(Status::new(
            Code::OutOfRange,
            format!(
                "Error, encoded message length too large: found {len} bytes, the limit is: {limit} bytes"
            ),
        ));
    }
    Ok(buf.split().freeze())
}

/// Decodes one message (without its prefix) with `decoder`.
///
/// A decoder that returns no item for a whole message is an `Internal` error:
/// every message carries exactly one item.
pub fn decode_message<D>(decoder: &mut D, message: Bytes) -> Result<D::Item, Status>
where
    D: Decoder<Error = Status>,
{
    let len = message.len();
    let mut buf = BytesMut::from(message);
    let item = decoder.decode(&mut DecodeBuf::new(&mut buf, len))?;
    item.ok_or_else(|| Status::internal("the decoder returned no message"))
}

/// A message after its prefix, as one buffer that h2 sends without copying
/// the message.
#[derive(Debug)]
pub(crate) struct Chunk {
    prefix: [u8; PREFIX_LEN],
    /// The bytes of the prefix that went out already.
    sent: usize,
    message: Bytes,
}

impl Chunk {
    /// `message` after its prefix, or the status of [`message_prefix`] for a
    /// message longer than [`MAX_SEND_MESSAGE_LEN`].
    pub(crate) fn new(message: Bytes) -> Result<Self, Status> {
        Ok(Chunk {
            prefix: message_prefix(message.len())?,
            sent: 0,
            message,
        })
    }

    /// `message` after `prefix`.
    pub(crate) fn with_prefix(prefix: [u8; PREFIX_LEN], message: Bytes) -> Self {
        Chunk {
            prefix,
            sent: 0,
            message,
        }
    }

    /// Bytes that already hold their framing (or none, to end a stream).
    pub(crate) fn raw(bytes: Bytes) -> Self {
        Chunk {
            prefix: [0; PREFIX_LEN],
            sent: PREFIX_LEN,
            message: bytes,
        }
    }

    /// `message`, compressed with the call's encoding, after its prefix with
    /// the compressed flag.
    pub(crate) fn compressed(message: Bytes) -> Result<Self, Status> {
        let mut chunk = Chunk::new(message)?;
        chunk.prefix[0] = 1;
        Ok(chunk)
    }

    /// No bytes, to end a stream with no message.
    pub(crate) fn end() -> Self {
        Chunk::raw(Bytes::new())
    }
}

impl Buf for Chunk {
    fn remaining(&self) -> usize {
        PREFIX_LEN - self.sent + self.message.len()
    }

    fn chunk(&self) -> &[u8] {
        if self.sent < PREFIX_LEN {
            &self.prefix[self.sent..]
        } else {
            &self.message
        }
    }

    fn advance(&mut self, cnt: usize) {
        let in_prefix = cnt.min(PREFIX_LEN - self.sent);
        self.sent += in_prefix;
        self.message.advance(cnt - in_prefix);
    }

    fn chunks_vectored<'a>(&'a self, dst: &mut [IoSlice<'a>]) -> usize {
        let parts = [&self.prefix[self.sent..], &self.message[..]];
        let parts = parts.into_iter().filter(|part| !part.is_empty());
        dst.iter_mut()
            .zip(parts)
            .map(|(slot, part)| *slot = IoSlice::new(part))
            .count()
    }
}

/// Takes the messages of a stream out of the bytes that arrive for it.
///
/// A message that arrives in one chunk is taken without a copy, as a part of
/// that chunk. One that spans chunks is copied into a buffer of its own.
#[derive(Debug)]
pub struct MessageDeframer {
    /// The chunks that arrived and aren't taken yet: the first one in part.
    chunks: VecDeque<Bytes>,
    /// The bytes in `chunks`.
    buffered: usize,
    /// The longest message that it takes.
    max_len: usize,
    /// The encoding of compressed messages: `None` refuses them.
    encoding: Option<CompressionEncoding>,
}

impl MessageDeframer {
    /// A deframer that refuses a message longer than `max_len`.
    pub fn new(max_len: usize) -> Self {
        Self {
            chunks: VecDeque::new(),
            buffered: 0,
            max_len,
            encoding: None,
        }
    }

    /// Adds the bytes that arrived next.
    pub fn push(&mut self, chunk: Bytes) {
        if !chunk.is_empty() {
            self.buffered += chunk.len();
            self.chunks.push_back(chunk);
        }
    }

    /// Sets the encoding of the messages with the compressed flag, from the
    /// call's `grpc-encoding`. With none (the default), such a message fails
    /// with `Internal`.
    pub fn set_encoding(&mut self, encoding: Option<CompressionEncoding>) {
        self.encoding = encoding;
    }

    /// Changes the longest message it takes.
    pub fn set_max_len(&mut self, max_len: usize) {
        self.max_len = max_len;
    }

    /// The bytes that arrived and aren't taken yet.
    pub fn buffered(&self) -> usize {
        self.buffered
    }

    /// The length of the next message with its prefix, once its prefix has
    /// arrived, whether or not the message is longer than the limit.
    pub fn next_len(&self) -> Option<usize> {
        let [_, a, b, c, d] = self.prefix()?;
        Some(PREFIX_LEN + u32::from_be_bytes([a, b, c, d]) as usize)
    }

    /// The next message, once it has arrived whole, and `None` until then.
    ///
    /// The failures use grpc-go's codes, at the points where grpc-go fails:
    ///
    /// - a message longer than the limit fails with `ResourceExhausted` as
    ///   soon as its prefix arrives,
    /// - a compressed message fails with `Internal` once it has arrived
    ///   whole when the call has no encoding (see [`set_encoding`]),
    /// - a compressed message that doesn't decompress fails with `Internal`,
    ///   and one that decompresses to more than the limit fails with
    ///   `ResourceExhausted`, without decompressing past the limit,
    /// - an unknown flag fails with `Internal`.
    ///
    /// After an error the stream is to be ended.
    ///
    /// [`set_encoding`]: MessageDeframer::set_encoding
    pub fn take_message(&mut self) -> Result<Option<Bytes>, Status> {
        let Some([format, a, b, c, d]) = self.prefix() else {
            return Ok(None);
        };
        let len = u32::from_be_bytes([a, b, c, d]) as usize;
        if len > self.max_len {
            return Err(Status::new(
                Code::ResourceExhausted,
                format!(
                    "message of {len} bytes is over the limit of {} bytes",
                    self.max_len
                ),
            ));
        }
        if self.buffered < PREFIX_LEN + len {
            return Ok(None);
        }
        let encoding = match (format, self.encoding) {
            (0, _) => None,
            (1, Some(encoding)) => Some(encoding),
            (1, None) => {
                return Err(Status::new(
                    Code::Internal,
                    "compressed message on a call with no encoding",
                ));
            }
            (format, _) => {
                return Err(Status::new(
                    Code::Internal,
                    format!("unknown message format {format}"),
                ));
            }
        };
        self.skip(PREFIX_LEN);
        let message = self.take(len);
        match encoding {
            None => Ok(Some(message)),
            Some(encoding) => decompress(encoding, &message, self.max_len).map(Some),
        }
    }

    /// The prefix of the next message, once it has arrived.
    fn prefix(&self) -> Option<[u8; PREFIX_LEN]> {
        if self.buffered < PREFIX_LEN {
            return None;
        }
        let mut prefix = [0; PREFIX_LEN];
        let mut filled = 0;
        for chunk in &self.chunks {
            let n = (PREFIX_LEN - filled).min(chunk.len());
            prefix[filled..filled + n].copy_from_slice(&chunk[..n]);
            filled += n;
            if filled == PREFIX_LEN {
                break;
            }
        }
        Some(prefix)
    }

    /// Drops the next `len` bytes, which have arrived.
    fn skip(&mut self, mut len: usize) {
        self.buffered -= len;
        while len > 0 {
            let first = &mut self.chunks[0];
            if first.len() > len {
                first.advance(len);
                return;
            }
            len -= first.len();
            self.chunks.pop_front();
        }
    }

    /// Takes the next `len` bytes, which have arrived.
    fn take(&mut self, len: usize) -> Bytes {
        if len == 0 {
            return Bytes::new();
        }
        self.buffered -= len;
        let first = &mut self.chunks[0];
        if first.len() > len {
            return first.split_to(len);
        }
        if first.len() == len {
            return self.chunks.pop_front().expect("checked: a first chunk");
        }
        let mut taken = BytesMut::with_capacity(len);
        while taken.len() < len {
            let first = &mut self.chunks[0];
            let n = (len - taken.len()).min(first.len());
            taken.extend_from_slice(&first[..n]);
            if n == first.len() {
                self.chunks.pop_front();
            } else {
                first.advance(n);
            }
        }
        taken.freeze()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn framed(message: &[u8]) -> Bytes {
        let mut out = BytesMut::new();
        out.extend_from_slice(&message_prefix(message.len()).unwrap());
        out.extend_from_slice(message);
        out.freeze()
    }

    /// Writes its item's bytes, and fails on an empty item.
    struct Raw;

    impl Encoder for Raw {
        type Item = Vec<u8>;
        type Error = Status;

        fn encode(&mut self, item: Vec<u8>, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
            if item.is_empty() {
                return Err(Status::internal("empty"));
            }
            bytes::BufMut::put_slice(dst, &item);
            Ok(())
        }
    }

    #[test]
    fn messages_of_a_stream_share_one_buffer() {
        let mut buf = BytesMut::new();
        let a = encode_message_in(&mut Raw, b"one".to_vec(), 1024, &mut buf).unwrap();
        let b = encode_message_in(&mut Raw, b"two".to_vec(), 1024, &mut buf).unwrap();
        assert_eq!((&a[..], &b[..]), (&b"one"[..], &b"two"[..]));
        // `b` follows `a` in the same allocation.
        assert_eq!(a.as_ptr().wrapping_add(a.len()), b.as_ptr());
        assert!(buf.is_empty());
        // A failure, or a message over the limit, leaves the buffer empty.
        assert!(encode_message_in(&mut Raw, Vec::new(), 1024, &mut buf).is_err());
        assert!(buf.is_empty());
        let err = encode_message_in(&mut Raw, vec![1; 9], 8, &mut buf).unwrap_err();
        assert_eq!(err.code(), Code::OutOfRange);
        assert!(buf.is_empty());
        let c = encode_message_in(&mut Raw, b"three".to_vec(), 1024, &mut buf).unwrap();
        assert_eq!(&c[..], b"three");
    }

    #[test]
    fn whole_message_in_one_chunk_is_not_copied() {
        let chunk = framed(b"hello");
        let mut d = MessageDeframer::new(1024);
        d.push(chunk.clone());
        let m = d.take_message().unwrap().unwrap();
        assert_eq!(&m[..], b"hello");
        // Same allocation: a slice of the pushed chunk.
        assert_eq!(m.as_ptr(), chunk[PREFIX_LEN..].as_ptr());
        assert_eq!(d.buffered(), 0);
    }

    #[test]
    fn message_split_at_every_byte() {
        let all = framed(b"split across chunks");
        for cut in 1..all.len() {
            let mut d = MessageDeframer::new(1024);
            d.push(all.slice(..cut));
            if cut < all.len() {
                assert!(d.take_message().unwrap().is_none(), "cut {cut}");
            }
            d.push(all.slice(cut..));
            assert_eq!(
                &d.take_message().unwrap().unwrap()[..],
                b"split across chunks"
            );
        }
    }

    #[test]
    fn several_messages_in_one_chunk() {
        let mut both = BytesMut::new();
        both.extend_from_slice(&framed(b"a"));
        both.extend_from_slice(&framed(b""));
        both.extend_from_slice(&framed(b"ccc"));
        let mut d = MessageDeframer::new(1024);
        d.push(both.freeze());
        assert_eq!(&d.take_message().unwrap().unwrap()[..], b"a");
        assert_eq!(&d.take_message().unwrap().unwrap()[..], b"");
        assert_eq!(&d.take_message().unwrap().unwrap()[..], b"ccc");
        assert!(d.take_message().unwrap().is_none());
    }

    #[test]
    fn oversize_fails_as_soon_as_prefix_arrives() {
        let mut d = MessageDeframer::new(4);
        d.push(Bytes::copy_from_slice(&message_prefix(5).unwrap()));
        let err = d.take_message().unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
    }

    #[test]
    fn compressed_flag_without_encoding_is_internal() {
        let mut d = MessageDeframer::new(1024);
        d.push(Bytes::from_static(&[1, 0, 0, 0, 1, 7]));
        assert_eq!(d.take_message().unwrap_err().code(), Code::Internal);
    }

    #[test]
    #[cfg(feature = "gzip")]
    fn compressed_and_plain_messages_mix_once_an_encoding_is_set() {
        let encoding = CompressionEncoding::Gzip;
        let packed = super::super::compression::compress(encoding, b"packed").unwrap();
        let mut all = BytesMut::new();
        all.extend_from_slice(&[1]);
        all.extend_from_slice(&(packed.len() as u32).to_be_bytes());
        all.extend_from_slice(&packed);
        all.extend_from_slice(&framed(b"plain"));
        let mut d = MessageDeframer::new(1024);
        d.set_encoding(Some(encoding));
        d.push(all.freeze());
        assert_eq!(&d.take_message().unwrap().unwrap()[..], b"packed");
        assert_eq!(&d.take_message().unwrap().unwrap()[..], b"plain");
        assert!(d.take_message().unwrap().is_none());
    }

    #[test]
    #[cfg(feature = "gzip")]
    fn decompressed_message_over_the_limit_is_resource_exhausted() {
        let encoding = CompressionEncoding::Gzip;
        let packed = super::super::compression::compress(encoding, &[0; 4096]).unwrap();
        let mut chunk = Chunk::compressed(packed).unwrap();
        let mut d = MessageDeframer::new(1024);
        d.set_encoding(Some(encoding));
        d.push(chunk.copy_to_bytes(chunk.remaining()));
        assert_eq!(
            d.take_message().unwrap_err().code(),
            Code::ResourceExhausted
        );
    }

    #[test]
    fn unknown_flag_is_internal() {
        let mut d = MessageDeframer::new(1024);
        d.push(Bytes::from_static(&[9, 0, 0, 0, 0]));
        assert_eq!(d.take_message().unwrap_err().code(), Code::Internal);
    }

    #[test]
    fn chunk_writes_prefix_then_message() {
        let mut c = Chunk::new(Bytes::from_static(b"xyz")).unwrap();
        assert_eq!(c.remaining(), 8);
        let mut out = Vec::new();
        while c.has_remaining() {
            let n = c.chunk().len().min(2);
            out.extend_from_slice(&c.chunk()[..n]);
            c.advance(n);
        }
        assert_eq!(out, [0, 0, 0, 0, 3, b'x', b'y', b'z']);
        assert_eq!(Chunk::end().remaining(), 0);
    }

    #[test]
    fn next_len_includes_prefix() {
        let mut d = MessageDeframer::new(1024);
        assert_eq!(d.next_len(), None);
        d.push(framed(b"four"));
        assert_eq!(d.next_len(), Some(PREFIX_LEN + 4));
    }
}
