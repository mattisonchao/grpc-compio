//! Length-prefixed gRPC messages.
//!
//! On the wire every message follows five bytes: a flag (1 when the
//! message is compressed, else 0) and the message length as a big-endian
//! `u32`.

use std::collections::VecDeque;
use std::io::{Cursor, IoSlice};

use bytes::buf::Chain;
use bytes::{Buf, Bytes, BytesMut};

use super::compression::{CompressionEncoding, decompress};
use super::{DecodeBuf, Decoder, EncodeBuf, Encoder};
use crate::{Code, Status};

/// The length of the flag and length before every message.
pub const PREFIX_LEN: usize = 5;

/// The longest message that may be sent: with its prefix it stays within
/// `i32::MAX` bytes, the limit gRPC implementations share.
pub const MAX_SEND_MESSAGE_LEN: usize = i32::MAX as usize - PREFIX_LEN;

/// The flag of a compressed message.
const COMPRESSED: u8 = 1;

/// The prefix of an uncompressed message `len` bytes long, or
/// `ResourceExhausted` past [`MAX_SEND_MESSAGE_LEN`].
pub fn message_prefix(len: usize) -> Result<[u8; PREFIX_LEN], Status> {
    let Some(len) = u32::try_from(len)
        .ok()
        .filter(|_| len <= MAX_SEND_MESSAGE_LEN)
    else {
        return Err(Status::new(
            Code::ResourceExhausted,
            format!("cannot send a message of {len} bytes: at most {MAX_SEND_MESSAGE_LEN} fit"),
        ));
    };
    let mut prefix = [0; PREFIX_LEN];
    prefix[1..].copy_from_slice(&len.to_be_bytes());
    Ok(prefix)
}

/// Encodes `item` (without a prefix) into a buffer of its own. A message
/// longer than `max_len` fails with `ResourceExhausted`.
pub fn encode_message<E>(encoder: &mut E, item: E::Item, max_len: usize) -> Result<Bytes, Status>
where
    E: Encoder<Error = Status>,
{
    encode_message_in(encoder, item, max_len, &mut BytesMut::new())
}

/// Encodes `item` (without a prefix) at the start of `scratch`, a buffer a
/// stream keeps for its messages, and splits it off. Small messages thus
/// share the allocation of `scratch`, which is sized from the encoder's
/// buffer settings the first time. `scratch` is empty after, whatever
/// happened.
///
/// A message longer than `max_len` fails with `ResourceExhausted`, as
/// gRPC C++ and grpc-go fail a send over the limit.
pub(crate) fn encode_message_in<E>(
    encoder: &mut E,
    item: E::Item,
    max_len: usize,
    scratch: &mut BytesMut,
) -> Result<Bytes, Status>
where
    E: Encoder<Error = Status>,
{
    debug_assert!(scratch.is_empty(), "scratch holds a message already");
    if scratch.capacity() == 0 {
        scratch.reserve(encoder.buffer_settings().buffer_size);
    }
    let encoded = encoder.encode(item, &mut EncodeBuf::new(scratch));
    let len = scratch.len();
    let max_len = max_len.min(MAX_SEND_MESSAGE_LEN);
    let fits = len <= max_len;
    let message = scratch.split().freeze();
    encoded?;
    if !fits {
        return Err(Status::new(
            Code::ResourceExhausted,
            format!("encoded message is {len} bytes, over the {max_len} byte limit"),
        ));
    }
    Ok(message)
}

/// Decodes one message (its prefix already removed). A decoder must give
/// one item per message; none is an `Internal` error.
pub fn decode_message<D>(decoder: &mut D, message: Bytes) -> Result<D::Item, Status>
where
    D: Decoder<Error = Status>,
{
    let len = message.len();
    // Read in place: a message that came in one piece shares the
    // connection's buffer, and copying it out would cost a copy per message.
    let mut buf = message;
    match decoder.decode(&mut DecodeBuf::new(&mut buf, len))? {
        Some(item) => Ok(item),
        None => Err(Status::internal("the decoder gave no item for a message")),
    }
}

/// What goes on an HTTP/2 stream: a prefix (maybe already sent, or none)
/// followed by a body, which is never copied.
#[derive(Debug)]
pub(crate) struct Chunk(Chain<Cursor<[u8; PREFIX_LEN]>, Bytes>);

impl Chunk {
    /// `message` after its own prefix; fails as [`message_prefix`] does.
    #[cfg(test)]
    pub(crate) fn new(message: Bytes) -> Result<Self, Status> {
        Ok(Chunk::with_prefix(message_prefix(message.len())?, message))
    }

    /// `message` after its compressed-flag prefix; fails as
    /// [`message_prefix`] does.
    #[cfg(test)]
    pub(crate) fn compressed(message: Bytes) -> Result<Self, Status> {
        let mut prefix = message_prefix(message.len())?;
        prefix[0] = COMPRESSED;
        Ok(Chunk::with_prefix(prefix, message))
    }

    /// `body` after the given `prefix`.
    pub(crate) fn with_prefix(prefix: [u8; PREFIX_LEN], body: Bytes) -> Self {
        Chunk(Cursor::new(prefix).chain(body))
    }

    /// Bytes that are framed already (a batch of messages), without a
    /// prefix of their own.
    pub(crate) fn raw(framed: Bytes) -> Self {
        let mut prefix = Cursor::new([0; PREFIX_LEN]);
        prefix.set_position(PREFIX_LEN as u64);
        Chunk(prefix.chain(framed))
    }

    /// A copy of what is left of the chunk, sharing its body: what a
    /// redirected call sends again.
    #[cfg(feature = "client")]
    pub(crate) fn duplicate(&self) -> Self {
        Chunk(self.0.first_ref().clone().chain(self.0.last_ref().clone()))
    }

    /// Nothing: ends a stream without sending more.
    pub(crate) fn end() -> Self {
        Chunk::raw(Bytes::new())
    }
}

impl Buf for Chunk {
    fn remaining(&self) -> usize {
        self.0.remaining()
    }

    fn chunk(&self) -> &[u8] {
        self.0.chunk()
    }

    fn advance(&mut self, cnt: usize) {
        self.0.advance(cnt);
    }

    fn chunks_vectored<'a>(&'a self, dst: &mut [IoSlice<'a>]) -> usize {
        self.0.chunks_vectored(dst)
    }
}

/// A message's flag and length, read off the front of the stream.
#[derive(Debug, Clone, Copy)]
struct Header {
    flag: u8,
    len: usize,
}

/// Splits the bytes that arrive on a stream into its messages.
///
/// Bytes are kept as they arrived. A message within one arrival is handed
/// out as a slice of it, without a copy; only a message spread over several
/// arrivals is copied together.
#[derive(Debug)]
pub(crate) struct MessageDeframer {
    arrived: VecDeque<Bytes>,
    /// The bytes in `arrived`.
    len: usize,
    max_len: usize,
    /// How compressed messages are compressed; `None` refuses them.
    encoding: Option<CompressionEncoding>,
    /// The last message taken had the compressed flag.
    last_compressed: bool,
    /// The size on the wire (compressed, without its prefix) of the last
    /// message taken.
    last_wire_len: usize,
    /// The first message, already decompressed with this encoding: a call
    /// whose first message was read for its router.
    #[cfg(feature = "server")]
    decompressed: Option<(CompressionEncoding, Bytes)>,
}

impl MessageDeframer {
    /// A deframer that takes messages of at most `max_len` bytes.
    pub fn new(max_len: usize) -> Self {
        MessageDeframer {
            arrived: VecDeque::new(),
            len: 0,
            max_len,
            encoding: None,
            last_compressed: false,
            last_wire_len: 0,
            #[cfg(feature = "server")]
            decompressed: None,
        }
    }

    /// Adds bytes that arrived.
    pub fn push(&mut self, bytes: Bytes) {
        if bytes.is_empty() {
            return;
        }
        self.len += bytes.len();
        self.arrived.push_back(bytes);
    }

    /// The encoding of compressed messages, from the call's `grpc-encoding`.
    /// Without one (the default) a compressed message is an `Internal`
    /// error.
    pub fn set_encoding(&mut self, encoding: Option<CompressionEncoding>) {
        self.encoding = encoding;
    }

    /// Sets the longest message taken.
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    pub fn set_max_len(&mut self, max_len: usize) {
        self.max_len = max_len;
    }

    /// The bytes that arrived and were not taken.
    pub fn buffered(&self) -> usize {
        self.len
    }

    /// The longest message taken.
    #[cfg(feature = "server")]
    pub(crate) fn max_len(&self) -> usize {
        self.max_len
    }

    /// Drops every byte that arrived and was not taken.
    #[cfg(feature = "server")]
    pub(crate) fn clear(&mut self) {
        self.arrived.clear();
        self.len = 0;
        self.decompressed = None;
    }

    /// Takes `message`, decompressed with `encoding` already (for a
    /// router), as the next message: only if that is the first one taken, it
    /// arrives compressed, and the call's encoding is `encoding` then.
    #[cfg(feature = "server")]
    pub(crate) fn set_decompressed(&mut self, encoding: CompressionEncoding, message: Bytes) {
        self.decompressed = Some((encoding, message));
    }

    /// Whether the last message taken arrived compressed (its flag was 1).
    pub fn is_last_compressed(&self) -> bool {
        self.last_compressed
    }

    /// The length of the next message, prefix included, once the prefix is
    /// here (even when the message is too long to take).
    pub fn next_len(&self) -> Option<usize> {
        self.header().map(|header| PREFIX_LEN + header.len)
    }

    /// The next message once all of it is here, `None` before.
    ///
    /// Errors, after which the stream is to be ended:
    ///
    /// - `ResourceExhausted` for a message longer than the limit, as soon as
    ///   its prefix is here, and for one that decompresses past the limit
    ///   (decompression stops there);
    /// - `Internal` for a compressed message when no encoding was set (see
    ///   [`set_encoding`](MessageDeframer::set_encoding)), for one that does
    ///   not decompress, and for a flag other than 0 or 1; these once the
    ///   whole message is here.
    pub fn take_message(&mut self) -> Result<Option<Bytes>, Status> {
        let Some(Header { flag, len }) = self.header() else {
            return Ok(None);
        };
        if len > self.max_len {
            return Err(Status::new(
                Code::ResourceExhausted,
                format!(
                    "received a message of {len} bytes, over the {} byte limit",
                    self.max_len
                ),
            ));
        }
        if self.len < PREFIX_LEN + len {
            return Ok(None);
        }
        let encoding = match flag {
            0 => None,
            COMPRESSED => Some(self.encoding.ok_or_else(|| {
                Status::new(
                    Code::Internal,
                    "received a compressed message, but the call has no encoding",
                )
            })?),
            other => {
                return Err(Status::new(
                    Code::Internal,
                    format!("received a message with the unknown flag {other}"),
                ));
            }
        };
        // The copy a router made stands in for the first message taken only.
        #[cfg(feature = "server")]
        let decompressed = self.decompressed.take();
        self.drop_front(PREFIX_LEN);
        let body = self.split_front(len);
        self.last_compressed = encoding.is_some();
        self.last_wire_len = len;
        match encoding {
            None => Ok(Some(body)),
            Some(encoding) => {
                #[cfg(feature = "server")]
                if let Some((decompressed_with, message)) = decompressed
                    && decompressed_with == encoding
                    && message.len() <= self.max_len
                {
                    return Ok(Some(message));
                }
                decompress(encoding, &body, self.max_len).map(Some)
            }
        }
    }

    /// The size on the wire of the last message [`take_message`] returned:
    /// as sent (compressed, if it was), without its 5-byte prefix.
    ///
    /// [`take_message`]: Self::take_message
    pub(crate) fn last_wire_len(&self) -> usize {
        self.last_wire_len
    }

    /// The header at the front, once all five bytes are here.
    fn header(&self) -> Option<Header> {
        if self.len < PREFIX_LEN {
            return None;
        }
        let mut prefix = [0u8; PREFIX_LEN];
        let mut at = 0;
        for bytes in &self.arrived {
            let n = bytes.len().min(PREFIX_LEN - at);
            prefix[at..at + n].copy_from_slice(&bytes[..n]);
            at += n;
            if at == PREFIX_LEN {
                break;
            }
        }
        let [flag, length @ ..] = prefix;
        Some(Header {
            flag,
            len: u32::from_be_bytes(length) as usize,
        })
    }

    /// Discards `n` bytes off the front; they are all here.
    fn drop_front(&mut self, mut n: usize) {
        self.len -= n;
        while n > 0 {
            let front = self.arrived.front_mut().expect("the bytes are here");
            if n < front.len() {
                front.advance(n);
                return;
            }
            n -= front.len();
            self.arrived.pop_front();
        }
    }

    /// Takes `n` bytes off the front; they are all here.
    fn split_front(&mut self, n: usize) -> Bytes {
        let Some(front) = self.arrived.front_mut() else {
            debug_assert_eq!(n, 0);
            return Bytes::new();
        };
        // Within the first arrival: a slice of it.
        if n <= front.len() {
            self.len -= n;
            let body = front.split_to(n);
            if front.is_empty() {
                self.arrived.pop_front();
            }
            return body;
        }
        // Spread over several: copied together.
        let mut body = BytesMut::with_capacity(n);
        while body.len() < n {
            let front = self.arrived.front_mut().expect("the bytes are here");
            let take = front.len().min(n - body.len());
            body.extend_from_slice(&front.split_to(take));
            if front.is_empty() {
                self.arrived.pop_front();
            }
        }
        self.len -= n;
        body.freeze()
    }
}

#[cfg(test)]
mod tests;
