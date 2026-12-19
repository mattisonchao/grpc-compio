//! Turning messages into bytes and back.
//!
//! A [`Codec`] pairs an [`Encoder`] for outgoing messages with a [`Decoder`]
//! for incoming ones. The gRPC framing around each message (the compression
//! flag and length prefix) and compression itself are handled here, so a
//! codec only deals with a single message body.

// `EncodeBuf` implements `bytes::BufMut`, which is an `unsafe` trait.
#[allow(unsafe_code)]
mod buffer;
pub(crate) mod compression;
mod framing;
mod outbox;
#[cfg(feature = "prost")]
mod prost;
mod streaming;
mod write;

use std::io;

use crate::Status;

pub use self::buffer::{DecodeBuf, EncodeBuf};
pub use self::compression::{
    CompressionEncoding, EnabledCompressionEncodings, SingleMessageCompressionOverride,
};
pub(crate) use self::framing::{Chunk, encode_message_in};
pub use self::framing::{
    MAX_SEND_MESSAGE_LEN, MessageDeframer, PREFIX_LEN, decode_message, encode_message,
    message_prefix,
};
pub(crate) use self::outbox::Outbox;
#[cfg(feature = "prost")]
pub use self::prost::{ProstCodec, ProstDecoder, ProstEncoder};
pub(crate) use self::streaming::MessageSource;
pub use self::streaming::Streaming;
pub use self::write::{Outgoing, ResponseItem, WriteOptions};

/// A message on its way to a call's outbox, client or server.
pub(crate) enum ToSend {
    /// Sent as it is.
    Plain(bytes::Bytes),
    /// Compressed with the encoding as it is queued, so the call's hooks
    /// and observers see its plain bytes.
    Compress(bytes::Bytes, CompressionEncoding),
    /// Already compressed by the caller: its plain bytes are unknown.
    Compressed(bytes::Bytes),
}

/// Bytes in the prefix gRPC puts before every message: a one-byte
/// compressed flag followed by a big-endian `u32` length.
#[doc(hidden)]
pub const HEADER_SIZE: usize = 1 + 4;

/// Largest message, after decompression, accepted unless configured
/// otherwise: 4 MiB, as in other gRPC implementations.
pub(crate) const DEFAULT_MAX_RECV_MESSAGE_SIZE: usize = 4 << 20;

/// Outgoing messages are not limited unless configured.
pub(crate) const DEFAULT_MAX_SEND_MESSAGE_SIZE: usize = usize::MAX;

/// How a codec wants its message buffers sized.
///
/// `buffer_size` is the capacity allocated up front for each message an
/// encoder writes; the buffer grows beyond it when a message needs more. A
/// larger value avoids reallocating for big messages at the cost of memory
/// per call. It defaults to 8 KiB.
///
/// `yield_threshold` is accepted for compatibility with codecs written for
/// other gRPC libraries; this crate does not use it. It defaults to 32 KiB.
#[derive(Clone, Copy, Debug)]
pub struct BufferSettings {
    pub(crate) buffer_size: usize,
    #[allow(dead_code)]
    yield_threshold: usize,
}

impl BufferSettings {
    /// Settings with the given initial buffer size and yield threshold, both
    /// in bytes.
    pub fn new(buffer_size: usize, yield_threshold: usize) -> Self {
        BufferSettings {
            buffer_size,
            yield_threshold,
        }
    }
}

impl Default for BufferSettings {
    fn default() -> Self {
        BufferSettings::new(8 << 10, 32 << 10)
    }
}

/// A message format: how requests and responses of one RPC are serialized.
///
/// Generated code picks the codec (by default [`ProstCodec`] for protobuf);
/// implement this trait to carry other formats over gRPC.
pub trait Codec {
    /// The message type this side sends.
    type Encode: 'static;
    /// The message type this side receives.
    type Decode: 'static;

    /// Serializes outgoing messages.
    type Encoder: Encoder<Item = Self::Encode, Error = Status> + 'static;
    /// Parses incoming messages.
    type Decoder: Decoder<Item = Self::Decode, Error = Status> + 'static;

    /// Returns an encoder for one call.
    fn encoder(&mut self) -> Self::Encoder;
    /// Returns a decoder for one call.
    fn decoder(&mut self) -> Self::Decoder;
}

/// Writes messages of one type as bytes.
pub trait Encoder {
    /// What gets encoded.
    type Item;

    /// What a failed encode reports. Must be constructible from an I/O error.
    type Error: From<io::Error>;

    /// Appends the serialized form of `item` to `dst`.
    fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Self::Error>;

    /// How buffers for this encoder are sized. The default is
    /// [`BufferSettings::default`].
    fn buffer_settings(&self) -> BufferSettings {
        BufferSettings::default()
    }
}

/// Reads messages of one type from bytes.
pub trait Decoder {
    /// What gets decoded.
    type Item;

    /// What a failed decode reports. Must be constructible from an I/O error.
    type Error: From<io::Error>;

    /// Parses one message.
    ///
    /// `src` holds exactly one message body, already stripped of its gRPC
    /// prefix and decompressed, so the decoder can consume it to the end.
    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error>;

    /// How buffers for this decoder are sized. The default is
    /// [`BufferSettings::default`].
    fn buffer_settings(&self) -> BufferSettings {
        BufferSettings::default()
    }
}
