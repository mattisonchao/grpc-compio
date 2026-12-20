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
mod settings;
mod streaming;
mod to_send;
mod write;

use std::io;

use crate::Status;

pub use self::buffer::{DecodeBuf, EncodeBuf};
pub use self::compression::{
    CompressionEncoding, CompressionLevel, EnabledCompressionEncodings,
    SingleMessageCompressionOverride,
};
pub(crate) use self::framing::{Chunk, encode_message_in};
pub use self::framing::{
    MAX_SEND_MESSAGE_LEN, MessageDeframer, PREFIX_LEN, decode_message, encode_message,
    message_prefix,
};
pub(crate) use self::outbox::Outbox;
#[cfg(feature = "prost")]
pub use self::prost::{ProstCodec, ProstDecoder, ProstEncoder};
pub use self::settings::BufferSettings;
pub(crate) use self::settings::{DEFAULT_MAX_RECV_MESSAGE_SIZE, DEFAULT_MAX_SEND_MESSAGE_SIZE};
pub(crate) use self::streaming::MessageSource;
pub use self::streaming::Streaming;
pub(crate) use self::to_send::ToSend;
pub use self::write::{Outgoing, ResponseItem, WriteOptions};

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
