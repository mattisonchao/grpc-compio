//! Protobuf messages through [`prost`].

use std::marker::PhantomData;

use prost::Message;

use super::{BufferSettings, Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use crate::Status;

/// The protobuf codec (`application/grpc+proto`): sends `T` and receives
/// `U`, both [`prost`] messages. Generated code uses it by default.
#[derive(Debug, Clone)]
pub struct ProstCodec<T, U> {
    types: PhantomData<(T, U)>,
}

impl<T, U> ProstCodec<T, U> {
    /// A codec with default [`BufferSettings`]. To choose buffer sizes, build
    /// a custom codec from [`raw_encoder`](Self::raw_encoder) and
    /// [`raw_decoder`](Self::raw_decoder).
    pub fn new() -> Self {
        ProstCodec { types: PhantomData }
    }
}

impl<T, U> Default for ProstCodec<T, U> {
    fn default() -> Self {
        ProstCodec::new()
    }
}

impl<T, U> ProstCodec<T, U>
where
    T: Message + 'static,
    U: Message + Default + 'static,
{
    /// The encoder this codec uses, but with the given buffer settings; a
    /// building block for codecs of your own.
    pub fn raw_encoder(settings: BufferSettings) -> <Self as Codec>::Encoder {
        ProstEncoder::new(settings)
    }

    /// The decoder this codec uses, but with the given buffer settings; a
    /// building block for codecs of your own.
    pub fn raw_decoder(settings: BufferSettings) -> <Self as Codec>::Decoder {
        ProstDecoder::new(settings)
    }
}

impl<T, U> Codec for ProstCodec<T, U>
where
    T: Message + 'static,
    U: Message + Default + 'static,
{
    type Encode = T;
    type Decode = U;
    type Encoder = ProstEncoder<T>;
    type Decoder = ProstDecoder<U>;

    fn encoder(&mut self) -> ProstEncoder<T> {
        ProstEncoder::default()
    }

    fn decoder(&mut self) -> ProstDecoder<U> {
        ProstDecoder::default()
    }
}

/// Serializes `T` in protobuf wire format.
#[derive(Debug, Clone)]
pub struct ProstEncoder<T> {
    settings: BufferSettings,
    message: PhantomData<T>,
}

impl<T> ProstEncoder<T> {
    /// An encoder that reports `settings` as its buffer settings.
    pub fn new(settings: BufferSettings) -> Self {
        ProstEncoder {
            settings,
            message: PhantomData,
        }
    }
}

impl<T> Default for ProstEncoder<T> {
    fn default() -> Self {
        ProstEncoder::new(BufferSettings::default())
    }
}

impl<T: Message> Encoder for ProstEncoder<T> {
    type Item = T;
    type Error = Status;

    fn encode(&mut self, message: T, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        // Size the buffer once so the body is written without regrowing.
        dst.reserve(message.encoded_len());
        message.encode_raw(dst);
        Ok(())
    }

    fn buffer_settings(&self) -> BufferSettings {
        self.settings
    }
}

/// Parses `U` from protobuf wire format.
#[derive(Debug, Clone)]
pub struct ProstDecoder<U> {
    settings: BufferSettings,
    message: PhantomData<U>,
}

impl<U> ProstDecoder<U> {
    /// A decoder that reports `settings` as its buffer settings.
    pub fn new(settings: BufferSettings) -> Self {
        ProstDecoder {
            settings,
            message: PhantomData,
        }
    }
}

impl<U> Default for ProstDecoder<U> {
    fn default() -> Self {
        ProstDecoder::new(BufferSettings::default())
    }
}

impl<U: Message + Default> Decoder for ProstDecoder<U> {
    type Item = U;
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<U>, Status> {
        // A body that is not valid protobuf is the peer's bug, which gRPC
        // reports as INTERNAL.
        match U::decode(src) {
            Ok(message) => Ok(Some(message)),
            Err(err) => Err(Status::internal(err.to_string())),
        }
    }

    fn buffer_settings(&self) -> BufferSettings {
        self.settings
    }
}

#[cfg(test)]
mod tests;
