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
mod tests {
    use super::*;
    use crate::Code;
    use bytes::BytesMut;

    #[derive(Clone, PartialEq, prost::Message)]
    struct Note {
        #[prost(string, tag = "1")]
        text: String,
        #[prost(uint32, tag = "2")]
        rank: u32,
    }

    #[test]
    fn encodes_then_decodes_a_message() {
        let mut codec = ProstCodec::<Note, Note>::new();
        let note = Note {
            text: "remember".into(),
            rank: 3,
        };

        let mut body = BytesMut::new();
        codec
            .encoder()
            .encode(note.clone(), &mut EncodeBuf::new(&mut body))
            .unwrap();
        assert_eq!(body.len(), note.encoded_len());

        let len = body.len();
        let decoded = codec
            .decoder()
            .decode(&mut DecodeBuf::new(&mut body, len))
            .unwrap();
        assert_eq!(decoded, Some(note));
        assert!(body.is_empty());
    }

    #[test]
    fn garbage_is_an_internal_error() {
        // Field 1 declared as length-delimited with a length past the end.
        let mut body = BytesMut::from(&[0x0a, 0x7f, b'x'][..]);
        let err = ProstDecoder::<Note>::default()
            .decode(&mut DecodeBuf::new(&mut body, 3))
            .unwrap_err();
        assert_eq!(err.code(), Code::Internal);
    }

    #[test]
    fn raw_parts_carry_their_settings() {
        let settings = BufferSettings::new(123, 456);
        let enc = ProstCodec::<Note, Note>::raw_encoder(settings);
        let dec = ProstCodec::<Note, Note>::raw_decoder(settings);
        assert_eq!(enc.buffer_settings().buffer_size, 123);
        assert_eq!(dec.buffer_settings().buffer_size, 123);
        assert_eq!(
            ProstEncoder::<Note>::default()
                .buffer_settings()
                .buffer_size,
            8 << 10
        );
    }
}
