//! Codec trait defaults and framing edge cases, with codecs of our own.

use bytes::{Buf, BufMut};
use grpc_compio::codec::{
    BufferSettings, DecodeBuf, Decoder, EncodeBuf, Encoder, Outgoing, WriteOptions, decode_message,
    encode_message,
};
use grpc_compio::{Code, Status};

/// Writes its bytes through the generic `BufMut` methods.
struct SliceEncoder;

impl Encoder for SliceEncoder {
    type Item = &'static [u8];
    type Error = Status;

    fn encode(&mut self, item: &'static [u8], dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        // Through a `Limit`, `put_slice` takes the generic way: `remaining_mut`,
        // `chunk_mut` and `advance_mut` of the buffer.
        (&mut *dst).limit(1024).put_slice(item);
        assert!(dst.remaining_mut() > 0);
        Ok(())
    }
}

/// A decoder that never produces an item.
struct NothingDecoder;

impl Decoder for NothingDecoder {
    type Item = ();
    type Error = Status;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<()>, Status> {
        src.advance(src.remaining());
        Ok(None)
    }
}

/// An encoder writing through the `BufMut` defaults gets its bytes out unchanged.
#[test]
fn encode_buf_takes_generic_buf_mut_writes() {
    let bytes = encode_message(&mut SliceEncoder, b"hello", usize::MAX).unwrap();
    assert_eq!(bytes.as_ref(), b"hello");
}

/// A decoder that gives no item for a message is an internal error.
#[test]
fn decoder_without_an_item_is_internal() {
    let err = decode_message(&mut NothingDecoder, bytes::Bytes::from_static(b"x")).unwrap_err();
    assert_eq!(err.code(), Code::Internal);
    assert_eq!(err.message(), "the decoder gave no item for a message");
}

/// A decoder that doesn't size its buffers gets the default settings.
#[test]
fn decoder_buffer_settings_default() {
    assert_eq!(
        format!("{:?}", NothingDecoder.buffer_settings()),
        format!("{:?}", BufferSettings::default())
    );
}

/// The default write options are those of `new`, and an outgoing message
/// hands back what it was built with.
#[test]
fn write_options_default_and_outgoing_accessors() {
    assert_eq!(WriteOptions::default(), WriteOptions::new());
    let options = WriteOptions::new().last_message(true);
    let out = Outgoing::new("bye", options);
    assert_eq!(*out.message(), "bye");
    assert_eq!(out.options(), options);
    assert!(out.options().is_last_message());
}
