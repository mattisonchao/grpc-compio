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
