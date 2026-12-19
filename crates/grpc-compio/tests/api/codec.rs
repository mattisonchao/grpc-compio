//! The prost codec through gRPC framing, as the transport will use it.

use bytes::{BufMut, BytesMut};
use grpc_compio::Code;
use grpc_compio::codec::{
    Codec, MessageDeframer, ProstCodec, decode_message, encode_message, message_prefix,
};

#[derive(Clone, PartialEq, prost::Message)]
struct Point {
    #[prost(int32, tag = "1")]
    latitude: i32,
    #[prost(string, tag = "2")]
    name: String,
}

fn framed(message: &[u8]) -> bytes::Bytes {
    let mut out = BytesMut::new();
    out.put_slice(&message_prefix(message.len()).unwrap());
    out.put_slice(message);
    out.freeze()
}

#[test]
fn prost_round_trip_through_framing() {
    let mut codec = ProstCodec::<Point, Point>::default();
    let want = Point {
        latitude: -7,
        name: "café".into(),
    };

    let bytes = encode_message(&mut codec.encoder(), want.clone(), usize::MAX).unwrap();
    let mut deframer = MessageDeframer::new(4 * 1024 * 1024);
    // Deliver the framed message one byte at a time, as a slow network might.
    for b in framed(&bytes).iter() {
        deframer.push(bytes::Bytes::copy_from_slice(&[*b]));
    }
    let message = deframer.take_message().unwrap().unwrap();
    let got = decode_message(&mut codec.decoder(), message).unwrap();
    assert_eq!(got, want);
}

#[test]
fn empty_message_round_trips() {
    let mut codec = ProstCodec::<Point, Point>::default();
    let bytes = encode_message(&mut codec.encoder(), Point::default(), usize::MAX).unwrap();
    assert!(bytes.is_empty());
    let got = decode_message(&mut codec.decoder(), bytes).unwrap();
    assert_eq!(got, Point::default());
}

#[test]
fn encode_over_limit_fails() {
    let mut codec = ProstCodec::<Point, Point>::default();
    let big = Point {
        latitude: 1,
        name: "x".repeat(100),
    };
    let err = encode_message(&mut codec.encoder(), big, 10).unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);
}

#[test]
fn garbage_bytes_fail_to_decode_as_internal() {
    let mut codec = ProstCodec::<Point, Point>::default();
    let err = decode_message(
        &mut codec.decoder(),
        bytes::Bytes::from_static(&[0xff, 0xff, 0xff]),
    )
    .unwrap_err();
    assert_eq!(err.code(), Code::Internal);
}
