use super::*;
use crate::Code;
use bytes::{Bytes, BytesMut};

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
    let mut body = body.freeze();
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
    let mut body = Bytes::from_static(&[0x0a, 0x7f, b'x']);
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

#[derive(Clone, PartialEq, prost::Message)]
struct Blob {
    #[prost(bytes = "vec", tag = "1")]
    body: Vec<u8>,
}

#[derive(Clone, PartialEq, prost::Message)]
struct SharedBlob {
    #[prost(bytes = "bytes", tag = "1")]
    body: Bytes,
}

// What decoding one message costs when it came in one piece, as a slice of
// a larger received buffer (an HTTP/2 DATA frame's share of the
// connection's buffer). Run with
// `cargo test --release -p grpc-compio --lib --all-features -- --ignored decode_costs --nocapture`.
#[test]
#[ignore = "a measurement, not a check"]
fn decode_costs() {
    use crate::codec::decode_message;
    use std::time::Instant;

    fn received(message: &impl prost::Message) -> Bytes {
        // The message between other bytes, as in a frame of a larger read.
        let mut buf = BytesMut::from(&b"head"[..]);
        message.encode(&mut buf).expect("room to encode");
        buf.extend_from_slice(b"tail");
        buf.freeze()
    }
    fn per<M: prost::Message + Default + 'static>(wire: &Bytes, rounds: u32) -> f64 {
        let message = wire.slice(4..wire.len() - 4);
        let mut decoder = ProstDecoder::<M>::default();
        let start = Instant::now();
        for _ in 0..rounds {
            let item = decode_message(&mut decoder, message.clone()).expect("decodes");
            std::hint::black_box(item);
        }
        start.elapsed().as_nanos() as f64 / f64::from(rounds)
    }
    for size in [1024usize, 65536] {
        let rounds = if size > 4096 { 20_000 } else { 400_000 };
        let vec_wire = received(&Blob {
            body: vec![7; size],
        });
        let shared_wire = received(&SharedBlob {
            body: Bytes::from(vec![7; size]),
        });
        for round in 0..3 {
            println!(
                "{size} B round {round}: Vec<u8> field {:.0} ns, Bytes field {:.0} ns",
                per::<Blob>(&vec_wire, rounds),
                per::<SharedBlob>(&shared_wire, rounds),
            );
        }
    }
}
