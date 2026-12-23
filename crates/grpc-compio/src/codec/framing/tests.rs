use bytes::BufMut;

use super::*;

/// `body` framed with `flag`.
fn frame(flag: u8, body: &[u8]) -> Vec<u8> {
    let mut out = vec![flag];
    out.extend_from_slice(&(body.len() as u32).to_be_bytes());
    out.extend_from_slice(body);
    out
}

/// Every message in `stream`, pushed in pieces `step` bytes long.
fn deframe(stream: &[u8], step: usize) -> Vec<Vec<u8>> {
    let mut deframer = MessageDeframer::new(1 << 20);
    let mut out = Vec::new();
    for piece in stream.chunks(step) {
        deframer.push(Bytes::copy_from_slice(piece));
        while let Some(message) = deframer.take_message().unwrap() {
            out.push(message.to_vec());
        }
    }
    assert_eq!(deframer.buffered(), 0);
    out
}

/// Everything a `Buf` holds, read `step` bytes at a time.
fn drain(mut buf: impl Buf, step: usize) -> Vec<u8> {
    let mut out = Vec::new();
    while buf.has_remaining() {
        let n = buf.chunk().len().min(step);
        out.extend_from_slice(&buf.chunk()[..n]);
        buf.advance(n);
    }
    out
}

/// An encoder writing its item as is; an empty item fails to encode.
struct Verbatim;

impl Encoder for Verbatim {
    type Item = &'static [u8];
    type Error = Status;

    fn encode(&mut self, item: Self::Item, dst: &mut EncodeBuf<'_>) -> Result<(), Status> {
        if item.is_empty() {
            return Err(Status::invalid_argument("nothing to encode"));
        }
        dst.put_slice(item);
        Ok(())
    }
}

#[test]
fn prefixes() {
    assert_eq!(message_prefix(0).unwrap(), [0, 0, 0, 0, 0]);
    assert_eq!(message_prefix(0x0102_0304).unwrap(), [0, 1, 2, 3, 4]);
    assert_eq!(
        message_prefix(MAX_SEND_MESSAGE_LEN).unwrap(),
        [0, 0x7f, 0xff, 0xff, 0xfa]
    );
    let err = message_prefix(MAX_SEND_MESSAGE_LEN + 1).unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);
}

#[test]
fn encoding_into_a_shared_buffer() {
    let mut scratch = BytesMut::new();
    let first = encode_message_in(&mut Verbatim, b"first", 100, &mut scratch).unwrap();
    let second = encode_message_in(&mut Verbatim, b"second", 100, &mut scratch).unwrap();
    assert_eq!((&first[..], &second[..]), (&b"first"[..], &b"second"[..]));
    // Back to back in one allocation.
    assert_eq!(first.as_ptr().wrapping_add(first.len()), second.as_ptr());
    assert!(scratch.is_empty());
}

#[test]
fn encoding_failures_leave_the_buffer_empty() {
    let mut scratch = BytesMut::new();
    let err = encode_message_in(&mut Verbatim, b"", 100, &mut scratch).unwrap_err();
    assert_eq!(err.code(), Code::InvalidArgument);
    assert!(scratch.is_empty());
    let err = encode_message_in(&mut Verbatim, b"too long", 7, &mut scratch).unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);
    assert!(scratch.is_empty());
    // Exactly at the limit is fine, and the buffer still works.
    let ok = encode_message_in(&mut Verbatim, b"7 bytes", 7, &mut scratch).unwrap();
    assert_eq!(&ok[..], b"7 bytes");
    assert_eq!(
        &encode_message(&mut Verbatim, b"own", 100).unwrap()[..],
        b"own"
    );
}

#[test]
fn chunks_put_the_prefix_first() {
    for step in 1..10 {
        let chunk = Chunk::new(Bytes::from_static(b"abc")).unwrap();
        assert_eq!(chunk.remaining(), 8);
        assert_eq!(drain(chunk, step), frame(0, b"abc"));
        let chunk = Chunk::compressed(Bytes::from_static(b"abc")).unwrap();
        assert_eq!(drain(chunk, step), frame(1, b"abc"));
    }
}

#[test]
fn raw_and_end_chunks_have_no_prefix() {
    let framed = Bytes::from(frame(0, b"x"));
    assert_eq!(drain(Chunk::raw(framed.clone()), 3), framed);
    assert_eq!(Chunk::end().remaining(), 0);
}

#[test]
fn chunk_vectored_write() {
    let mut chunk = Chunk::new(Bytes::from_static(b"hello")).unwrap();
    let mut slots = [IoSlice::new(&[]); 4];
    assert_eq!(chunk.chunks_vectored(&mut slots), 2);
    assert_eq!(&*slots[0], &[0, 0, 0, 0, 5]);
    assert_eq!(&*slots[1], b"hello");
    // Partly sent prefix.
    chunk.advance(3);
    let mut slots = [IoSlice::new(&[]); 4];
    assert_eq!(chunk.chunks_vectored(&mut slots), 2);
    assert_eq!(&*slots[0], &[0, 5]);
    // Prefix gone.
    chunk.advance(3);
    let mut slots = [IoSlice::new(&[]); 4];
    assert_eq!(chunk.chunks_vectored(&mut slots), 1);
    assert_eq!(&*slots[0], b"ello");
    // One slot only.
    let chunk = Chunk::new(Bytes::from_static(b"hi")).unwrap();
    let mut one = [IoSlice::new(&[])];
    assert_eq!(chunk.chunks_vectored(&mut one), 1);
    assert_eq!(&*one[0], &[0, 0, 0, 0, 2]);
}

#[test]
fn deframes_whatever_the_pieces() {
    let bodies: [&[u8]; 4] = [b"one", b"", b"three!", &[7; 300]];
    let stream: Vec<u8> = bodies.iter().flat_map(|b| frame(0, b)).collect();
    for step in [1, 2, 4, 5, 6, 7, 13, 64, stream.len()] {
        assert_eq!(deframe(&stream, step), bodies, "step {step}");
    }
}

#[test]
fn a_message_in_one_arrival_is_not_copied() {
    let arrival = Bytes::from(frame(0, b"no copy"));
    let mut deframer = MessageDeframer::new(64);
    deframer.push(arrival.clone());
    let message = deframer.take_message().unwrap().unwrap();
    assert_eq!(message.as_ptr(), arrival[PREFIX_LEN..].as_ptr());
}

#[test]
fn next_len_counts_the_prefix_once_it_is_here() {
    let framed = frame(0, &[1; 10]);
    let mut deframer = MessageDeframer::new(4);
    deframer.push(Bytes::copy_from_slice(&framed[..4]));
    assert_eq!(deframer.next_len(), None);
    deframer.push(Bytes::copy_from_slice(&framed[4..5]));
    // Known even though the message is over the limit.
    assert_eq!(deframer.next_len(), Some(15));
    assert_eq!(deframer.buffered(), 5);
}

#[test]
fn too_long_fails_on_the_prefix() {
    let mut deframer = MessageDeframer::new(4);
    deframer.push(Bytes::copy_from_slice(&frame(0, b"12345")[..PREFIX_LEN]));
    let err = deframer.take_message().unwrap_err();
    assert_eq!(err.code(), Code::ResourceExhausted);
    // The limit can be raised.
    let mut deframer = MessageDeframer::new(4);
    deframer.set_max_len(5);
    deframer.push(Bytes::from(frame(0, b"12345")));
    assert_eq!(&deframer.take_message().unwrap().unwrap()[..], b"12345");
}

#[test]
fn flags_are_checked_once_the_message_is_whole() {
    for flag in [1, 2, 0xff] {
        let framed = frame(flag, b"zz");
        let mut deframer = MessageDeframer::new(64);
        deframer.push(Bytes::copy_from_slice(&framed[..6]));
        assert_eq!(deframer.take_message().unwrap(), None, "flag {flag}");
        deframer.push(Bytes::copy_from_slice(&framed[6..]));
        let err = deframer.take_message().unwrap_err();
        assert_eq!(err.code(), Code::Internal, "flag {flag}");
    }
}

#[cfg(feature = "gzip")]
mod compressed {
    use super::super::super::compression::compress;
    use super::*;

    const GZIP: CompressionEncoding = CompressionEncoding::Gzip;

    #[test]
    fn mixed_with_plain_messages() {
        let mut stream = frame(1, &compress(GZIP, b"squeezed").unwrap());
        stream.extend(frame(0, b"plain"));
        let mut deframer = MessageDeframer::new(64);
        deframer.set_encoding(Some(GZIP));
        deframer.push(Bytes::from(stream));
        assert!(!deframer.is_last_compressed());
        assert_eq!(&deframer.take_message().unwrap().unwrap()[..], b"squeezed");
        assert!(deframer.is_last_compressed());
        assert_eq!(&deframer.take_message().unwrap().unwrap()[..], b"plain");
        assert!(!deframer.is_last_compressed());
        assert_eq!(deframer.take_message().unwrap(), None);
        assert!(!deframer.is_last_compressed());
    }

    #[test]
    fn remembers_each_messages_size_on_the_wire() {
        let packed = compress(GZIP, &[7; 4000]).unwrap();
        let mut stream = frame(1, &packed);
        stream.extend(frame(0, b"plain"));
        let mut deframer = MessageDeframer::new(8000);
        deframer.set_encoding(Some(GZIP));
        deframer.push(Bytes::from(stream));
        assert_eq!(deframer.take_message().unwrap().unwrap().len(), 4000);
        assert_eq!(deframer.last_wire_len(), packed.len());
        assert_eq!(deframer.take_message().unwrap().unwrap().len(), 5);
        assert_eq!(deframer.last_wire_len(), 5);
    }

    #[test]
    fn decompressing_past_the_limit() {
        let packed = compress(GZIP, &[0; 5000]).unwrap();
        assert!(packed.len() < 1000);
        let mut deframer = MessageDeframer::new(1000);
        deframer.set_encoding(Some(GZIP));
        deframer.push(Bytes::from(frame(1, &packed)));
        let err = deframer.take_message().unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
    }

    #[cfg(feature = "server")]
    #[test]
    fn a_message_decompressed_already_is_not_decompressed_again() {
        let packed = compress(GZIP, b"first").unwrap();
        let mut stream = frame(1, &packed);
        stream.extend(frame(1, &packed));
        let mut deframer = MessageDeframer::new(64);
        deframer.set_encoding(Some(GZIP));
        deframer.push(Bytes::from(stream));
        // What a router read stands in for the first message, once.
        deframer.set_decompressed(GZIP, Bytes::from_static(b"as read"));
        assert_eq!(&deframer.take_message().unwrap().unwrap()[..], b"as read");
        assert_eq!(deframer.last_wire_len(), packed.len());
        assert_eq!(&deframer.take_message().unwrap().unwrap()[..], b"first");
    }

    #[cfg(feature = "server")]
    #[test]
    fn the_copy_is_for_the_first_message_only() {
        // The first message arrives plain; the copy must not stand in for
        // a later compressed one.
        let packed = compress(GZIP, b"second").unwrap();
        let mut stream = frame(0, b"first");
        stream.extend(frame(1, &packed));
        let mut deframer = MessageDeframer::new(64);
        deframer.set_encoding(Some(GZIP));
        deframer.push(Bytes::from(stream));
        deframer.set_decompressed(GZIP, Bytes::from_static(b"stale"));
        assert_eq!(&deframer.take_message().unwrap().unwrap()[..], b"first");
        assert_eq!(&deframer.take_message().unwrap().unwrap()[..], b"second");
    }

    #[cfg(all(feature = "server", feature = "deflate"))]
    #[test]
    fn the_copy_is_for_its_encoding_only() {
        // Decompressed as gzip for the router; the handler set deflate.
        let deflate = CompressionEncoding::Deflate;
        let packed = compress(deflate, b"real").unwrap();
        let mut deframer = MessageDeframer::new(64);
        deframer.set_encoding(Some(deflate));
        deframer.push(Bytes::from(frame(1, &packed)));
        deframer.set_decompressed(GZIP, Bytes::from_static(b"stale"));
        assert_eq!(&deframer.take_message().unwrap().unwrap()[..], b"real");
    }

    #[cfg(feature = "server")]
    #[test]
    fn a_decompressed_message_past_a_lower_limit_fails_as_one_decompressed_here() {
        let packed = compress(GZIP, &[0; 500]).unwrap();
        let mut deframer = MessageDeframer::new(100);
        deframer.set_encoding(Some(GZIP));
        deframer.push(Bytes::from(frame(1, &packed)));
        deframer.set_decompressed(GZIP, Bytes::from(vec![0; 500]));
        let err = deframer.take_message().unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
    }

    #[test]
    fn garbage_does_not_decompress() {
        let mut deframer = MessageDeframer::new(64);
        deframer.set_encoding(Some(GZIP));
        deframer.push(Bytes::from(frame(1, b"not gzip")));
        assert_eq!(deframer.take_message().unwrap_err().code(), Code::Internal);
    }
}
