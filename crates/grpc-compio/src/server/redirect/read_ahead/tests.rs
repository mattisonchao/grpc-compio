use super::*;
use crate::Code;

/// `body` framed as a gRPC message, with `flag`.
fn framed(flag: u8, body: &[u8]) -> Bytes {
    let mut out = vec![flag];
    out.extend_from_slice(&u32::try_from(body.len()).unwrap().to_be_bytes());
    out.extend_from_slice(body);
    Bytes::from(out)
}

fn check(max_len: usize) -> ReadCheck {
    ReadCheck {
        max_len,
        encoding: None,
    }
}

fn done(step: Step) -> ReadAhead {
    match step {
        Step::Done(ahead) => ahead,
        other => panic!("expected a whole message, got {other:?}"),
    }
}

fn failed(step: Step) -> Status {
    match step {
        Step::Fail(status) => status,
        other => panic!("expected a failure, got {other:?}"),
    }
}

#[test]
fn a_message_in_one_piece_is_read_and_kept_as_it_arrived() {
    let mut read = FirstRead::new(check(1024));
    let wire = framed(0, b"key-7");
    let (release, step) = read.arrived(wire.clone());
    assert_eq!(release, wire.len(), "its window goes back as it arrives");
    let ahead = done(step);
    assert_eq!(&ahead.message[..], b"key-7");
    assert_eq!(ahead.read, vec![wire]);
    assert!(!ahead.encoding.is_some() && !ahead.missing && !ahead.ended);
    let first = ahead.first();
    assert_eq!(first.bytes, b"key-7");
    assert!(!first.missing);
}

#[test]
fn a_message_in_pieces_waits_for_its_last() {
    let mut read = FirstRead::new(check(1024));
    let wire = framed(0, b"hello world");
    let (_, step) = read.arrived(wire.slice(..3));
    assert!(matches!(step, Step::More));
    let (_, step) = read.arrived(wire.slice(3..9));
    assert!(matches!(step, Step::More));
    let ahead = done(read.arrived(wire.slice(9..)).1);
    assert_eq!(&ahead.message[..], b"hello world");
    assert_eq!(ahead.len(), wire.len());
    assert_eq!(ahead.read.len(), 3, "kept as the three pieces that arrived");
}

#[test]
fn bytes_past_the_first_message_travel_with_it() {
    let mut read = FirstRead::new(check(1024));
    let mut both = framed(0, b"one").to_vec();
    both.extend_from_slice(&framed(0, b"two"));
    let ahead = done(read.arrived(Bytes::from(both)).1);
    assert_eq!(&ahead.message[..], b"one");
    assert_eq!(ahead.len(), 16, "the second message stays in what was read");
}

#[test]
fn the_first_message_gives_its_window_back_as_it_arrives() {
    let wire = framed(0, &[7u8; 100]);
    let mut read = FirstRead::new(check(1024));
    // Before its prefix, and after: every byte of it goes back at once, as
    // for a handler waiting for it.
    let (release, step) = read.arrived(wire.slice(..3));
    assert_eq!(release, 3);
    assert!(matches!(step, Step::More));
    let (release, _) = read.arrived(wire.slice(3..30));
    assert_eq!(release, 27);
    let (release, step) = read.arrived(wire.slice(30..));
    assert_eq!(release, wire.len() - 30);
    assert_eq!(done(step).released, wire.len());
}

#[test]
fn bytes_past_the_first_message_keep_their_window() {
    let first = framed(0, b"one");
    let mut both = first.to_vec();
    both.extend_from_slice(&framed(0, b"two"));
    let mut read = FirstRead::new(check(1024));
    let (release, step) = read.arrived(Bytes::from(both));
    assert_eq!(
        release,
        first.len(),
        "only the first message's bytes go back"
    );
    let ahead = done(step);
    assert_eq!(
        ahead.len() - ahead.released,
        8,
        "the handler gives the rest back"
    );
}

#[test]
fn a_message_over_the_limit_fails_as_soon_as_its_prefix_is_here() {
    let mut read = FirstRead::new(check(4));
    let wire = framed(0, b"too long");
    let status = failed(read.arrived(wire.slice(..5)).1);
    assert_eq!(status.code(), Code::ResourceExhausted);
}

#[test]
fn a_message_at_the_limit_is_read() {
    let mut read = FirstRead::new(check(4));
    let ahead = done(read.arrived(framed(0, b"four")).1);
    assert_eq!(&ahead.message[..], b"four");
}

#[test]
fn an_empty_message_is_not_a_missing_one() {
    let mut read = FirstRead::new(check(1024));
    let ahead = done(read.arrived(framed(0, b"")).1);
    assert!(ahead.message.is_empty());
    assert!(!ahead.first().missing);
}

#[test]
fn a_request_without_a_message_is_missing_one() {
    let read = FirstRead::new(check(1024));
    let ahead = done(read.ended());
    assert!(ahead.message.is_empty());
    assert!(ahead.missing && ahead.ended);
    assert!(ahead.first().missing);
}

#[test]
fn a_request_cut_off_in_a_message_fails_internal() {
    let mut read = FirstRead::new(check(1024));
    let (_, step) = read.arrived(framed(0, b"cut off").slice(..7));
    assert!(matches!(step, Step::More));
    assert_eq!(failed(read.ended()).code(), Code::Internal);
}

#[test]
fn a_compressed_message_without_an_encoding_fails_internal() {
    let mut read = FirstRead::new(check(1024));
    let status = failed(read.arrived(framed(1, b"zz")).1);
    assert_eq!(status.code(), Code::Internal);
}

#[test]
fn an_unknown_flag_fails_internal() {
    let mut read = FirstRead::new(check(1024));
    let status = failed(read.arrived(framed(9, b"zz")).1);
    assert_eq!(status.code(), Code::Internal);
}

#[cfg(feature = "gzip")]
#[test]
fn a_compressed_message_is_decompressed_for_the_router() {
    use crate::codec::compression::compress;

    let packed = compress(CompressionEncoding::Gzip, b"shard-9").unwrap();
    let mut read = FirstRead::new(ReadCheck {
        encoding: Some(CompressionEncoding::Gzip),
        ..check(1024)
    });
    let ahead = done(read.arrived(framed(1, &packed)).1);
    assert_eq!(&ahead.message[..], b"shard-9");
    assert!(ahead.encoding.is_some());
}

#[cfg(feature = "gzip")]
#[test]
fn a_message_that_decompresses_past_the_limit_fails_resource_exhausted() {
    use crate::codec::compression::compress;

    let packed = compress(CompressionEncoding::Gzip, &[0u8; 4096]).unwrap();
    let mut read = FirstRead::new(ReadCheck {
        encoding: Some(CompressionEncoding::Gzip),
        ..check(1024)
    });
    let status = failed(read.arrived(framed(1, &packed)).1);
    assert_eq!(status.code(), Code::ResourceExhausted);
}

#[cfg(feature = "gzip")]
#[test]
fn a_broken_compressed_message_fails_internal() {
    let mut read = FirstRead::new(ReadCheck {
        encoding: Some(CompressionEncoding::Gzip),
        ..check(1024)
    });
    let status = failed(read.arrived(framed(1, b"not gzip")).1);
    assert_eq!(status.code(), Code::Internal);
}
