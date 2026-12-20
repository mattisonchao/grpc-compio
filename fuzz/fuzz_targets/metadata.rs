//! Metadata: `grpc-timeout` values, keys, values and whole header blocks
//! read as metadata and as a status.
//!
//! Input: byte 0 picks the mode; the rest is its input.

#![no_main]

use std::time::Duration;

use grpc_compio::fuzzing::{LONGEST_TIMEOUT, decode_timeout, encode_timeout};
use grpc_compio::metadata::{
    AsciiMetadataKey, AsciiMetadataValue, BinaryMetadataKey, BinaryMetadataValue, KeyAndValueRef,
    MetadataMap,
};
use grpc_compio::Status;
use http::{HeaderMap, HeaderName, HeaderValue};
use libfuzzer_sys::fuzz_target;

fuzz_target!(|data: &[u8]| {
    let Some((mode, input)) = data.split_first() else {
        return;
    };
    match mode % 5 {
        0 => timeout_value(input),
        1 => timeout_duration(input),
        2 => key(input),
        3 => value(input),
        _ => header_block(input),
    }
});

/// A received `grpc-timeout`: at most the longest, and the client's
/// encoding of it reads back to no less.
fn timeout_value(input: &[u8]) {
    let Some(timeout) = decode_timeout(input) else {
        return;
    };
    assert!(timeout <= LONGEST_TIMEOUT);
    let again = decode_timeout(encode_timeout(timeout).as_bytes()).expect("reads back");
    assert!(again >= timeout, "{timeout:?} read back as {again:?}");
}

/// A timeout the client sends (at most the longest: the channel never sends
/// more) reads back to no less, and to no more than one unit more.
fn timeout_duration(input: &[u8]) {
    let mut secs = [0; 8];
    let mut nanos = [0; 4];
    let n = input.len().min(8);
    secs[..n].copy_from_slice(&input[..n]);
    let rest = &input[n..];
    let m = rest.len().min(4);
    nanos[..m].copy_from_slice(&rest[..m]);
    let timeout = Duration::new(u64::from_le_bytes(secs), u32::from_le_bytes(nanos) % 1_000_000_000)
        .min(LONGEST_TIMEOUT);
    let text = encode_timeout(timeout);
    let again = decode_timeout(text.as_bytes()).expect("reads back");
    assert!(again >= timeout, "{timeout:?} sent as {text} read back as {again:?}");
}

fn key(input: &[u8]) {
    if let Ok(key) = AsciiMetadataKey::from_bytes(input) {
        assert!(!key.as_str().ends_with("-bin"));
        assert_eq!(key.as_str().as_bytes(), input.to_ascii_lowercase());
        assert_eq!(key.as_str().parse::<AsciiMetadataKey>().ok(), Some(key.clone()));
    }
    if let Ok(key) = BinaryMetadataKey::from_bytes(input) {
        assert!(key.as_str().ends_with("-bin"));
        assert_eq!(key.as_str().as_bytes(), input.to_ascii_lowercase());
    }
}

fn value(input: &[u8]) {
    if let Ok(value) = AsciiMetadataValue::try_from(input) {
        assert_eq!(value.as_bytes(), input);
        assert_eq!(&value.to_bytes().expect("text")[..], input);
    }
    let binary = BinaryMetadataValue::from_bytes(input);
    assert_eq!(&binary.to_bytes().expect("from_bytes is base64")[..], input);
    let tried = BinaryMetadataValue::try_from(input).expect("any bytes encode");
    assert_eq!(tried, binary);
    let _ = format!("{binary:?}");
}

/// Lines `name:value`; names and values that HTTP refuses are skipped.
fn header_block(input: &[u8]) {
    let mut headers = HeaderMap::new();
    for line in input.split(|&b| b == b'\n') {
        let Some(at) = line.iter().position(|&b| b == b':') else {
            continue;
        };
        let (Ok(name), Ok(value)) = (
            HeaderName::from_bytes(&line[..at]),
            HeaderValue::from_bytes(&line[at + 1..]),
        ) else {
            continue;
        };
        headers.append(name, value);
    }
    let metadata = MetadataMap::from_headers(headers.clone());
    for entry in metadata.iter() {
        match entry {
            KeyAndValueRef::Ascii(key, value) => {
                let _ = (key.as_str(), value.to_str(), format!("{value:?}"));
            }
            KeyAndValueRef::Binary(key, value) => {
                assert!(key.as_str().ends_with("-bin"));
                let _ = (value.to_bytes(), format!("{value:?}"));
            }
        }
    }
    assert_eq!(metadata.len(), headers.len());
    assert_eq!(metadata.into_headers(), headers);
    if let Some(status) = Status::from_header_map(&headers) {
        let mut sent = HeaderMap::new();
        status.add_header(&mut sent).expect("a read status writes");
        let again = Status::from_header_map(&sent).expect("written status reads");
        assert_eq!(again.code(), status.code());
        assert_eq!(again.message(), status.message());
        assert_eq!(again.details(), status.details());
    }
}
