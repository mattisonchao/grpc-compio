//! The message deframer: a stream split into messages the same way whether
//! it arrives at once or in chunks, and no message over the limit.
//!
//! Input: byte 0 picks the limit, byte 1 the call's encoding, byte 2 the
//! chunk size (0: one chunk); the rest is the stream.

#![no_main]

use bytes::Bytes;
use grpc_compio::codec::CompressionEncoding;
use grpc_compio::fuzzing::MessageDeframer;
use libfuzzer_sys::fuzz_target;

const LIMITS: [usize; 8] = [0, 1, 5, 16, 255, 4096, 65_536, 4 << 20];

/// What the deframer gave: its messages, then either the error that ended
/// the stream (code and message) or the bytes left over.
type Outcome = (Vec<Bytes>, Result<usize, (String, String)>);

fuzz_target!(|data: &[u8]| {
    let [limit, encoding, chunk, stream @ ..] = data else {
        return;
    };
    let max_len = LIMITS[usize::from(*limit) % LIMITS.len()];
    let encoding = match encoding % 4 {
        0 => None,
        1 => Some(CompressionEncoding::Gzip),
        2 => Some(CompressionEncoding::Deflate),
        _ => Some(CompressionEncoding::Zstd),
    };
    let whole = run(max_len, encoding, stream, stream.len().max(1));
    let chunk = match chunk % 65 {
        0 => stream.len().max(1),
        n => usize::from(n),
    };
    let chunked = run(max_len, encoding, stream, chunk);
    assert_eq!(whole, chunked, "chunks of {chunk}");
    for message in &whole.0 {
        assert!(message.len() <= max_len, "{} > {max_len}", message.len());
    }
});

fn run(max_len: usize, encoding: Option<CompressionEncoding>, stream: &[u8], chunk: usize) -> Outcome {
    let mut deframer = MessageDeframer::new(max_len);
    deframer.set_encoding(encoding);
    let mut messages = Vec::new();
    for piece in stream.chunks(chunk) {
        deframer.push(Bytes::copy_from_slice(piece));
        loop {
            match deframer.take_message() {
                Ok(Some(message)) => messages.push(message),
                Ok(None) => break,
                Err(status) => {
                    let error = (format!("{:?}", status.code()), status.message().to_owned());
                    return (messages, Err(error));
                }
            }
        }
    }
    (messages, Ok(deframer.buffered()))
}
