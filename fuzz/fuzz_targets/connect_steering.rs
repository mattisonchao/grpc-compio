//! CONNECT steering: the parser decides the same whether the head arrives
//! at once or in chunks, and its decisions keep their bytes.
//!
//! Input: byte 0 is the chunk size (0: one chunk); the rest is what the
//! connection reads.

#![no_main]

use bytes::Bytes;
use grpc_compio::fuzzing::{Steered, Steering};
use libfuzzer_sys::fuzz_target;

const CONNECT: &[u8] = b"CONNECT ";

fuzz_target!(|data: &[u8]| {
    let Some((&chunk, input)) = data.split_first() else {
        return;
    };
    let whole = feed(input, input.len().max(1));
    let chunk = usize::from(chunk).max(1);
    assert_eq!(feed(input, chunk), whole, "chunks of {chunk}");
    assert_eq!(feed(input, 1), whole, "byte by byte");
    match &whole {
        Steered::Plain { bytes } => {
            assert_eq!(&bytes[..], input);
            assert!(!input.starts_with(CONNECT));
        }
        Steered::Steer { rest, .. } => {
            assert!(input.starts_with(CONNECT));
            assert!(input.ends_with(rest));
            assert!(input.len() - rest.len() <= Steering::MAX_HEAD);
        }
        Steered::Refuse { .. } | Steered::NeedMore => {
            assert!(input.starts_with(&CONNECT[..input.len().min(CONNECT.len())]));
        }
    }
});

/// Feeds `input` in chunks as a connection would: looking at its buffer
/// until a decision, then keeping what arrives after it.
fn feed(input: &[u8], chunk: usize) -> Steered {
    let mut steering = Steering::default();
    let mut buffer = Vec::new();
    let mut decision = Steered::NeedMore;
    for piece in input.chunks(chunk) {
        buffer.extend_from_slice(piece);
        if decision == Steered::NeedMore {
            let (taken, decided) = steering.look(&buffer);
            assert!(taken <= buffer.len());
            if matches!(decided, Steered::Plain { .. }) {
                assert_eq!(taken, 0, "a plain connection's bytes stay buffered");
            } else {
                assert_eq!(taken, buffer.len(), "everything else is taken whole");
            }
            buffer.drain(..taken);
            decision = decided;
        }
    }
    let join = |bytes: &Bytes| Bytes::from([bytes.as_ref(), &buffer].concat());
    match decision {
        Steered::Plain { bytes } => Steered::Plain { bytes: join(&bytes) },
        Steered::Steer { slot, rest } => Steered::Steer { slot, rest: join(&rest) },
        other => other,
    }
}
