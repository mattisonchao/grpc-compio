//! Reading and writing the `grpc-timeout` header.
//!
//! The value is a positive integer of at most eight ASCII digits followed by
//! one unit letter (PROTOCOL-HTTP2.md): `H` hours, `M` minutes, `S`
//! seconds, `m` milliseconds, `u` microseconds, `n` nanoseconds.

use std::time::Duration;

/// The largest count the header may carry: eight digits.
#[cfg(any(feature = "client", test))]
const MAX_COUNT: u64 = 99_999_999;

/// The longest timeout read: what 63 bits of nanoseconds hold, the range a
/// Go `time.Duration` has, so both sides agree on huge values.
pub(crate) const LONGEST: Duration = Duration::from_nanos(i64::MAX as u64);

/// The header's units, finest first.
const UNITS: [(u8, u64); 6] = [
    (b'n', 1),
    (b'u', 1_000),
    (b'm', 1_000_000),
    (b'S', 1_000_000_000),
    (b'M', 60 * 1_000_000_000),
    (b'H', 60 * 60 * 1_000_000_000),
];

/// Writes `timeout` for the header, in the finest unit whose count fits in
/// eight digits. Counts are rounded up, so the receiver never gets less
/// time than the sender has left.
#[cfg(any(feature = "client", test))]
pub(crate) fn encode_timeout(timeout: Duration) -> String {
    let nanos = timeout.as_nanos();
    let (letter, count) = UNITS
        .iter()
        .map(|&(letter, size)| (letter, nanos.div_ceil(u128::from(size))))
        .find(|&(_, count)| count <= u128::from(MAX_COUNT))
        // Past 99,999,999 hours: no unit fits, so send the hours anyway.
        .unwrap_or_else(|| {
            let (letter, size) = UNITS[UNITS.len() - 1];
            (letter, nanos.div_ceil(u128::from(size)))
        });
    format!("{count}{}", char::from(letter))
}

/// Reads a header value, or `None` when it isn't a timeout.
///
/// Zero is taken (the spec asks for a positive count, but servers in the
/// wild accept zero as "already expired"), and a timeout longer than
/// [`LONGEST`] is cut down to it.
pub(crate) fn decode_timeout(value: &[u8]) -> Option<Duration> {
    #[cfg(test)]
    crate::util::record_fuzz_seed("metadata", &[&[0u8][..], value].concat());
    let (&letter, digits) = value.split_last()?;
    let &(_, size) = UNITS.iter().find(|&&(l, _)| l == letter)?;
    if !(1..=8).contains(&digits.len()) {
        return None;
    }
    let mut count = 0u64;
    for &byte in digits {
        if !byte.is_ascii_digit() {
            return None;
        }
        count = count * 10 + u64::from(byte - b'0');
    }
    let nanos = count.saturating_mul(size);
    Some(Duration::from_nanos(nanos).min(LONGEST))
}

#[cfg(test)]
mod tests;
