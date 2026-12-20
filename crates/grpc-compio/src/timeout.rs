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
mod tests {
    use super::*;

    const SEC: u64 = 1_000_000_000;

    #[test]
    fn encodes_in_the_finest_unit_that_fits() {
        let cases = [
            (Duration::ZERO, "0n"),
            (Duration::from_nanos(1), "1n"),
            (Duration::from_nanos(MAX_COUNT), "99999999n"),
            // One past eight digits of nanoseconds: microseconds, rounded up.
            (Duration::from_nanos(MAX_COUNT + 1), "100000u"),
            (Duration::from_nanos(MAX_COUNT + 2), "100001u"),
            (Duration::from_millis(250), "250000u"),
            (Duration::from_secs(1), "1000000u"),
            (Duration::from_secs(100), "100000m"),
            (Duration::from_secs(1_000_000), "1000000S"),
            (Duration::from_secs(100_000_000), "1666667M"),
            (Duration::from_secs(60 * 99_999_999 + 1), "1666667H"),
        ];
        for (timeout, want) in cases {
            assert_eq!(encode_timeout(timeout), want, "{timeout:?}");
        }
    }

    #[test]
    fn encodes_past_every_unit_in_hours() {
        let hours = 200_000_000u64;
        let timeout = Duration::from_secs(hours * 3600);
        assert_eq!(encode_timeout(timeout), format!("{hours}H"));
    }

    #[test]
    fn decodes_each_unit() {
        let cases: [(&str, Duration); 7] = [
            ("7H", Duration::from_secs(7 * 3600)),
            ("7M", Duration::from_secs(7 * 60)),
            ("7S", Duration::from_secs(7)),
            ("7m", Duration::from_millis(7)),
            ("7u", Duration::from_micros(7)),
            ("7n", Duration::from_nanos(7)),
            ("00000007S", Duration::from_secs(7)),
        ];
        for (value, want) in cases {
            assert_eq!(decode_timeout(value.as_bytes()), Some(want), "{value}");
        }
    }

    #[test]
    fn decodes_zero() {
        assert_eq!(decode_timeout(b"0m"), Some(Duration::ZERO));
    }

    #[test]
    fn rejects_what_is_not_a_timeout() {
        let bad = [
            "",
            "m",
            "5",
            "5s",
            "5h",
            "5x",
            "123456789n",
            "+5S",
            "-5S",
            "5.0S",
            " 5S",
            "5S ",
            "5 S",
            "٥S",
            "5SS",
        ];
        for value in bad {
            assert_eq!(decode_timeout(value.as_bytes()), None, "{value:?}");
        }
    }

    #[test]
    fn caps_huge_timeouts() {
        assert_eq!(decode_timeout(b"99999999H"), Some(LONGEST));
        // 99,999,999 minutes fit.
        assert_eq!(
            decode_timeout(b"99999999M"),
            Some(Duration::from_secs(99_999_999 * 60))
        );
    }

    #[test]
    fn a_written_timeout_reads_back_no_shorter() {
        for nanos in [
            1,
            999,
            1_000,
            1_000_001,
            SEC - 1,
            SEC + 1,
            123_456_789_012,
            9_999_999_999_999,
            1_000 * 3600 * SEC + 7,
        ] {
            let timeout = Duration::from_nanos(nanos);
            let back = decode_timeout(encode_timeout(timeout).as_bytes()).unwrap();
            assert!(back >= timeout, "{timeout:?} read back as {back:?}");
        }
    }
}
