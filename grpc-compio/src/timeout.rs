// Copyright 2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Adapted from Oxia crates/oxia-common/src/rpc/grpc.rs (at f07ffb00) for grpc-compio.

//! The `grpc-timeout` header, as grpc-go reads and writes it.

use std::time::Duration;

/// `timeout` as `grpc-timeout` carries it, as grpc-go's `encodeTimeout`
/// writes it: in the finest unit that holds it in eight digits, rounded up.
///
/// Used when the client propagates the time left before a deadline, so the
/// server never sees more time than the client has.
pub(crate) fn encode_timeout(timeout: Duration) -> String {
    const MAX: u128 = 99_999_999;
    let nanos = timeout.as_nanos();
    if nanos == 0 {
        return "0n".to_owned();
    }
    let units: [(u128, char); 5] = [
        (1, 'n'),
        (1_000, 'u'),
        (1_000_000, 'm'),
        (1_000_000_000, 'S'),
        (60_000_000_000, 'M'),
    ];
    for (unit_nanos, unit) in units {
        let count = nanos.div_ceil(unit_nanos);
        if count <= MAX {
            return format!("{count}{unit}");
        }
    }
    format!("{}H", nanos.div_ceil(3_600_000_000_000))
}

/// The time a call is given by its `grpc-timeout`, or `None` when the value
/// isn't one: one to eight digits, then the unit `H`, `M`, `S`, `m`, `u` or
/// `n`.
///
/// It reads what grpc-go's `decodeTimeout` reads. Zero is accepted, though
/// the spec asks for a positive number, and a time past what 63 bits of
/// nanoseconds hold is cut down to that, as Go's `time.Duration` is.
pub(crate) fn decode_timeout(value: &[u8]) -> Option<Duration> {
    let (unit, digits) = value.split_last()?;
    let unit_nanos: u64 = match unit {
        b'H' => 3_600_000_000_000,
        b'M' => 60_000_000_000,
        b'S' => 1_000_000_000,
        b'm' => 1_000_000,
        b'u' => 1_000,
        b'n' => 1,
        _ => return None,
    };
    // Eight digits at most, which no u64 overflows with.
    if digits.is_empty() || digits.len() > 8 || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let count = digits
        .iter()
        .fold(0u64, |count, digit| count * 10 + u64::from(digit - b'0'));
    let nanos = count
        .checked_mul(unit_nanos)
        .filter(|&nanos| nanos <= i64::MAX as u64)
        .unwrap_or(i64::MAX as u64);
    Some(Duration::from_nanos(nanos))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn encode_picks_finest_unit_rounding_up() {
        assert_eq!(encode_timeout(Duration::ZERO), "0n");
        assert_eq!(
            encode_timeout(Duration::from_nanos(99_999_999)),
            "99999999n"
        );
        assert_eq!(encode_timeout(Duration::from_nanos(100_000_001)), "100001u");
        assert_eq!(encode_timeout(Duration::from_secs(1)), "1000000u");
        assert_eq!(encode_timeout(Duration::from_secs(100_000_000)), "1666667M");
    }

    #[test]
    fn decode_reads_every_unit() {
        let cases: [(&[u8], Duration); 6] = [
            (b"1H", Duration::from_secs(3600)),
            (b"2M", Duration::from_secs(120)),
            (b"3S", Duration::from_secs(3)),
            (b"4m", Duration::from_millis(4)),
            (b"5u", Duration::from_micros(5)),
            (b"6n", Duration::from_nanos(6)),
        ];
        for (value, want) in cases {
            assert_eq!(decode_timeout(value), Some(want));
        }
    }

    #[test]
    fn decode_rejects_bad_values() {
        for value in [
            &b""[..],
            b"S",
            b"1",
            b"1x",
            b"123456789S",
            b"-1S",
            b"1.5S",
            b" 1S",
        ] {
            assert_eq!(
                decode_timeout(value),
                None,
                "{:?}",
                String::from_utf8_lossy(value)
            );
        }
    }

    #[test]
    fn decode_caps_at_i64_nanos() {
        assert_eq!(
            decode_timeout(b"99999999H"),
            Some(Duration::from_nanos(i64::MAX as u64))
        );
    }

    #[test]
    fn round_trip_never_grows_shorter() {
        for nanos in [1u64, 999, 1_000_001, 123_456_789_012, 9_999_999_999_999] {
            let d = Duration::from_nanos(nanos);
            assert!(decode_timeout(encode_timeout(d).as_bytes()).unwrap() >= d);
        }
    }
}
