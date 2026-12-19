//! Durations in their proto3 JSON form: decimal seconds with an `s` suffix,
//! such as `"1.5s"`.

use std::time::Duration;

/// The largest number of seconds a `google.protobuf.Duration` can hold
/// (10,000 years).
const MAX_SECONDS: u64 = 315_576_000_000;

/// A parsed proto3 duration: its magnitude and whether it was negative.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct ProtoDuration {
    pub(super) negative: bool,
    pub(super) magnitude: Duration,
}

/// Parses a proto3 JSON duration (`"1s"`, `"-0.200s"`, `".5s"`).
///
/// The seconds part takes at most [`MAX_SECONDS`]; the fraction takes at
/// most nine digits. A sign may only lead the string.
pub(super) fn parse(s: &str) -> Result<ProtoDuration, &'static str> {
    let Some(s) = s.strip_suffix('s') else {
        return Err("Not a duration (no s suffix)");
    };
    let (negative, s) = match s.as_bytes().first() {
        Some(b'-') => (true, &s[1..]),
        Some(b'+') => (false, &s[1..]),
        _ => (false, s),
    };
    let (secs, frac) = match s.split_once('.') {
        Some((secs, frac)) => (secs, Some(frac)),
        None => (s, None),
    };
    let all_digits = |part: &str| part.bytes().all(|b| b.is_ascii_digit());
    if !all_digits(secs) || !frac.is_none_or(all_digits) {
        return Err("Not a duration (not a decimal number of seconds)");
    }
    let frac = frac.unwrap_or("");
    if secs.is_empty() && frac.is_empty() {
        return Err("Not a duration (no digits)");
    }
    if frac.len() > 9 {
        return Err("Not a duration (too many digits after decimal)");
    }
    let secs = if secs.is_empty() {
        0
    } else {
        match secs.parse::<u64>() {
            Ok(n) if n <= MAX_SECONDS => n,
            _ => return Err("Not a duration (seconds out of range)"),
        }
    };
    let nanos = if frac.is_empty() {
        0
    } else {
        // At most nine digits, so this fits and the scale is at least 1.
        let digits: u32 = frac.parse().expect("checked digits");
        digits * 10u32.pow(9 - frac.len() as u32)
    };
    Ok(ProtoDuration {
        negative,
        magnitude: Duration::new(secs, nanos),
    })
}
