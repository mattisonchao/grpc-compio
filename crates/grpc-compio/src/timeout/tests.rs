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
