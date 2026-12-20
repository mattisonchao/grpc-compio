use super::*;

fn h3(port: u16, secs: u64) -> Parsed {
    Parsed::Http3(Some((port, Duration::from_secs(secs))))
}

#[test]
fn parses_h3_on_the_same_host() {
    assert_eq!(parse(r#"h3=":443"; ma=86400"#), h3(443, 86400));
    assert_eq!(parse(r#"h3=":8443""#), h3(8443, 24 * 3600));
    assert_eq!(parse(r#"h3=":443";ma=60;persist=1"#), h3(443, 60));
    // The first usable h3 alternative wins; others are skipped.
    assert_eq!(
        parse(r#"h3-29=":443"; ma=10, h2=":443", h3=":9443"; ma=5"#),
        h3(9443, 5)
    );
    // Quoted commas and semicolons don't split.
    assert_eq!(parse(r#"x=";,:1", h3=":7"; ma="30""#), h3(7, 30));
    assert_eq!(parse("clear"), Parsed::Clear);
    assert_eq!(parse(" CLEAR "), Parsed::Clear);
}

#[test]
fn ignores_what_it_cannot_use() {
    for value in [
        "",
        r#"h2=":443""#,
        r#"h3="other.example:443""#, // another host
        r#"h3=":0""#,
        r#"h3=":99999""#,
        r#"h3=":443"; ma=soon"#,
        r#"h3=:443"#, // unquoted
        "h3",
    ] {
        assert_eq!(parse(value), Parsed::Http3(None), "{value:?}");
    }
}

#[test]
fn advertisements_last_their_max_age() {
    let mut cache = Http3Cache::default();
    let t0 = Instant::now();
    assert_eq!(cache.http3_port("a:1", t0), None);
    assert!(cache.advertised("a:1", r#"h3=":2"; ma=10"#, t0));
    assert_eq!(cache.http3_port("a:1", t0), Some(2));
    assert_eq!(cache.http3_port("b:1", t0), None, "per server");
    assert_eq!(
        cache.http3_port("a:1", t0 + Duration::from_secs(9)),
        Some(2)
    );
    assert_eq!(cache.http3_port("a:1", t0 + Duration::from_secs(10)), None);
    // A fresh advertisement renews it; `clear` forgets it.
    assert!(cache.advertised("a:1", r#"h3=":3""#, t0 + Duration::from_secs(10)));
    assert_eq!(
        cache.http3_port("a:1", t0 + Duration::from_secs(11)),
        Some(3)
    );
    assert!(!cache.advertised("a:1", "clear", t0 + Duration::from_secs(11)));
    assert_eq!(cache.http3_port("a:1", t0 + Duration::from_secs(11)), None);
    // A header with no h3 asks for nothing.
    assert!(!cache.advertised("a:1", r#"h2=":1""#, t0));
}

#[test]
fn failures_back_off_doubling_up_to_the_cap() {
    let mut cache = Http3Cache::default();
    let mut now = Instant::now();
    cache.advertised("a:1", r#"h3=":2"; ma=100000"#, now);
    let mut expected = FIRST_BACKOFF;
    for _ in 0..12 {
        cache.failed("a:1", now);
        // Held back during the backoff, and an advertisement then doesn't
        // ask the h2 connection to make way.
        assert_eq!(cache.http3_port("a:1", now), None);
        assert!(!cache.advertised("a:1", r#"h3=":2"; ma=100000"#, now));
        assert_eq!(
            cache.http3_port("a:1", now + expected - Duration::from_millis(1)),
            None
        );
        now += expected;
        assert_eq!(cache.http3_port("a:1", now), Some(2));
        expected = (expected * 2).min(MAX_BACKOFF);
    }
    assert_eq!(expected, MAX_BACKOFF);
    // Success resets it: the next failure waits the first backoff again.
    cache.succeeded("a:1");
    cache.failed("a:1", now);
    assert_eq!(cache.http3_port("a:1", now + FIRST_BACKOFF), Some(2));
}

#[test]
fn a_failure_before_any_advertisement_still_backs_off() {
    let mut cache = Http3Cache::default();
    let now = Instant::now();
    cache.failed("a:1", now);
    // Advertised during the backoff: remembered, but not tried yet.
    assert!(!cache.advertised("a:1", r#"h3=":2""#, now));
    assert_eq!(cache.http3_port("a:1", now + FIRST_BACKOFF), Some(2));
}

#[test]
fn a_huge_max_age_from_the_server_never_expires() {
    // `ma` is the server's to choose; u64::MAX seconds once overflowed the
    // clock and panicked.
    let mut cache = Http3Cache::default();
    let t0 = Instant::now();
    let header = format!(r#"h3=":2"; ma={}"#, u64::MAX);
    assert!(cache.advertised("a:1", &header, t0));
    assert_eq!(
        cache.http3_port("a:1", t0 + Duration::from_secs(50 * 365 * 24 * 3600)),
        Some(2)
    );
}
