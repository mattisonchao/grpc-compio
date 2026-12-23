use super::*;

fn key(k: u64) -> RouteKey {
    RouteKey::from(k)
}

#[test]
fn a_half_open_range_holds_its_start_not_its_end() {
    let range = KeyRange::new(key(10), key(20));
    assert!(range.contains(key(10)));
    assert!(range.contains(key(19)));
    assert!(!range.contains(key(20)));
    assert!(!range.contains(key(9)));
    assert!(!range.is_empty());
    assert_eq!(range.start(), key(10));
    assert_eq!(range.end(), Some(key(20)));
}

#[test]
fn a_range_from_its_start_runs_to_the_last_key() {
    let range = KeyRange::from_start(key(7));
    assert!(range.contains(key(u64::MAX)));
    assert!(!range.contains(key(6)));
    assert!(!range.is_empty());
    assert_eq!(range.end(), None);
}

#[test]
fn a_range_whose_end_is_not_past_its_start_is_empty() {
    assert!(KeyRange::new(key(5), key(5)).is_empty());
    assert!(KeyRange::new(key(6), key(5)).is_empty());
    assert!(!KeyRange::new(key(5), key(5)).contains(key(5)));
}

#[test]
fn the_wire_form_is_lowercase_hex() {
    assert_eq!(
        KeyRange::new(key(0xab), key(0x1_0000)).to_wire(),
        "ab..10000"
    );
    assert_eq!(
        KeyRange::from_start(key(u64::MAX)).to_wire(),
        "ffffffffffffffff.."
    );
    assert_eq!(KeyRange::new(key(0), key(1)).to_wire(), "0..1");
}

#[test]
fn the_wire_form_parses_back() {
    for range in [
        KeyRange::new(key(0), key(u64::MAX)),
        KeyRange::from_start(key(42)),
        KeyRange::new(key(0x8000_0000_0000_0000), key(0x9000_0000_0000_0000)),
    ] {
        assert_eq!(KeyRange::from_wire(&range.to_wire()), Some(range));
    }
    assert_eq!(
        KeyRange::from_wire("AB..CD"),
        Some(KeyRange::new(key(0xab), key(0xcd)))
    );
}

#[test]
fn a_malformed_wire_range_is_none() {
    for text in [
        "",
        "..",
        "..10",
        "10",
        "10-20",
        "0x10..20",
        "+1..2",
        "1..2..3",
        "g..1",
        "1..ffffffffffffffff0",
        " 1..2",
    ] {
        assert_eq!(KeyRange::from_wire(text), None, "{text:?}");
    }
}
