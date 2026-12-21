use super::*;

fn key(k: u64) -> RouteKey {
    RouteKey::from(k)
}

fn core(c: u32) -> CoreId {
    CoreId::new(c)
}

#[test]
fn remembers_and_overwrites() {
    let mut cache = HintCache::new(4);
    assert_eq!(cache.get(key(1)), None);
    cache.insert(key(1), core(3));
    assert_eq!(cache.get(key(1)), Some(core(3)));
    // The newest hint wins, older or not.
    cache.insert(key(1), core(0));
    assert_eq!(cache.peek(key(1)), Some(core(0)));
    cache.insert(key(1), core(2));
    assert_eq!(cache.peek(key(1)), Some(core(2)));
    assert_eq!(cache.len(), 1);
}

#[test]
fn drops_the_least_recently_used() {
    let mut cache = HintCache::new(3);
    for k in 0..3 {
        cache.insert(key(k), core(k as u32));
    }
    // Using key 0 makes key 1 the oldest.
    assert_eq!(cache.get(key(0)), Some(core(0)));
    cache.insert(key(3), core(3));
    assert_eq!(cache.len(), 3);
    assert_eq!(cache.peek(key(1)), None);
    for k in [0, 2, 3] {
        assert!(cache.peek(key(k)).is_some(), "key {k} kept");
    }
    // Overwriting counts as a use too.
    cache.insert(key(2), core(1));
    cache.insert(key(4), core(4));
    assert_eq!(cache.peek(key(0)), None);
    assert_eq!(cache.peek(key(2)), Some(core(1)));
}

#[test]
fn peeking_does_not_count_as_use() {
    let mut cache = HintCache::new(2);
    cache.insert(key(0), core(0));
    cache.insert(key(1), core(1));
    assert_eq!(cache.peek(key(0)), Some(core(0)));
    cache.insert(key(2), core(2));
    assert_eq!(cache.peek(key(0)), None);
}

#[test]
fn stays_within_its_bound() {
    let mut cache = HintCache::new(100);
    for k in 0..10_000u64 {
        cache.insert(key(k % 250), core((k % 7) as u32));
        if k % 3 == 0 {
            cache.get(key(k % 97));
        }
        assert!(cache.len() <= 100);
    }
    assert_eq!(cache.len(), 100);
    assert_eq!(cache.by_use.len(), 100);
    cache.set_capacity(10);
    assert_eq!(cache.len(), 10);
    assert_eq!(cache.by_use.len(), 10);
    // The newest keys stayed.
    assert!(cache.peek(key(9_999 % 250)).is_some());
}

/// The capacity is the bound it was made with, or last set to.
#[test]
fn capacity_is_the_bound_set() {
    let mut cache = HintCache::new(4);
    assert_eq!(cache.capacity(), 4);
    cache.set_capacity(2);
    assert_eq!(cache.capacity(), 2);
    assert_eq!(HintCache::default().capacity(), DEFAULT_CAPACITY);
}

#[test]
fn zero_capacity_keeps_nothing() {
    let mut cache = HintCache::new(0);
    cache.insert(key(1), core(1));
    assert_eq!(cache.len(), 0);
    assert_eq!(cache.get(key(1)), None);
}

#[test]
fn parses_decimal_cores_only() {
    assert_eq!(parse_owner_core(b"0"), Some(core(0)));
    assert_eq!(parse_owner_core(b"17"), Some(core(17)));
    assert_eq!(parse_owner_core(b"4294967295"), Some(core(u32::MAX)));
    for bad in [
        &b""[..],
        b"-1",
        b"+1",
        b" 1",
        b"1 ",
        b"0x1",
        b"4294967296",
        b"a",
        b"\xff",
    ] {
        assert_eq!(parse_owner_core(bad), None, "{bad:?}");
    }
}
