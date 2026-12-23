use super::*;

fn key(k: u64) -> RouteKey {
    RouteKey::from(k)
}

fn slot(c: u32) -> SlotId {
    SlotId::new(c)
}

#[test]
fn remembers_and_overwrites() {
    let mut cache: HintCache = HintCache::new(4);
    assert_eq!(cache.get(key(1)), None);
    cache.insert(key(1), slot(3));
    assert_eq!(cache.get(key(1)), Some(slot(3)));
    // The newest hint wins, older or not.
    cache.insert(key(1), slot(0));
    assert_eq!(cache.peek(key(1)), Some(slot(0)));
    cache.insert(key(1), slot(2));
    assert_eq!(cache.peek(key(1)), Some(slot(2)));
    assert_eq!(cache.len(), 1);
}

#[test]
fn drops_the_least_recently_used() {
    let mut cache: HintCache = HintCache::new(3);
    for k in 0..3 {
        cache.insert(key(k), slot(k as u32));
    }
    // Using key 0 makes key 1 the oldest.
    assert_eq!(cache.get(key(0)), Some(slot(0)));
    cache.insert(key(3), slot(3));
    assert_eq!(cache.len(), 3);
    assert_eq!(cache.peek(key(1)), None);
    for k in [0, 2, 3] {
        assert!(cache.peek(key(k)).is_some(), "key {k} kept");
    }
    // Overwriting counts as a use too.
    cache.insert(key(2), slot(1));
    cache.insert(key(4), slot(4));
    assert_eq!(cache.peek(key(0)), None);
    assert_eq!(cache.peek(key(2)), Some(slot(1)));
}

#[test]
fn peeking_does_not_count_as_use() {
    let mut cache: HintCache = HintCache::new(2);
    cache.insert(key(0), slot(0));
    cache.insert(key(1), slot(1));
    assert_eq!(cache.peek(key(0)), Some(slot(0)));
    cache.insert(key(2), slot(2));
    assert_eq!(cache.peek(key(0)), None);
}

#[test]
fn stays_within_its_bound() {
    let mut cache: HintCache = HintCache::new(100);
    for k in 0..10_000u64 {
        cache.insert(key(k % 250), slot((k % 7) as u32));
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
    let mut cache: HintCache = HintCache::new(4);
    assert_eq!(cache.capacity(), 4);
    cache.set_capacity(2);
    assert_eq!(cache.capacity(), 2);
    assert_eq!(HintCache::<SlotId>::default().capacity(), DEFAULT_CAPACITY);
}

#[test]
fn zero_capacity_keeps_nothing() {
    let mut cache: HintCache = HintCache::new(0);
    cache.insert(key(1), slot(1));
    assert_eq!(cache.len(), 0);
    assert_eq!(cache.get(key(1)), None);
}

#[test]
fn parses_decimal_slots_only() {
    assert_eq!(parse_owner_slot(b"0"), Some(slot(0)));
    assert_eq!(parse_owner_slot(b"17"), Some(slot(17)));
    assert_eq!(parse_owner_slot(b"4294967295"), Some(slot(u32::MAX)));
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
        assert_eq!(parse_owner_slot(bad), None, "{bad:?}");
    }
}

/// The default budget is 8 MiB at 128 bytes a key: 65,536 keys.
#[test]
fn the_default_memory_budget_is_65536_keys() {
    assert_eq!(DEFAULT_MEMORY, 8 * 1024 * 1024);
    assert_eq!(BYTES_PER_HINT, 128);
    assert_eq!(DEFAULT_CAPACITY, 65_536);
}
