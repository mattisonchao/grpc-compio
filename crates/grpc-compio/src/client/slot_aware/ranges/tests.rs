use super::*;

fn key(k: u64) -> RouteKey {
    RouteKey::from(k)
}

fn on(server: ServerId, slot: Option<u32>) -> Placed {
    Placed {
        server,
        slot: slot.map(SlotId::new),
    }
}

fn range(start: u64, end: u64) -> KeyRange {
    KeyRange::new(key(start), key(end))
}

#[test]
fn a_range_places_its_keys_only() {
    let mut cache = RangeCache::new(8);
    cache.insert(range(10, 20), on(1, Some(2)));
    assert_eq!(cache.get(key(9)), None);
    assert_eq!(cache.get(key(10)), Some(on(1, Some(2))));
    assert_eq!(cache.peek(key(19)), Some(on(1, Some(2))));
    assert_eq!(cache.get(key(20)), None);
    assert_eq!(cache.len(), 1);
}

#[test]
fn a_range_to_the_end_holds_the_last_key() {
    let mut cache = RangeCache::new(8);
    cache.insert(KeyRange::from_start(key(u64::MAX - 1)), on(1, None));
    assert_eq!(cache.get(key(u64::MAX)), Some(on(1, None)));
    cache.insert_key(key(u64::MAX), on(2, None));
    assert_eq!(cache.get(key(u64::MAX)), Some(on(2, None)));
    assert_eq!(
        cache.get(key(u64::MAX - 1)),
        None,
        "the overlapped range went"
    );
}

#[test]
fn one_key_is_a_range_of_one() {
    let mut cache = RangeCache::new(8);
    cache.insert_key(key(7), on(3, Some(1)));
    assert_eq!(cache.get(key(7)), Some(on(3, Some(1))));
    assert_eq!(cache.get(key(6)), None);
    assert_eq!(cache.get(key(8)), None);
}

#[test]
fn a_newer_range_replaces_those_it_overlaps() {
    let mut cache = RangeCache::new(8);
    cache.insert(range(0, 10), on(1, None));
    cache.insert(range(10, 20), on(2, None));
    cache.insert(range(20, 30), on(3, None));
    cache.insert(range(40, 50), on(4, None));
    // Overlaps the end of the first, all of the second, the start of the
    // third.
    cache.insert(range(5, 25), on(5, None));
    assert_eq!(cache.get(key(0)), None);
    assert_eq!(cache.get(key(5)), Some(on(5, None)));
    assert_eq!(cache.get(key(24)), Some(on(5, None)));
    assert_eq!(cache.get(key(25)), None);
    assert_eq!(cache.get(key(45)), Some(on(4, None)));
    assert_eq!(cache.len(), 2);
    // One to the end overlaps everything after its start.
    cache.insert(KeyRange::from_start(key(1)), on(6, None));
    assert_eq!(cache.len(), 1);
    assert_eq!(cache.get(key(45)), Some(on(6, None)));
}

#[test]
fn empty_ranges_and_no_capacity_keep_nothing() {
    let mut cache = RangeCache::new(8);
    cache.insert(range(5, 5), on(1, None));
    assert_eq!(cache.len(), 0);
    let mut none = RangeCache::new(0);
    none.insert(range(1, 5), on(1, None));
    assert_eq!(none.len(), 0);
    assert_eq!(none.capacity(), 0);
}

#[test]
fn drops_the_least_recently_used() {
    let mut cache = RangeCache::new(2);
    cache.insert(range(0, 10), on(1, None));
    cache.insert(range(10, 20), on(2, None));
    // A use keeps the first.
    assert!(cache.get(key(1)).is_some());
    cache.insert(range(20, 30), on(3, None));
    assert_eq!(cache.peek(key(15)), None);
    assert_eq!(cache.peek(key(1)), Some(on(1, None)));
    cache.set_capacity(1);
    assert_eq!(cache.len(), 1);
    assert_eq!(cache.peek(key(25)), Some(on(3, None)));
}

#[test]
fn a_server_gone_takes_its_ranges() {
    let mut cache = RangeCache::default();
    assert_eq!(cache.capacity(), 65_536);
    cache.insert(range(0, 10), on(1, None));
    cache.insert(range(10, 20), on(2, None));
    cache.insert(range(20, 30), on(1, Some(4)));
    cache.remove_server(1);
    assert_eq!(cache.len(), 1);
    assert_eq!(cache.peek(key(15)), Some(on(2, None)));
    // Its use order went with it: more ranges evict nothing stale.
    cache.set_capacity(1);
    assert_eq!(cache.peek(key(15)), Some(on(2, None)));
}
