use std::cell::Cell;

use super::*;

#[test]
fn least_recently_used_goes_first() {
    let made = Cell::new(0);
    let mut cache = AudienceCache::new(2);
    let get = |cache: &mut AudienceCache<String>, audience: &str| {
        cache.get_or_insert_with(audience, |a| {
            made.set(made.get() + 1);
            format!("creds for {a}")
        })
    };
    assert_eq!(get(&mut cache, "a"), "creds for a");
    get(&mut cache, "b");
    // A hit makes "a" the most recent, so "b" goes when "c" comes.
    assert_eq!(get(&mut cache, "a"), "creds for a");
    assert_eq!(made.get(), 2);
    get(&mut cache, "c");
    assert_eq!(cache.audiences().collect::<Vec<_>>(), ["c", "a"]);
    get(&mut cache, "b");
    assert_eq!(made.get(), 4);
    assert_eq!(cache.audiences().collect::<Vec<_>>(), ["b", "c"]);
}

#[test]
fn a_smaller_limit_drops_the_oldest() {
    let mut cache = AudienceCache::new(10);
    for a in ["a", "b", "c", "d"] {
        cache.get_or_insert_with(a, str::to_owned);
    }
    cache.set_max_size(2);
    assert_eq!(cache.audiences().collect::<Vec<_>>(), ["d", "c"]);
    cache.set_max_size(5);
    cache.get_or_insert_with("e", str::to_owned);
    assert_eq!(cache.audiences().collect::<Vec<_>>(), ["e", "d", "c"]);
    // A limit of 0 (refused by config validation) still keeps one entry,
    // and a huge one is no limit.
    cache.set_max_size(0);
    assert_eq!(cache.audiences().count(), 1);
    let mut huge = AudienceCache::new(u64::MAX);
    huge.get_or_insert_with("x", str::to_owned);
    assert_eq!(huge.audiences().count(), 1);
}
