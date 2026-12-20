//! The owner-core hints a [`CoreAwareChannel`](super::CoreAwareChannel)
//! learns: which server core owns each route key, from the
//! `compio-owner-core` response header.
//!
//! [`HintCache`] is a bounded LRU map, sans-IO: the channel owns one, reads
//! it before each call and writes what calls report.

use std::collections::{BTreeMap, HashMap};

pub(crate) use crate::routing::OWNER_CORE;
use crate::routing::{CoreId, RouteKey};

/// The default bound on a channel's hints.
pub(crate) const DEFAULT_CAPACITY: usize = 65_536;

/// Reads a `compio-owner-core` value: a decimal core number. `None` for
/// anything else.
pub(crate) fn parse_owner_core(value: &[u8]) -> Option<CoreId> {
    if value.is_empty() || !value.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let text = std::str::from_utf8(value).ok()?;
    text.parse::<u32>().ok().map(CoreId::new)
}

/// `RouteKey → core`, holding at most `capacity` keys: the least recently
/// used goes first. A newer hint for a key replaces the older one.
#[derive(Debug)]
pub(crate) struct HintCache {
    capacity: usize,
    /// Each key's core and the tick it was last used at.
    entries: HashMap<RouteKey, Entry>,
    /// The keys by the tick they were last used at, oldest first.
    by_use: BTreeMap<u64, RouteKey>,
    tick: u64,
}

#[derive(Debug, Clone, Copy)]
struct Entry {
    core: CoreId,
    used: u64,
}

impl Default for HintCache {
    fn default() -> Self {
        HintCache::new(DEFAULT_CAPACITY)
    }
}

impl HintCache {
    /// An empty cache of at most `capacity` keys; 0 keeps none.
    pub(crate) fn new(capacity: usize) -> Self {
        HintCache {
            capacity,
            entries: HashMap::new(),
            by_use: BTreeMap::new(),
            tick: 0,
        }
    }

    /// The most keys kept.
    pub(crate) fn capacity(&self) -> usize {
        self.capacity
    }

    /// Changes the bound, dropping the least recently used keys over it.
    pub(crate) fn set_capacity(&mut self, capacity: usize) {
        self.capacity = capacity;
        self.evict();
    }

    /// The number of keys held.
    pub(crate) fn len(&self) -> usize {
        self.entries.len()
    }

    /// The core that owns `key`, as last heard, and marks the key used.
    pub(crate) fn get(&mut self, key: RouteKey) -> Option<CoreId> {
        let tick = self.next_tick();
        let entry = self.entries.get_mut(&key)?;
        self.by_use.remove(&entry.used);
        entry.used = tick;
        self.by_use.insert(tick, key);
        Some(entry.core)
    }

    /// The core that owns `key`, as last heard, without marking it used.
    pub(crate) fn peek(&self, key: RouteKey) -> Option<CoreId> {
        self.entries.get(&key).map(|entry| entry.core)
    }

    /// Records that `core` owns `key`, replacing an older hint, and marks
    /// the key used.
    pub(crate) fn insert(&mut self, key: RouteKey, core: CoreId) {
        if self.capacity == 0 {
            return;
        }
        let used = self.next_tick();
        if let Some(old) = self.entries.insert(key, Entry { core, used }) {
            self.by_use.remove(&old.used);
        }
        self.by_use.insert(used, key);
        self.evict();
    }

    fn next_tick(&mut self) -> u64 {
        self.tick += 1;
        self.tick
    }

    fn evict(&mut self) {
        while self.entries.len() > self.capacity {
            let Some((_, key)) = self.by_use.pop_first() else {
                break;
            };
            self.entries.remove(&key);
        }
    }
}

#[cfg(test)]
mod tests {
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
}
