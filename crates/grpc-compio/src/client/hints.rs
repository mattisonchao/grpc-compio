//! The owner-slot hints a [`SlotAwareChannel`](super::SlotAwareChannel)
//! learns: which server slot owns each route key, from the
//! `compio-owner-slot` response header.
//!
//! [`HintCache`] is a bounded LRU map, sans-IO: the channel owns one, reads
//! it before each call and writes what calls report.

use std::collections::{BTreeMap, HashMap};

pub(crate) use crate::routing::OWNER_SLOT;
use crate::routing::{RouteKey, SlotId};

/// What one remembered key counts as against a channel's hint memory
/// budget: measured at 85 to 115 bytes live (the key's entry in the map and
/// in the use order), rounded up.
pub(crate) const BYTES_PER_HINT: usize = 128;

/// The default hint memory budget: 8 MiB, 65,536 keys.
pub(crate) const DEFAULT_MEMORY: usize = 8 << 20;

/// The default bound on a channel's hints, in keys.
pub(crate) const DEFAULT_CAPACITY: usize = DEFAULT_MEMORY / BYTES_PER_HINT;

/// Reads a `compio-owner-slot` value: a decimal slot number. `None` for
/// anything else.
pub(crate) fn parse_owner_slot(value: &[u8]) -> Option<SlotId> {
    if value.is_empty() || !value.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let text = std::str::from_utf8(value).ok()?;
    text.parse::<u32>().ok().map(SlotId::new)
}

/// `RouteKey → slot` (or what else a channel remembers per key), holding
/// at most `capacity` keys: the least recently used goes first. A newer
/// hint for a key replaces the older one.
#[derive(Debug)]
pub(crate) struct HintCache<V = SlotId> {
    capacity: usize,
    /// Each key's slot and the tick it was last used at.
    entries: HashMap<RouteKey, Entry<V>>,
    /// The keys by the tick they were last used at, oldest first.
    by_use: BTreeMap<u64, RouteKey>,
    tick: u64,
}

#[derive(Debug, Clone, Copy)]
struct Entry<V> {
    slot: V,
    used: u64,
}

impl<V: Copy> Default for HintCache<V> {
    fn default() -> Self {
        HintCache::new(DEFAULT_CAPACITY)
    }
}

impl<V: Copy> HintCache<V> {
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

    /// The slot that owns `key`, as last heard, and marks the key used.
    pub(crate) fn get(&mut self, key: RouteKey) -> Option<V> {
        let tick = self.next_tick();
        let entry = self.entries.get_mut(&key)?;
        self.by_use.remove(&entry.used);
        entry.used = tick;
        self.by_use.insert(tick, key);
        Some(entry.slot)
    }

    /// The slot that owns `key`, as last heard, without marking it used.
    pub(crate) fn peek(&self, key: RouteKey) -> Option<V> {
        self.entries.get(&key).map(|entry| entry.slot)
    }

    /// Records that `slot` owns `key`, replacing an older hint, and marks
    /// the key used.
    pub(crate) fn insert(&mut self, key: RouteKey, slot: V) {
        if self.capacity == 0 {
            return;
        }
        let used = self.next_tick();
        if let Some(old) = self.entries.insert(key, Entry { slot, used }) {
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
                break; // coverage: unreachable (by_use and entries hold the same keys)
            };
            self.entries.remove(&key);
        }
    }
}

#[cfg(test)]
mod tests;
