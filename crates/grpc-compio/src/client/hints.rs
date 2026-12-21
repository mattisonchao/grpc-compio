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
                break; // coverage: unreachable (by_use and entries hold the same keys)
            };
            self.entries.remove(&key);
        }
    }
}

#[cfg(test)]
mod tests;
