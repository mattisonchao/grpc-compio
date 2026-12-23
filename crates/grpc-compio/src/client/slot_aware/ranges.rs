//! [`RangeCache`]: which server (and slot) owns which keys, as redirects
//! said. Sans-IO: the channel owns one, reads it before each call and
//! writes what redirects say.

use std::collections::BTreeMap;

use crate::routing::{KeyRange, RouteKey, SlotId};

/// A server a slot-aware channel knows, by its place in the channel's list.
pub(super) type ServerId = u32;

/// What one remembered range counts as against a channel's range memory
/// budget, like a hint: its entry in the map and in the use order.
pub(super) const BYTES_PER_RANGE: usize = 128;

/// The default range memory budget: 8 MiB, 65,536 ranges.
pub(super) const DEFAULT_RANGE_MEMORY: usize = 8 << 20;

/// Where a redirect said a range of keys lives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Placed {
    pub(super) server: ServerId,
    pub(super) slot: Option<SlotId>,
}

#[derive(Debug)]
struct Entry {
    /// The first key past the range; `None`: through `u64::MAX`.
    end: Option<u64>,
    placed: Placed,
    used: u64,
}

impl Entry {
    fn ends_after(&self, key: u64) -> bool {
        self.end.is_none_or(|end| end > key)
    }
}

/// Disjoint key ranges, each placed on a server, holding at most
/// `capacity` ranges: the least recently used goes first. A newer range
/// replaces every older one it overlaps.
#[derive(Debug)]
pub(super) struct RangeCache {
    capacity: usize,
    /// By each range's first key.
    entries: BTreeMap<u64, Entry>,
    /// The ranges' first keys by the tick they were last used at.
    by_use: BTreeMap<u64, u64>,
    tick: u64,
}

impl Default for RangeCache {
    fn default() -> Self {
        RangeCache::new(DEFAULT_RANGE_MEMORY / BYTES_PER_RANGE)
    }
}

impl RangeCache {
    pub(super) fn new(capacity: usize) -> Self {
        RangeCache {
            capacity,
            entries: BTreeMap::new(),
            by_use: BTreeMap::new(),
            tick: 0,
        }
    }

    pub(super) fn capacity(&self) -> usize {
        self.capacity
    }

    pub(super) fn set_capacity(&mut self, capacity: usize) {
        self.capacity = capacity;
        self.evict();
    }

    pub(super) fn len(&self) -> usize {
        self.entries.len()
    }

    /// The first key of the range holding `key`.
    fn start_of(&self, key: RouteKey) -> Option<u64> {
        let key = key.get();
        let (&start, entry) = self.entries.range(..=key).next_back()?;
        entry.ends_after(key).then_some(start)
    }

    /// Where `key` lives, as last heard, and marks its range used.
    pub(super) fn get(&mut self, key: RouteKey) -> Option<Placed> {
        let start = self.start_of(key)?;
        let tick = self.next_tick();
        let entry = self.entries.get_mut(&start).expect("start_of found it");
        self.by_use.remove(&entry.used);
        entry.used = tick;
        self.by_use.insert(tick, start);
        Some(entry.placed)
    }

    /// Where `key` lives, as last heard, without marking it used.
    pub(super) fn peek(&self, key: RouteKey) -> Option<Placed> {
        self.start_of(key).map(|start| self.entries[&start].placed)
    }

    /// Records that `range` lives at `placed`, forgetting every range it
    /// overlaps. An empty range is ignored.
    pub(super) fn insert(&mut self, range: KeyRange, placed: Placed) {
        if self.capacity == 0 || range.is_empty() {
            return;
        }
        let start = range.start().get();
        let end = range.end().map(RouteKey::get);
        let mut overlapped: Vec<u64> = Vec::new();
        if let Some((&before, entry)) = self.entries.range(..start).next_back()
            && entry.ends_after(start)
        {
            overlapped.push(before);
        }
        let within = match end {
            Some(end) => self.entries.range(start..end),
            None => self.entries.range(start..),
        };
        overlapped.extend(within.map(|(&start, _)| start));
        for start in overlapped {
            self.remove(start);
        }
        let used = self.next_tick();
        self.entries.insert(start, Entry { end, placed, used });
        self.by_use.insert(used, start);
        self.evict();
    }

    /// Records where the one key `key` lives.
    pub(super) fn insert_key(&mut self, key: RouteKey, placed: Placed) {
        let range = match key.get().checked_add(1) {
            Some(next) => KeyRange::new(key, RouteKey::from(next)),
            None => KeyRange::from_start(key),
        };
        self.insert(range, placed);
    }

    /// Forgets every range placed on `server`.
    pub(super) fn remove_server(&mut self, server: ServerId) {
        let gone: Vec<u64> = self
            .entries
            .iter()
            .filter(|(_, entry)| entry.placed.server == server)
            .map(|(&start, _)| start)
            .collect();
        for start in gone {
            self.remove(start);
        }
    }

    fn remove(&mut self, start: u64) {
        let entry = self
            .entries
            .remove(&start)
            .expect("only ranges held are removed");
        self.by_use.remove(&entry.used);
    }

    fn next_tick(&mut self) -> u64 {
        self.tick += 1;
        self.tick
    }

    fn evict(&mut self) {
        while self.entries.len() > self.capacity {
            let Some((_, start)) = self.by_use.pop_first() else {
                break; // coverage: unreachable (by_use and entries hold the same ranges)
            };
            self.entries.remove(&start);
        }
    }
}

#[cfg(test)]
mod tests;
