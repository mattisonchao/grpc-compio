//! The receivers of one kind of slot work on this thread (handed-off calls,
//! steered connections), by group, slot and lane.
//!
//! Work that arrived on lane L (a listening port) goes to the receiving
//! slot's server on lane L. When that slot has no server on L, it goes to
//! the slot's one server only while no slot of the group has had more than
//! one server (`SlotGroup::single_lane`): an application with one server
//! per slot, whatever their ports, hands off as it did before slots had
//! lanes. Otherwise nothing takes it.

use std::cell::RefCell;
use std::collections::{HashMap, HashSet};

use crate::routing::{Lane, SlotId};

/// A group (by its id) and one of its slots.
pub(super) type Key = (usize, SlotId);

/// The receivers on this thread, `R` each.
pub(super) struct Receivers<R> {
    by_slot: RefCell<HashMap<Key, Vec<(Lane, R)>>>,
    /// The slots and lanes a miss was logged for, so each is logged once.
    missed: RefCell<HashSet<(Key, Lane)>>,
}

impl<R: Clone> Receivers<R> {
    pub(super) fn new() -> Self {
        Receivers {
            by_slot: RefCell::default(),
            missed: RefCell::default(),
        }
    }

    /// Registers `receiver` for `key`'s `lane`.
    pub(super) fn insert(&self, key: Key, lane: Lane, receiver: R) {
        let mut by_slot = self.by_slot.borrow_mut();
        let lanes = by_slot.entry(key).or_default();
        lanes.retain(|(other, _)| *other != lane);
        lanes.push((lane, receiver));
    }

    /// Unregisters `key`'s `lane`, if `is_mine` says its receiver is the
    /// caller's.
    pub(super) fn remove(&self, key: Key, lane: Lane, is_mine: impl Fn(&R) -> bool) {
        let mut by_slot = self.by_slot.borrow_mut();
        let Some(lanes) = by_slot.get_mut(&key) else {
            return; // coverage: unreachable (a server unregisters what it registered)
        };
        lanes.retain(|(other, receiver)| *other != lane || !is_mine(receiver));
        if lanes.is_empty() {
            by_slot.remove(&key);
        }
    }

    /// The receiver for work that arrived on `lane` for `key`'s slot; `alone`:
    /// no slot of the group has had several servers. `None` logs the miss,
    /// once per slot and lane.
    pub(super) fn pick(&self, key: Key, lane: Lane, alone: bool, what: &str) -> Option<R> {
        let picked = self.by_slot.borrow().get(&key).and_then(|lanes| {
            match lanes.iter().find(|(other, _)| *other == lane) {
                Some((_, receiver)) => Some(receiver.clone()),
                None => match lanes.as_slice() {
                    [(_, only)] if alone => Some(only.clone()),
                    _ => None,
                },
            }
        });
        if picked.is_none() && self.missed.borrow_mut().insert((key, lane)) {
            // coverage: unreachable (tracing arg: evaluated only when a subscriber takes the level)
            tracing::warn!(
                slot = %key.1,
                %lane,
                "{what} for a slot with no server on its lane: dropped"
            );
        }
        picked
    }
}

#[cfg(test)]
mod tests;
