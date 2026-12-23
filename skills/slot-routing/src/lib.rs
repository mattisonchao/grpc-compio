//! The placement examples of the slot-routing skill. grpc-compio ships no
//! placement: an application says which slot owns a key, and these are two
//! ways to do it.
//!
//! - [`HashPlacement`] computes the owner from the key and the number of
//!   slots. Every slot agrees without sharing anything, and it never
//!   misses. It suits many or short-lived keys; with few keys per slot it is
//!   uneven (8 keys on 8 slots leave about 2.7 slots idle).
//! - [`TablePlacement`] places each new key on the slot with the fewest
//!   keys, in a [`Table`] the slots share. Each slot keeps its own copy of
//!   the owners it has seen, so a lookup never takes the table's lock; a key
//!   the copy doesn't have misses, and resolving asks the table once. It
//!   suits a bounded set of long-lived keys (shards, tenants), with exact
//!   balance.
//!
//! [`by_header`] is a router for both: the key is a request header.
//! [`by_header_or_message`] also finds it in the request message, for
//! clients that send it only there.

use std::cell::RefCell;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{Arc, Mutex};

use grpc_compio::routing::{Lookup, Placement, Route, RouteKey, RouteRequest, Router, SlotId};

/// A router whose key is the request header `name`: a number as is, any
/// other value hashed ([`RouteKey::from_bytes`]). A call without the header
/// runs where it arrives.
pub fn by_header(name: &'static str) -> impl Router {
    move |req: &RouteRequest| match req.metadata().get(name) {
        Some(value) => match value.to_str().ok().and_then(|v| v.parse::<u64>().ok()) {
            Some(number) => Route::Key(RouteKey::from(number)),
            None => Route::Key(RouteKey::from_bytes(value.as_encoded_bytes())),
        },
        None => Route::Here,
    }
}

/// As [`by_header`], and for a call without the header, the key in its
/// first request message: the server reads the message
/// ([`Route::ReadMessage`]) and `key_of` finds the key in its bytes. A call
/// with no message, or none `key_of` reads a key from, runs where it
/// arrives.
pub fn by_header_or_message(
    name: &'static str,
    key_of: fn(&[u8]) -> Option<RouteKey>,
) -> impl Router {
    let header = by_header(name);
    move |req: &RouteRequest| {
        if req.metadata().contains_key(name) {
            return header.route(req);
        }
        match req.message() {
            None => Route::ReadMessage,
            Some(_) if req.message_missing() => Route::Here,
            Some(message) => key_of(message).map_or(Route::Here, Route::Key),
        }
    }
}

/// Spreads keys over `slots` slots by a hash of the key.
#[derive(Debug, Clone, Copy)]
pub struct HashPlacement {
    slots: u32,
}

impl HashPlacement {
    /// A hash over `slots` slots (at least one).
    pub fn new(slots: u32) -> Self {
        HashPlacement {
            slots: slots.max(1),
        }
    }

    /// The slot that owns `key`.
    pub fn owner(&self, key: RouteKey) -> SlotId {
        // Scramble the key (nearby shard ids land far apart), then scale it
        // into 0..slots.
        let mut z = key.get();
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        let slot = (u128::from(z) * u128::from(self.slots)) >> 64;
        SlotId::new(u32::try_from(slot).expect("below the number of slots"))
    }
}

impl Placement for HashPlacement {
    fn lookup(&self, key: RouteKey) -> Lookup {
        Lookup::Slot(self.owner(key))
    }
}

/// The owners of the keys, shared by every slot: create it once, outside
/// the per-slot closure, and give each slot a [`TablePlacement`] over it.
#[derive(Debug)]
pub struct Table {
    owners: Mutex<HashMap<RouteKey, SlotId>>,
    /// How many keys each slot owns.
    load: Mutex<Vec<usize>>,
}

impl Table {
    /// An empty table over `slots` slots (at least one).
    pub fn new(slots: u32) -> Arc<Table> {
        Arc::new(Table {
            owners: Mutex::new(HashMap::new()),
            load: Mutex::new(vec![0; slots.max(1) as usize]),
        })
    }

    /// The slot that owns `key`: the one it was placed on, or, for a new
    /// key, the slot with the fewest keys.
    pub fn place(&self, key: RouteKey) -> SlotId {
        let mut owners = self.owners.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(owner) = owners.get(&key) {
            return *owner;
        }
        let mut load = self.load.lock().unwrap_or_else(|e| e.into_inner());
        let (least, _) = load
            .iter()
            .enumerate()
            .min_by_key(|(_, keys)| **keys)
            .expect("at least one slot");
        load[least] += 1;
        let owner = SlotId::new(u32::try_from(least).expect("fewer than 2^32 slots"));
        owners.insert(key, owner);
        owner
    }

    /// How many keys slot `slot` owns.
    pub fn load(&self, slot: SlotId) -> usize {
        let load = self.load.lock().unwrap_or_else(|e| e.into_inner());
        load.get(slot.index()).copied().unwrap_or(0)
    }
}

/// One slot's view of a [`Table`]: the owners this slot has seen. A lookup
/// reads only this slot's copy; a miss asks the table.
#[derive(Clone)]
pub struct TablePlacement {
    table: Arc<Table>,
    seen: Rc<RefCell<HashMap<RouteKey, SlotId>>>,
}

impl TablePlacement {
    /// A view of `table`, for one slot.
    pub fn new(table: &Arc<Table>) -> Self {
        TablePlacement {
            table: table.clone(),
            seen: Rc::default(),
        }
    }

    /// `key`'s owner in the table, remembered for the next lookup.
    fn place(&self, key: RouteKey) -> SlotId {
        let owner = self.table.place(key);
        self.seen.borrow_mut().insert(key, owner);
        owner
    }
}

impl Placement for TablePlacement {
    fn lookup(&self, key: RouteKey) -> Lookup {
        match self.seen.borrow().get(&key) {
            Some(owner) => Lookup::Slot(*owner),
            None => Lookup::Miss,
        }
    }

    fn resolve(
        &self,
        key: RouteKey,
        _req: &RouteRequest<'_>,
    ) -> Pin<Box<dyn Future<Output = Option<SlotId>>>> {
        // The table is in this process, so this doesn't wait; a table kept
        // elsewhere (a control thread, a remote service) would be awaited
        // here.
        let owner = self.place(key);
        Box::pin(async move { Some(owner) })
    }
}

#[cfg(test)]
mod tests;
