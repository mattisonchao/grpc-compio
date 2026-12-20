//! The placement examples of the core-routing skill. grpc-compio ships no
//! placement: an application says which core owns a key, and these are two
//! ways to do it.
//!
//! - [`HashPlacement`] computes the owner from the key and the number of
//!   cores. Every core agrees without sharing anything, and it never
//!   misses. It suits many or short-lived keys; with few keys per core it is
//!   uneven (8 keys on 8 cores leave about 2.7 cores idle).
//! - [`TablePlacement`] places each new key on the core with the fewest
//!   keys, in a [`Table`] the cores share. Each core keeps its own copy of
//!   the owners it has seen, so a lookup never takes the table's lock; a key
//!   the copy doesn't have misses, and resolving asks the table once. It
//!   suits a bounded set of long-lived keys (shards, tenants), with exact
//!   balance.
//!
//! [`by_header`] is a router for both: the key is a request header.

use std::cell::RefCell;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{Arc, Mutex};

use grpc_compio::metadata::MetadataMap;
use grpc_compio::routing::{CoreId, Lookup, Placement, Route, RouteKey, Router};

/// A router whose key is the request header `name`: a number as is, any
/// other value hashed ([`RouteKey::from_bytes`]). A call without the header
/// runs where it arrives.
pub fn by_header(name: &'static str) -> impl Router {
    move |_path: &str, metadata: &MetadataMap| match metadata.get(name) {
        Some(value) => match value.to_str().ok().and_then(|v| v.parse::<u64>().ok()) {
            Some(number) => Route::Key(RouteKey::from(number)),
            None => Route::Key(RouteKey::from_bytes(value.as_encoded_bytes())),
        },
        None => Route::Here,
    }
}

/// Spreads keys over `cores` cores by a hash of the key.
#[derive(Debug, Clone, Copy)]
pub struct HashPlacement {
    cores: u32,
}

impl HashPlacement {
    /// A hash over `cores` cores (at least one).
    pub fn new(cores: u32) -> Self {
        HashPlacement {
            cores: cores.max(1),
        }
    }

    /// The core that owns `key`.
    pub fn owner(&self, key: RouteKey) -> CoreId {
        // Scramble the key (nearby shard ids land far apart), then scale it
        // into 0..cores.
        let mut z = key.get();
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        let core = (u128::from(z) * u128::from(self.cores)) >> 64;
        CoreId::new(u32::try_from(core).expect("below the number of cores"))
    }
}

impl Placement for HashPlacement {
    fn lookup(&self, key: RouteKey) -> Lookup {
        Lookup::Core(self.owner(key))
    }
}

/// The owners of the keys, shared by every core: create it once, outside
/// the per-core closure, and give each core a [`TablePlacement`] over it.
#[derive(Debug)]
pub struct Table {
    owners: Mutex<HashMap<RouteKey, CoreId>>,
    /// How many keys each core owns.
    load: Mutex<Vec<usize>>,
}

impl Table {
    /// An empty table over `cores` cores (at least one).
    pub fn new(cores: u32) -> Arc<Table> {
        Arc::new(Table {
            owners: Mutex::new(HashMap::new()),
            load: Mutex::new(vec![0; cores.max(1) as usize]),
        })
    }

    /// The core that owns `key`: the one it was placed on, or, for a new
    /// key, the core with the fewest keys.
    pub fn place(&self, key: RouteKey) -> CoreId {
        let mut owners = self.owners.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(owner) = owners.get(&key) {
            return *owner;
        }
        let mut load = self.load.lock().unwrap_or_else(|e| e.into_inner());
        let (least, _) = load
            .iter()
            .enumerate()
            .min_by_key(|(_, keys)| **keys)
            .expect("at least one core");
        load[least] += 1;
        let owner = CoreId::new(u32::try_from(least).expect("fewer than 2^32 cores"));
        owners.insert(key, owner);
        owner
    }

    /// How many keys core `core` owns.
    pub fn load(&self, core: CoreId) -> usize {
        let load = self.load.lock().unwrap_or_else(|e| e.into_inner());
        load.get(core.index()).copied().unwrap_or(0)
    }
}

/// One core's view of a [`Table`]: the owners this core has seen. A lookup
/// reads only this core's copy; a miss asks the table.
#[derive(Clone)]
pub struct TablePlacement {
    table: Arc<Table>,
    seen: Rc<RefCell<HashMap<RouteKey, CoreId>>>,
}

impl TablePlacement {
    /// A view of `table`, for one core.
    pub fn new(table: &Arc<Table>) -> Self {
        TablePlacement {
            table: table.clone(),
            seen: Rc::default(),
        }
    }
}

impl Placement for TablePlacement {
    fn lookup(&self, key: RouteKey) -> Lookup {
        match self.seen.borrow().get(&key) {
            Some(owner) => Lookup::Core(*owner),
            None => Lookup::Miss,
        }
    }

    fn resolve(&self, key: RouteKey) -> Pin<Box<dyn Future<Output = Option<CoreId>>>> {
        // The table is in this process, so this doesn't wait; a table kept
        // elsewhere (a control thread, a remote service) would be awaited
        // here.
        let owner = self.table.place(key);
        self.seen.borrow_mut().insert(key, owner);
        Box::pin(async move { Some(owner) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hash_stays_in_range_and_agrees() {
        let placement = HashPlacement::new(5);
        for key in 0..1000 {
            let key = RouteKey::from(key);
            assert!(placement.owner(key).get() < 5);
            assert_eq!(placement.owner(key), HashPlacement::new(5).owner(key));
        }
    }

    #[test]
    fn table_balances_exactly() {
        let table = Table::new(4);
        for key in 0..10 {
            table.place(RouteKey::from(key));
        }
        let loads: Vec<usize> = (0..4).map(|core| table.load(CoreId::new(core))).collect();
        assert_eq!(loads, [3, 3, 2, 2]);
        // Placed once: asking again changes nothing.
        let owner = table.place(RouteKey::from(0));
        assert_eq!(table.place(RouteKey::from(0)), owner);
        assert_eq!(table.load(owner), 3);
    }

    #[test]
    fn a_view_misses_once_per_key() {
        let table = Table::new(2);
        let view = TablePlacement::new(&table);
        let key = RouteKey::from_bytes(b"tenant-a");
        assert_eq!(view.lookup(key), Lookup::Miss);
        let owner = table.place(key);
        // Resolving fills this core's copy.
        drop(view.resolve(key));
        assert_eq!(view.lookup(key), Lookup::Core(owner));
        // Another core's view has its own copy.
        assert_eq!(TablePlacement::new(&table).lookup(key), Lookup::Miss);
    }
}
