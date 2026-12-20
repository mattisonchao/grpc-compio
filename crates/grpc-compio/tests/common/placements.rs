//! Placements and routers for the core-routing tests: grpc-compio ships
//! none, so the tests bring their own (as applications do).

use std::cell::RefCell;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use grpc_compio::metadata::MetadataMap;
use grpc_compio::routing::{CoreId, Lookup, Placement, Route, RouteKey};
use grpc_compio::rt;

/// The `shard-id` header is the key; a call without one has none, and a
/// `shard-id` that isn't a number is rejected.
pub fn shard_router(_path: &str, metadata: &MetadataMap) -> Route {
    let Some(value) = metadata.get("shard-id") else {
        return Route::Here;
    };
    match value.to_str().ok().and_then(|v| v.parse::<u64>().ok()) {
        Some(shard) => Route::Key(RouteKey::from(shard)),
        None => Route::Reject(grpc_compio::Status::invalid_argument("bad shard-id")),
    }
}

/// Spreads keys over `cores` cores by a hash of the key: every core
/// computes the same owner, and never misses.
#[derive(Debug, Clone, Copy)]
pub struct HashPlacement {
    cores: u32,
}

impl HashPlacement {
    pub fn new(cores: u32) -> Self {
        assert!(cores > 0);
        HashPlacement { cores }
    }

    /// The core that owns `key`.
    pub fn owner(&self, key: u64) -> CoreId {
        // The splitmix64 finalizer, then a multiply-shift into 0..cores.
        let mut z = key;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        CoreId::new(((u128::from(z) * u128::from(self.cores)) >> 64) as u32)
    }

    /// A key this placement puts on `core`.
    pub fn key_on(&self, core: u32) -> u64 {
        (0..).find(|&k| self.owner(k).get() == core).unwrap()
    }
}

impl Placement for HashPlacement {
    fn lookup(&self, key: RouteKey) -> Lookup {
        Lookup::Core(self.owner(key.get()))
    }
}

/// The table every core's [`TablePlacement`] resolves misses against: it
/// places each new key on the core with the fewest keys, and counts the
/// resolves each core made per key.
#[derive(Debug, Default)]
pub struct Table {
    cores: u32,
    owners: Mutex<HashMap<RouteKey, CoreId>>,
    resolves: Mutex<HashMap<(CoreId, RouteKey), u32>>,
}

impl Table {
    pub fn new(cores: u32) -> Arc<Table> {
        Arc::new(Table {
            cores,
            ..Table::default()
        })
    }

    /// The core that owns `key`, placing it on the least loaded core if it
    /// has no owner yet.
    pub fn place(&self, key: RouteKey) -> CoreId {
        let mut owners = self.owners.lock().unwrap();
        if let Some(core) = owners.get(&key) {
            return *core;
        }
        let mut load = vec![0usize; self.cores as usize];
        for core in owners.values() {
            load[core.index()] += 1;
        }
        let least = (0..self.cores)
            .min_by_key(|&core| load[core as usize])
            .unwrap();
        owners.insert(key, CoreId::new(least));
        CoreId::new(least)
    }

    /// How often core `core` resolved `key`.
    pub fn resolves(&self, core: u32, key: u64) -> u32 {
        let resolves = self.resolves.lock().unwrap();
        resolves
            .get(&(CoreId::new(core), RouteKey::from(key)))
            .copied()
            .unwrap_or(0)
    }

    /// Every resolve any core made.
    pub fn total_resolves(&self) -> u32 {
        self.resolves.lock().unwrap().values().sum()
    }
}

/// The calls waiting for a resolve another call on the core started.
type Waiters = Vec<Rc<RefCell<Option<CoreId>>>>;

/// A least-loaded table placement: each core keeps its own copy of the
/// owners it has seen; a key it hasn't seen misses, and resolving asks the
/// shared [`Table`] (after a short wait, as a remote lookup would) and
/// keeps the answer. Concurrent misses for one key on one core share one
/// resolve.
#[derive(Clone)]
pub struct TablePlacement {
    me: CoreId,
    table: Arc<Table>,
    known: Rc<RefCell<HashMap<RouteKey, CoreId>>>,
    /// The resolves in flight on this core, and who waits for each.
    pending: Rc<RefCell<HashMap<RouteKey, Waiters>>>,
}

impl TablePlacement {
    pub fn new(table: &Arc<Table>, me: CoreId) -> Self {
        TablePlacement {
            me,
            table: table.clone(),
            known: Rc::default(),
            pending: Rc::default(),
        }
    }
}

impl Placement for TablePlacement {
    fn lookup(&self, key: RouteKey) -> Lookup {
        match self.known.borrow().get(&key) {
            Some(core) => Lookup::Core(*core),
            None => Lookup::Miss,
        }
    }

    fn resolve(&self, key: RouteKey) -> Pin<Box<dyn Future<Output = Option<CoreId>>>> {
        let this = self.clone();
        Box::pin(async move {
            // A resolve for this key may have finished between this call's
            // miss and now: use its answer instead of asking again.
            if let Some(owner) = this.known.borrow().get(&key).copied() {
                return Some(owner);
            }
            let slot = Rc::new(RefCell::new(None));
            let first = {
                let mut pending = this.pending.borrow_mut();
                let waiters = pending.entry(key).or_default();
                waiters.push(slot.clone());
                waiters.len() == 1
            };
            if first {
                rt::sleep(Duration::from_millis(5)).await;
                *this
                    .table
                    .resolves
                    .lock()
                    .unwrap()
                    .entry((this.me, key))
                    .or_default() += 1;
                let owner = this.table.place(key);
                this.known.borrow_mut().insert(key, owner);
                for waiter in this.pending.borrow_mut().remove(&key).unwrap_or_default() {
                    *waiter.borrow_mut() = Some(owner);
                }
                return Some(owner);
            }
            // Another call on this core is resolving the key: wait for it.
            loop {
                if let Some(owner) = *slot.borrow() {
                    return Some(owner);
                }
                rt::sleep(Duration::from_millis(1)).await;
            }
        })
    }
}
