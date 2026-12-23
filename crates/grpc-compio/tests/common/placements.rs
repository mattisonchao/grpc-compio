//! Placements and routers for the slot-routing tests: grpc-compio ships
//! none, so the tests bring their own (as applications do).

use std::cell::RefCell;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use grpc_compio::routing::{
    KeyRange, Lookup, Placement, RemoteTarget, Route, RouteKey, RouteRequest, SlotId,
};
use grpc_compio::rt;

/// The `shard-id` header is the key; a call without one has none, and a
/// `shard-id` that isn't a number is rejected.
pub fn shard_router(req: &RouteRequest<'_>) -> Route {
    let metadata = req.metadata();
    let Some(value) = metadata.get("shard-id") else {
        return Route::Here;
    };
    match value.to_str().ok().and_then(|v| v.parse::<u64>().ok()) {
        Some(shard) => Route::Key(RouteKey::from(shard)),
        None => Route::Reject(grpc_compio::Status::invalid_argument("bad shard-id")),
    }
}

/// Spreads keys over `slots` slots by a hash of the key: every slot
/// computes the same owner, and never misses.
#[derive(Debug, Clone, Copy)]
pub struct HashPlacement {
    slots: u32,
}

impl HashPlacement {
    pub fn new(slots: u32) -> Self {
        assert!(slots > 0);
        HashPlacement { slots }
    }

    /// The slot that owns `key`.
    pub fn owner(&self, key: u64) -> SlotId {
        // The splitmix64 finalizer, then a multiply-shift into 0..slots.
        let mut z = key;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^= z >> 31;
        SlotId::new(((u128::from(z) * u128::from(self.slots)) >> 64) as u32)
    }

    /// A key this placement puts on `slot`.
    pub fn key_on(&self, slot: u32) -> u64 {
        (0..).find(|&k| self.owner(k).get() == slot).unwrap()
    }
}

impl Placement for HashPlacement {
    fn lookup(&self, key: RouteKey) -> Lookup {
        Lookup::Slot(self.owner(key.get()))
    }
}

/// Sends the keys in `target`'s range to that other server, and spreads
/// the rest over this server's slots by hash.
#[derive(Debug, Clone)]
pub struct RemotePlacement {
    local: HashPlacement,
    target: RemoteTarget,
}

impl RemotePlacement {
    /// `slots` local slots; the keys in `range` live at `addr`, on its
    /// slot `slot`.
    pub fn new(slots: u32, addr: &str, slot: u32, range: KeyRange) -> Self {
        let target = RemoteTarget::new(addr.parse().expect("host:port"))
            .with_slot(SlotId::new(slot))
            .with_range(range);
        RemotePlacement {
            local: HashPlacement::new(slots),
            target,
        }
    }

    /// Where the keys in its range go.
    pub fn target(&self) -> &RemoteTarget {
        &self.target
    }
}

impl Placement for RemotePlacement {
    fn lookup(&self, key: RouteKey) -> Lookup {
        let remote = self.target.range().is_some_and(|range| range.contains(key));
        if remote {
            Lookup::Remote(self.target.clone())
        } else {
            self.local.lookup(key)
        }
    }
}

/// The table every slot's [`TablePlacement`] resolves misses against: it
/// places each new key on the slot with the fewest keys, and counts the
/// resolves each slot made per key.
#[derive(Debug, Default)]
pub struct Table {
    slots: u32,
    owners: Mutex<HashMap<RouteKey, SlotId>>,
    resolves: Mutex<HashMap<(SlotId, RouteKey), u32>>,
}

impl Table {
    pub fn new(slots: u32) -> Arc<Table> {
        Arc::new(Table {
            slots,
            ..Table::default()
        })
    }

    /// The slot that owns `key`, placing it on the least loaded slot if it
    /// has no owner yet.
    pub fn place(&self, key: RouteKey) -> SlotId {
        let mut owners = self.owners.lock().unwrap();
        if let Some(slot) = owners.get(&key) {
            return *slot;
        }
        let mut load = vec![0usize; self.slots as usize];
        for slot in owners.values() {
            load[slot.index()] += 1;
        }
        let least = (0..self.slots)
            .min_by_key(|&slot| load[slot as usize])
            .unwrap();
        owners.insert(key, SlotId::new(least));
        SlotId::new(least)
    }

    /// How often slot `slot` resolved `key`.
    pub fn resolves(&self, slot: u32, key: u64) -> u32 {
        let resolves = self.resolves.lock().unwrap();
        resolves
            .get(&(SlotId::new(slot), RouteKey::from(key)))
            .copied()
            .unwrap_or(0)
    }

    /// Every resolve any slot made.
    pub fn total_resolves(&self) -> u32 {
        self.resolves.lock().unwrap().values().sum()
    }
}

/// The calls waiting for a resolve another call on the slot started.
type Waiters = Vec<Rc<RefCell<Option<SlotId>>>>;

/// A least-loaded table placement: each slot keeps its own copy of the
/// owners it has seen; a key it hasn't seen misses, and resolving asks the
/// shared [`Table`] (after a short wait, as a remote lookup would) and
/// keeps the answer. Concurrent misses for one key on one slot share one
/// resolve.
#[derive(Clone)]
pub struct TablePlacement {
    me: SlotId,
    table: Arc<Table>,
    known: Rc<RefCell<HashMap<RouteKey, SlotId>>>,
    /// The resolves in flight on this slot, and who waits for each.
    pending: Rc<RefCell<HashMap<RouteKey, Waiters>>>,
}

impl TablePlacement {
    pub fn new(table: &Arc<Table>, me: SlotId) -> Self {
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
            Some(slot) => Lookup::Slot(*slot),
            None => Lookup::Miss,
        }
    }

    fn resolve(
        &self,
        key: RouteKey,
        _req: &RouteRequest<'_>,
    ) -> Pin<Box<dyn Future<Output = Option<SlotId>>>> {
        let this = self.clone();
        Box::pin(async move {
            // A resolve for this key may have finished between this call's
            // miss and now: use its answer instead of asking again.
            if let Some(owner) = this.known.borrow().get(&key).copied() {
                return Some(owner);
            }
            let owner_cell = Rc::new(RefCell::new(None));
            let first = {
                let mut pending = this.pending.borrow_mut();
                let waiters = pending.entry(key).or_default();
                waiters.push(owner_cell.clone());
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
            // Another call on this slot is resolving the key: wait for it.
            loop {
                if let Some(owner) = *owner_cell.borrow() {
                    return Some(owner);
                }
                rt::sleep(Duration::from_millis(1)).await;
            }
        })
    }
}
