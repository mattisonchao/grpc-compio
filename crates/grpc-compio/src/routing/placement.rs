//! Placement: which slot owns a key.

use std::future::Future;
use std::pin::Pin;

use super::route::RouteKey;
use super::slots::SlotId;

/// Which slot owns a key, as one slot sees it.
///
/// Each slot of a server has its own clone, built in (or cloned into) the
/// per-slot closure, so a placement needs neither `Send` nor locks on the
/// request path: [`lookup`](Self::lookup) reads this slot's own copy of the
/// table, every call, without waiting. Only when the copy has no answer
/// ([`Lookup::Miss`]) does the server await [`resolve`](Self::resolve),
/// which may ask whoever keeps the real table, or place the key now.
///
/// The owner slot looks the key up again when the call arrives. If its view
/// disagrees (the key moved, or a view was stale), it sends the call back to
/// the slot that accepted it, which asks again; a call handed on too often
/// fails with `Unavailable`. A wrong answer costs a hop, never a wrong slot.
///
/// grpc-compio ships no placement: a hash of the key over the slots suits
/// many short-lived keys, a table suits a bounded set of long-lived ones
/// (shards, tenants). The slot-routing guide has both as examples.
pub trait Placement: Clone + 'static {
    /// The slot that owns `key`, as far as this slot's copy knows. Runs on
    /// every routed call, so it must not wait.
    fn lookup(&self, key: RouteKey) -> Lookup;

    /// The slot that owns `key`, after [`lookup`](Self::lookup) missed:
    /// ask the table's owner, or place the key now. `None` runs the call on
    /// the slot it is on. The default answers `None` at once, for
    /// placements that never miss.
    ///
    /// A placement that resolves should remember the answer in its copy,
    /// so later calls for the key find it with `lookup`.
    fn resolve(&self, key: RouteKey) -> Pin<Box<dyn Future<Output = Option<SlotId>>>> {
        let _ = key;
        Box::pin(async { None })
    }
}

/// What a [`Placement`] knows of a key, without waiting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Lookup {
    /// The named slot owns the key.
    Slot(SlotId),
    /// No slot owns the key: the call runs where it is.
    Here,
    /// This slot's copy doesn't know: the server awaits
    /// [`Placement::resolve`].
    Miss,
}
