//! Placement: which core owns a key.

use std::future::Future;
use std::pin::Pin;

use super::cores::CoreId;
use super::route::RouteKey;

/// Which core owns a key, as one core sees it.
///
/// Each core of a server has its own clone, built in (or cloned into) the
/// per-core closure, so a placement needs neither `Send` nor locks on the
/// request path: [`lookup`](Self::lookup) reads this core's own copy of the
/// table, every call, without waiting. Only when the copy has no answer
/// ([`Lookup::Miss`]) does the server await [`resolve`](Self::resolve),
/// which may ask whoever keeps the real table, or place the key now.
///
/// The owner core looks the key up again when the call arrives. If its view
/// disagrees (the key moved, or a view was stale), it sends the call back to
/// the core that accepted it, which asks again; a call handed on too often
/// fails with `Unavailable`. A wrong answer costs a hop, never a wrong core.
///
/// grpc-compio ships no placement: a hash of the key over the cores suits
/// many short-lived keys, a table suits a bounded set of long-lived ones
/// (shards, tenants). The core-routing guide has both as examples.
pub trait Placement: Clone + 'static {
    /// The core that owns `key`, as far as this core's copy knows. Runs on
    /// every routed call, so it must not wait.
    fn lookup(&self, key: RouteKey) -> Lookup;

    /// The core that owns `key`, after [`lookup`](Self::lookup) missed:
    /// ask the table's owner, or place the key now. `None` runs the call on
    /// the core it is on. The default answers `None` at once, for
    /// placements that never miss.
    ///
    /// A placement that resolves should remember the answer in its copy,
    /// so later calls for the key find it with `lookup`.
    fn resolve(&self, key: RouteKey) -> Pin<Box<dyn Future<Output = Option<CoreId>>>> {
        let _ = key;
        Box::pin(async { None })
    }
}

/// What a [`Placement`] knows of a key, without waiting.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Lookup {
    /// The named core owns the key.
    Core(CoreId),
    /// No core owns the key: the call runs where it is.
    Here,
    /// This core's copy doesn't know: the server awaits
    /// [`Placement::resolve`].
    Miss,
}
