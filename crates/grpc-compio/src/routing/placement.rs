//! Placement: which slot owns a key.

use std::future::Future;
use std::pin::Pin;

use super::remote::RemoteTarget;
use super::route::{RouteKey, RouteRequest};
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
///
/// # Moving a key between slots
///
/// Moving needs no API of its own. A placement with a copy per slot does
/// it in three steps, each one carried to every slot over the
/// application's own channel between slots (for example a queue per slot
/// that the slot drains on its own runtime):
///
/// 1. **Fence:** every slot's copy answers [`Lookup::Miss`] for the key.
///    Its new calls wait in [`resolve`](Self::resolve), with their
///    deadlines still running (`DeadlineExceeded` if the move takes too
///    long); calls for other keys go on.
/// 2. **Move the state:** the old owner takes the key's state out and
///    sends it, as a `Send` value, to the new owner.
/// 3. **Flip:** every slot's copy names the new owner, and the waiting
///    resolves return it: the held calls are handed there.
///
/// A copy that is a step behind costs a call one hop, never a wrong slot:
/// the slot it names looks again and hands the call on, and the response's
/// `compio-owner-slot` header teaches a
/// [`SlotAwareChannel`](crate::client::SlotAwareChannel) the new owner.
/// Streams that held the old state should end (for example with
/// `Unavailable`), so their clients call again and reach the new owner.
/// The slot-routing guide has the steps in short.
pub trait Placement: Clone + 'static {
    /// The slot that owns `key`, as far as this slot's copy knows. Runs on
    /// every routed call, so it must not wait.
    fn lookup(&self, key: RouteKey) -> Lookup;

    /// The slot that owns `key`, after [`lookup`](Self::lookup) missed:
    /// ask the table's owner, or place the key now. `None` runs the call on
    /// the slot it is on. The default answers `None` at once, for
    /// placements that never miss.
    ///
    /// `req` is the call, as the [`Router`](super::Router) saw it: a call
    /// that may create the key can have it placed, where one that only reads
    /// it gets `None`. The future can't borrow it, so copy what it needs
    /// first. When a slot that no longer owns the key gives the call back,
    /// the accepting slot resolves it again with the same `req`.
    ///
    /// A placement that resolves should remember the answer in its copy,
    /// so later calls for the key find it with `lookup`.
    fn resolve(
        &self,
        key: RouteKey,
        req: &RouteRequest<'_>,
    ) -> Pin<Box<dyn Future<Output = Option<SlotId>>>> {
        let _ = (key, req);
        Box::pin(async { None })
    }
}

/// What a [`Placement`] knows of a key, without waiting.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Lookup {
    /// The named slot owns the key.
    Slot(SlotId),
    /// No slot owns the key: the call runs where it is.
    Here,
    /// This slot's copy doesn't know: the server awaits
    /// [`Placement::resolve`].
    Miss,
    /// Another server owns the key. The call doesn't run here: its
    /// handler never runs, none of its body is read (beyond the first
    /// message a router asked for), and the client gets `UNAVAILABLE` with
    /// trailers naming the target ([`RemoteTarget::from_status`] reads
    /// them back). A call that never ran is safe to resend there, whatever
    /// the method.
    ///
    /// A slot that was handed a call, or that a call reached across a
    /// bridge, answers the same when its own lookup names another server.
    /// A server with `Server::remote_calls` may forward the call to the
    /// target instead, and relay its answer.
    Remote(RemoteTarget),
}

#[cfg(test)]
mod tests;
