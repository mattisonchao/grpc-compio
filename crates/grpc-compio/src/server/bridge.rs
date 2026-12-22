//! A bridge between two servers in one process: calls one server's router
//! sends to [`Route::Bridge`](crate::routing::Route::Bridge) cross, unread,
//! to the server at the other end.
//!
//! A bridge has two ends. An end is one group of slots on one lane (its
//! listening port): every per-slot server of one port is the same end. A
//! server attaches its slot to its end when it starts serving and detaches
//! it when it stops; a call crossing the bridge goes to one of the slots
//! attached at the far end, whose server routes it as its own.

use std::fmt;
use std::sync::{Arc, Mutex, MutexGuard};
use std::task::{Poll, Waker};
use std::time::Duration;

use crate::routing::{Lane, SlotGroup, SlotId};
use crate::transport::Error;

/// How long a call sent across a bridge waits, at most, for the far end's
/// first server to start; the call's deadline, or the server's shutdown,
/// may end the wait sooner.
pub(crate) const ATTACH_WAIT: Duration = Duration::from_secs(1);

/// A link between two servers in one process, so that calls one server's
/// router sends to [`Route::Bridge`](crate::routing::Route::Bridge) run on
/// the other, with no network hop.
///
/// Make one, and give a clone to each server with
/// [`Server::bridge`](crate::server::Server::bridge): every per-slot
/// server of one port (all of them one end), and the server at the other
/// end. A bridge has exactly two ends.
///
/// It is meant for moving clients: clients that still send a service's
/// calls to the port that served it before keep working while they move to
/// its new port.
///
/// Servers that `PerSlot` runs are ready for it. If you run the far end on
/// a runtime you build yourself, give it room for many wakes from other
/// threads, `RuntimeBuilder::sync_queue_size(65_536)`, as for any
/// [`Slot`](crate::routing::Slot) you run yourself.
///
/// ```
/// use grpc_compio::server::ServerBridge;
///
/// let link = ServerBridge::new().label("data-to-control");
/// // Server::builder().listen(data_addr).route_by(..).bridge(&link) on each data slot,
/// // Server::builder().listen(control_addr).bridge(&link) on the control slot.
/// # drop(link);
/// ```
#[derive(Clone, Default)]
pub struct ServerBridge {
    inner: Arc<Inner>,
    /// For logs and error messages only: plain data, copied with the handle.
    label: Option<Arc<str>>,
}

#[derive(Default)]
struct Inner {
    // The ends are written as servers start and stop, and read once per
    // call that crosses (never per message): servers on different slots
    // (threads) share them, so a lock is fine.
    #[allow(clippy::disallowed_types)]
    ends: Mutex<Ends>,
}

#[derive(Default)]
struct Ends {
    ends: Vec<End>,
    /// Calls waiting for the far end's first server.
    waiting: Vec<Waker>,
}

/// One end: a group's slots serving on one lane.
struct End {
    group: SlotGroup,
    lane: Lane,
    /// The slots serving now, once per server.
    slots: Vec<SlotId>,
}

impl End {
    fn is(&self, (group, lane): EndId) -> bool {
        self.group.id() == group && self.lane == lane
    }
}

/// An end, by its group's id and its lane.
pub(crate) type EndId = (usize, Lane);

/// The far end, as a call about to cross sees it.
pub(crate) enum Peer {
    /// Its server on `slot` takes the call.
    Ready {
        group: SlotGroup,
        slot: SlotId,
        lane: Lane,
    },
    /// No server has served at the far end yet.
    NotYet,
    /// The far end's servers have all stopped.
    Gone,
}

impl ServerBridge {
    /// A bridge without ends.
    pub fn new() -> Self {
        ServerBridge::default()
    }

    /// Names the bridge in the log lines and error messages about it. It is
    /// for people reading those only: nothing looks a bridge up by its label,
    /// and a call that crossed doesn't carry it. Set it before giving the
    /// bridge to servers: each clone keeps the label it was made with.
    pub fn label(mut self, label: impl Into<String>) -> Self {
        self.label = Some(Arc::from(label.into()));
        self
    }

    /// Identifies the bridge among those alive.
    pub(crate) fn id(&self) -> usize {
        Arc::as_ptr(&self.inner) as usize
    }

    /// The bridge as log lines and error messages name it: `bridge (label)`,
    /// or `bridge` without a label.
    pub(crate) fn name(&self) -> String {
        match &self.label {
            Some(label) => format!("bridge ({label})"),
            None => "bridge".to_owned(),
        }
    }

    /// Attaches `slot` of `group`, serving on `lane`, to its end, until the
    /// returned value is dropped. Fails if the bridge has two other ends.
    pub(crate) fn attach(
        &self,
        group: &SlotGroup,
        lane: Lane,
        slot: SlotId,
    ) -> Result<Attached, Error> {
        let id = (group.id(), lane);
        let mut ends = lock(&self.inner.ends);
        let known = ends.ends.iter().position(|end| end.is(id));
        match known {
            Some(at) => ends.ends[at].slots.push(slot),
            None if ends.ends.len() >= 2 => {
                return Err(Error::Config(format!(
                    "this {} has two ends already; a bridge joins two servers (or two \
                     ports' per-slot servers), and this server on {lane} would be a third",
                    self.name()
                )));
            }
            None => ends.ends.push(End {
                group: group.clone(),
                lane,
                slots: vec![slot],
            }),
        }
        // A call waiting for this end may cross now.
        for waker in ends.waiting.drain(..) {
            waker.wake();
        }
        Ok(Attached {
            bridge: self.clone(),
            id,
            slot,
        })
    }

    /// The end across from `me`: one of its serving slots, chosen by
    /// `spread`.
    pub(crate) fn peer(&self, me: EndId, spread: usize) -> Peer {
        let ends = lock(&self.inner.ends);
        let Some(end) = ends.ends.iter().find(|end| !end.is(me)) else {
            return Peer::NotYet;
        };
        if end.slots.is_empty() {
            return Peer::Gone;
        }
        Peer::Ready {
            group: end.group.clone(),
            slot: end.slots[spread % end.slots.len()],
            lane: end.lane,
        }
    }

    /// Ready once the end across from `me` has had a server.
    pub(crate) async fn attached(&self, me: EndId) {
        std::future::poll_fn(|cx| {
            let mut ends = lock(&self.inner.ends);
            if ends.ends.iter().any(|end| !end.is(me)) {
                return Poll::Ready(());
            }
            ends.waiting.push(cx.waker().clone());
            Poll::Pending
        })
        .await;
    }
}

impl fmt::Debug for ServerBridge {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let ends = lock(&self.inner.ends);
        f.debug_struct("ServerBridge")
            .field("label", &self.label)
            .field("ends", &ends.ends.len())
            .finish()
    }
}

/// A slot attached to its end of a bridge, until dropped.
pub(crate) struct Attached {
    bridge: ServerBridge,
    id: EndId,
    slot: SlotId,
}

impl Drop for Attached {
    fn drop(&mut self) {
        let mut ends = lock(&self.bridge.inner.ends);
        if let Some(end) = ends.ends.iter_mut().find(|end| end.is(self.id))
            && let Some(at) = end.slots.iter().position(|&slot| slot == self.slot)
        {
            end.slots.swap_remove(at);
        } // coverage: unreachable (a slot attached is on its end until it detaches)
    }
}

/// Locks `mutex`; nothing panics while it is held, so a poisoned lock
/// holds a consistent value.
#[allow(clippy::disallowed_types)]
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(|e| e.into_inner())
}

#[cfg(test)]
mod tests;
