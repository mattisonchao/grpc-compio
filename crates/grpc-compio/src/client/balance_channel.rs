//! `Channel::balance_channel`: a balanced channel whose endpoints the
//! application inserts and removes.

use std::cell::RefCell;
use std::fmt;
use std::future::poll_fn;
use std::rc::Rc;
use std::task::{Poll, Waker};

use super::balance::GivenEndpoint;
use super::endpoint::Endpoint;
use super::resolver::{NameResolver, ResolvedEndpoint, ResolverUpdate};
use crate::Status;

/// A change to the endpoints of a
/// [`Channel::balance_channel`](super::Channel::balance_channel), as tonic's
/// `Change`.
#[derive(Debug, Clone)]
pub enum Change<K, V> {
    /// Adds `V` under the key `K`, replacing the endpoint the key had.
    Insert(K, V),
    /// Removes the endpoint under the key `K`, if any.
    Remove(K),
}

/// Sends [`Change`]s to the endpoints of a
/// [`Channel::balance_channel`](super::Channel::balance_channel).
///
/// Cheap to clone, and `!Send`: it belongs to the slot that made the
/// channel. Changes apply at once, so sending never waits.
pub struct BalanceSender<K> {
    shared: Rc<RefCell<Given<K>>>,
}

/// The channel is gone: the change sent is handed back.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("the balanced channel is gone")]
#[must_use]
pub struct SendError<T>(pub T);

/// The endpoints both halves share.
struct Given<K> {
    /// The endpoints, in the order inserted, each with its insert's id.
    endpoints: Vec<(K, GivenEndpoint)>,
    next_id: u64,
    /// The endpoints changed since the channel last took them.
    changed: bool,
    waker: Option<Waker>,
    /// The channel's half was dropped.
    closed: bool,
}

/// The channel's half: a resolver that gives the current endpoints after
/// each change.
pub(crate) struct GivenResolver<K> {
    shared: Rc<RefCell<Given<K>>>,
}

/// The two halves of a new `balance_channel`, with no endpoints yet.
pub(crate) fn pair<K: PartialEq + 'static>() -> (BalanceSender<K>, GivenResolver<K>) {
    let shared = Rc::new(RefCell::new(Given {
        endpoints: Vec::new(),
        next_id: 0,
        changed: false,
        waker: None,
        closed: false,
    }));
    (
        BalanceSender {
            shared: shared.clone(),
        },
        GivenResolver { shared },
    )
}

impl<K: PartialEq> BalanceSender<K> {
    /// Applies `change` to the channel's endpoints, as tonic's
    /// `Sender::send`. Never waits; fails only when the channel is gone.
    // The change comes back by value on failure, as from tonic's sender.
    #[allow(clippy::result_large_err)]
    pub async fn send(
        &self,
        change: Change<K, Endpoint>,
    ) -> Result<(), SendError<Change<K, Endpoint>>> {
        self.try_send(change)
    }

    /// Applies `change` to the channel's endpoints. Fails only when the
    /// channel is gone.
    #[allow(clippy::result_large_err)]
    pub fn try_send(
        &self,
        change: Change<K, Endpoint>,
    ) -> Result<(), SendError<Change<K, Endpoint>>> {
        let waker = {
            let mut given = self.shared.borrow_mut();
            if given.closed {
                return Err(SendError(change));
            }
            match change {
                Change::Insert(key, endpoint) => {
                    let id = given.next_id;
                    given.next_id += 1;
                    let entry = GivenEndpoint::new(id, endpoint);
                    match given.endpoints.iter_mut().find(|(k, _)| *k == key) {
                        Some((_, old)) => *old = entry,
                        None => given.endpoints.push((key, entry)),
                    }
                }
                Change::Remove(key) => given.endpoints.retain(|(k, _)| *k != key),
            }
            given.changed = true;
            given.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
        Ok(())
    }

    /// Whether the channel is gone, so that sending fails.
    pub fn is_closed(&self) -> bool {
        self.shared.borrow().closed
    }
}

impl<K> Clone for BalanceSender<K> {
    fn clone(&self) -> Self {
        BalanceSender {
            shared: self.shared.clone(),
        }
    }
}

impl<K> fmt::Debug for BalanceSender<K> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let given = self.shared.borrow();
        f.debug_struct("BalanceSender")
            .field("endpoints", &given.endpoints.len())
            .field("closed", &given.closed)
            .finish()
    }
}

impl<K: 'static> NameResolver for GivenResolver<K> {
    async fn next(&mut self) -> Result<ResolverUpdate, Status> {
        // Cancel safe: a change stays marked until taken here.
        poll_fn(|cx| {
            let mut given = self.shared.borrow_mut();
            if !given.changed {
                given.waker = Some(cx.waker().clone());
                return Poll::Pending;
            }
            given.changed = false;
            let endpoints = given
                .endpoints
                .iter()
                .map(|(_, entry)| ResolvedEndpoint::new([]).with_attribute(entry.clone()));
            Poll::Ready(Ok(ResolverUpdate::new(endpoints)))
        })
        .await
    }
}

impl<K> Drop for GivenResolver<K> {
    fn drop(&mut self) {
        self.shared.borrow_mut().closed = true;
    }
}
