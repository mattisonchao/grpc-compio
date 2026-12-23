use std::cell::RefCell;
use std::future::poll_fn;
use std::task::{Poll, Waker};

use super::*;

/// A resolver fed by hand, for tests (the `test-util` feature): a test pushes address lists
/// and errors, and the channel reacts as it would to any resolver.
///
/// Clones share one resolver: give one clone to
/// [`Channel::balance_with`](super::super::Channel::balance_with) and keep another
/// to push with. Only the latest push is kept until the channel takes it,
/// as each resolver result replaces the one before. It belongs to the slot
/// that made it.
///
/// ```
/// # use grpc_compio::client::{Channel, Endpoint};
/// # use grpc_compio::client::lb::Policy;
/// # use grpc_compio::client::resolver::ManualResolver;
/// let resolver = ManualResolver::new();
/// let channel = Channel::balance_with(
///     Endpoint::from_static("http://my-service:50051"),
///     resolver.clone(),
///     Policy::RoundRobin,
/// );
/// resolver.update(["10.0.0.1:50051".parse().unwrap()]);
/// // Later: the name can't be resolved any more.
/// resolver.fail("no such host");
/// ```
#[derive(Clone, Default)]
pub struct ManualResolver {
    pub(super) shared: Rc<RefCell<ManualState>>,
}

#[derive(Default)]
pub(super) struct ManualState {
    /// The latest push the channel hasn't taken yet.
    pub(super) pending: Option<Result<Vec<SocketAddr>, String>>,
    pub(super) waker: Option<Waker>,
    /// How many times the channel asked to resolve again.
    pub(super) resolve_now: usize,
}

impl ManualResolver {
    /// A resolver with nothing to say yet: calls on its channel wait for
    /// the first [`update`](Self::update), or fail at their deadline.
    pub fn new() -> Self {
        Self::default()
    }

    /// Hands the channel a new address list. An empty list fails calls with
    /// `Unavailable`, as from a resolver that found nothing.
    pub fn update(&self, addresses: impl IntoIterator<Item = SocketAddr>) {
        self.push(Ok(addresses.into_iter().collect()));
    }

    /// Reports a resolution error. A channel with no addresses yet fails
    /// calls with `Unavailable` and this message; one with addresses keeps
    /// using them.
    pub fn fail(&self, error: impl Into<String>) {
        self.push(Err(error.into()));
    }

    /// How many times the channel has asked to resolve again (after a
    /// connection failed or was lost).
    pub fn resolve_now_count(&self) -> usize {
        self.shared.borrow().resolve_now
    }

    pub(super) fn push(&self, result: Result<Vec<SocketAddr>, String>) {
        let waker = {
            let mut state = self.shared.borrow_mut();
            state.pending = Some(result);
            state.waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }
}

impl fmt::Debug for ManualResolver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let state = self.shared.borrow();
        f.debug_struct("ManualResolver")
            .field("pending", &state.pending)
            .field("resolve_now", &state.resolve_now)
            .finish()
    }
}

impl Resolver for ManualResolver {
    async fn next(&mut self) -> Result<Vec<SocketAddr>, std::io::Error> {
        // Cancel safe: a push stays in the shared state until taken here.
        poll_fn(|cx| {
            let mut state = self.shared.borrow_mut();
            match state.pending.take() {
                Some(result) => Poll::Ready(result.map_err(std::io::Error::other)),
                None => {
                    state.waker = Some(cx.waker().clone());
                    Poll::Pending
                }
            }
        })
        .await
    }

    fn resolve_now(&mut self) {
        self.shared.borrow_mut().resolve_now += 1;
    }
}

#[cfg(test)]
mod tests;
