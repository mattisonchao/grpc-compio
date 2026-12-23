//! A resolver the test feeds by hand, on the public `Resolver` trait (the
//! crate's own `ManualResolver` needs the `test-util` feature).

use std::cell::RefCell;
use std::fmt;
use std::future::poll_fn;
use std::net::SocketAddr;
use std::rc::Rc;
use std::task::{Poll, Waker};

use grpc_compio::client::resolver::Resolver;

/// Clones share one resolver: give one to the channel, push with another.
/// Only the latest push is kept until the channel takes it.
#[derive(Clone, Default)]
pub struct ManualResolver {
    shared: Rc<RefCell<State>>,
}

#[derive(Default)]
struct State {
    pending: Option<Result<Vec<SocketAddr>, String>>,
    waker: Option<Waker>,
    resolve_now: usize,
}

impl ManualResolver {
    pub fn new() -> Self {
        Self::default()
    }

    /// Hands the channel a new address list.
    pub fn update(&self, addresses: impl IntoIterator<Item = SocketAddr>) {
        self.push(Ok(addresses.into_iter().collect()));
    }

    /// Reports a resolution error.
    pub fn fail(&self, error: impl Into<String>) {
        self.push(Err(error.into()));
    }

    /// How many times the channel asked to resolve again.
    pub fn resolve_now_count(&self) -> usize {
        self.shared.borrow().resolve_now
    }

    fn push(&self, result: Result<Vec<SocketAddr>, String>) {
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
