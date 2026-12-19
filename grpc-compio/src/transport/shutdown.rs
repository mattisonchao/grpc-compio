// Copyright 2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// Adapted from Oxia crates/oxia-common/src/rpc/grpc_server/listener.rs
// (`Closing` and `Waiter`, at f07ffb00) for grpc-compio.

//! A per-core shutdown signal that every connection of a server waits on,
//! and that knows when they have all ended.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

#[derive(Debug, Default)]
pub(crate) struct Closing(RefCell<Waiters>);

#[derive(Debug, Default)]
struct Waiters {
    closed: bool,
    tasks: BTreeMap<u64, Option<Waker>>,
    next: u64,
    closer: Option<Waker>,
}

impl Closing {
    /// A waiter for one task; the server has ended once every waiter is
    /// dropped.
    pub(crate) fn waiter(closing: &Rc<Closing>) -> Waiter {
        let mut waiters = closing.0.borrow_mut();
        let id = waiters.next;
        waiters.next += 1;
        waiters.tasks.insert(id, None);
        Waiter {
            closing: Rc::clone(closing),
            id,
        }
    }

    /// Starts the shutdown: every waiter's `closed` completes.
    pub(crate) fn close(&self) {
        let mut waiters = self.0.borrow_mut();
        waiters.closed = true;
        for waker in waiters.tasks.values_mut().filter_map(Option::take) {
            waker.wake();
        }
    }

    /// Completes once every waiter has been dropped.
    pub(crate) async fn ended(&self) {
        poll_fn(|cx| {
            let mut waiters = self.0.borrow_mut();
            if waiters.tasks.is_empty() {
                return Poll::Ready(());
            }
            waiters.closer = Some(cx.waker().clone());
            Poll::Pending
        })
        .await;
    }
}

/// One task's view of the shutdown.
#[derive(Debug)]
pub(crate) struct Waiter {
    closing: Rc<Closing>,
    id: u64,
}

impl Waiter {
    /// Runs `future` unless the shutdown starts first.
    pub(crate) async fn unless_closed<F: Future>(&self, future: F) -> Option<F::Output> {
        let mut future = pin!(future);
        poll_fn(|cx| match self.poll_closed(cx) {
            Poll::Ready(()) => Poll::Ready(None),
            Poll::Pending => future.as_mut().poll(cx).map(Some),
        })
        .await
    }

    pub(crate) fn poll_closed(&self, cx: &mut Context<'_>) -> Poll<()> {
        let mut waiters = self.closing.0.borrow_mut();
        if waiters.closed {
            return Poll::Ready(());
        }
        if let Some(slot) = waiters.tasks.get_mut(&self.id) {
            *slot = Some(cx.waker().clone());
        }
        Poll::Pending
    }
}

impl Drop for Waiter {
    fn drop(&mut self) {
        let mut waiters = self.closing.0.borrow_mut();
        waiters.tasks.remove(&self.id);
        if waiters.tasks.is_empty()
            && let Some(closer) = waiters.closer.take()
        {
            closer.wake();
        }
    }
}
