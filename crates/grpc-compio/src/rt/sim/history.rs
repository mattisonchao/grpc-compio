//! Histories of RPCs for linearizability checks: each call is an operation
//! of compio-sim's [`History`], invoked when the call starts and completed
//! with what it returned, so that compio-sim's checker can tell whether the
//! service behaved as one copy of the object would.
//!
//! A call that fails is an operation whose outcome is unknown: it may have
//! taken effect on the server, or not, and it stays open. Only a call that
//! surely never reached a server fails out of the history: one whose
//! channel failed before any request went out ([`is_unsent`]), such as a
//! refused connection or the `grpc.client.call` fault.
//!
//! ```
//! use compio_sim::linearizability::{KvOp, KvRet};
//! use grpc_compio::rt::sim::history::RpcHistory;
//! use grpc_compio::{Status, rt};
//!
//! # fn main() {
//! rt::test(|| async {
//!     let history: RpcHistory<KvOp<&str, u64>, KvRet<u64>> = RpcHistory::new();
//!     // In place of a real call, such as `kv.put(request)`:
//!     let put = async { Ok::<_, Status>(()) };
//!     history.call(1, KvOp::Write("x", 7), put, |_| KvRet::Write).await.unwrap();
//!     let get = async { Ok::<_, Status>(Some(7)) };
//!     history.call(2, KvOp::Read("x"), get, |v| KvRet::Read(*v)).await.unwrap();
//!     history.check_kv().unwrap();
//! });
//! # }
//! ```

use std::fmt::{self, Debug};
use std::future::Future;
use std::hash::Hash;

use compio_sim::linearizability::{self, History, KvOp, KvRet, Model, Violation};

use crate::Status;

/// Whether the call that failed with `status` surely never reached a
/// server: its channel failed before any request went out. Only statuses
/// a client made under `--cfg compio_sim` can say so; one from the wire, or
/// built anew, never does.
pub fn is_unsent(status: &Status) -> bool {
    status.is_unsent()
}

/// The history of the RPCs clients made, as operations `O` returning `R`.
/// Clones share the history.
pub struct RpcHistory<O, R> {
    inner: History<O, R>,
}

impl<O, R> Clone for RpcHistory<O, R> {
    fn clone(&self) -> Self {
        Self {
            inner: self.inner.clone(),
        }
    }
}

impl<O, R> Default for RpcHistory<O, R> {
    fn default() -> Self {
        Self::new()
    }
}

impl<O: Debug, R: Debug> Debug for RpcHistory<O, R> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("RpcHistory").field(&self.inner).finish()
    }
}

impl<O, R> RpcHistory<O, R> {
    /// An empty history.
    pub fn new() -> Self {
        Self {
            inner: History::new(),
        }
    }

    /// Runs `call`, the RPC that carries out `op` for `client` (numbered as
    /// the test likes), and records it: invoked now, then completed with
    /// `ret` of its response, failed out if it surely never reached a
    /// server, or left open otherwise. Returns the call's own result.
    pub async fn call<T, F>(
        &self,
        client: u64,
        op: O,
        call: F,
        ret: impl FnOnce(&T) -> R,
    ) -> Result<T, Status>
    where
        F: Future<Output = Result<T, Status>>,
    {
        let pending = self.inner.invoke(client, op);
        let result = call.await;
        match &result {
            Ok(response) => pending.complete(ret(response)),
            Err(status) if status.is_unsent() => pending.fail(),
            // It may have taken effect: dropping it leaves it open.
            Err(_) => drop(pending),
        }
        result
    }

    /// compio-sim's history underneath, for other checks.
    pub fn inner(&self) -> &History<O, R> {
        &self.inner
    }

    /// The operations recorded.
    pub fn len(&self) -> usize {
        self.inner.len()
    }

    /// Whether no operation was recorded.
    pub fn is_empty(&self) -> bool {
        self.inner.is_empty()
    }
}

impl<O: Clone, R: Clone> RpcHistory<O, R> {
    /// Checks the history against `model`, from the state `initial`.
    pub fn check<M>(&self, initial: M) -> Result<(), Violation>
    where
        M: Model<Op = O, Ret = R>,
    {
        linearizability::check(initial, &self.inner.entries())
    }
}

impl<K, V> RpcHistory<KvOp<K, V>, KvRet<V>>
where
    K: Ord + Clone + Debug,
    V: Clone + Eq + Hash + Debug,
{
    /// Checks a key-value history, one key at a time, as compio-sim's
    /// `check_kv` does.
    pub fn check_kv(&self) -> Result<(), Violation> {
        linearizability::check_kv(&self.inner)
    }
}
