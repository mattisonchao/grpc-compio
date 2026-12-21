//! Deadline and cancellation propagation from a server call to its children.

#[allow(clippy::wildcard_imports)]
use super::*;

impl Default for PropagationOptions {
    fn default() -> Self {
        Self {
            deadline: true,
            cancellation: true,
        }
    }
}

impl PropagationOptions {
    /// The deadline and cancellation both propagate.
    pub fn new() -> Self {
        Self::default()
    }

    /// Whether the child ends by the parent's deadline. As gRPC C++
    /// `enable_deadline_propagation` / `disable_deadline_propagation`.
    pub fn deadline(mut self, propagate: bool) -> Self {
        self.deadline = propagate;
        self
    }

    /// Whether the parent's cancellation cancels the child. As gRPC C++
    /// `enable_cancellation_propagation` /
    /// `disable_cancellation_propagation`.
    pub fn cancellation(mut self, propagate: bool) -> Self {
        self.cancellation = propagate;
        self
    }

    /// Whether the deadline propagates.
    pub fn is_deadline_propagated(&self) -> bool {
        self.deadline
    }

    /// Whether cancellation propagates.
    pub fn is_cancellation_propagated(&self) -> bool {
        self.cancellation
    }
}

/// A server call, as its children see it: the server cancels it when the
/// call ends cancelled, which cancels every child adopted by it. The server
/// puts one in each request's extensions.
#[derive(Debug, Clone, Default)]
pub(crate) struct ParentCall(Arc<Mutex<Children>>);

/// The children of a [`ParentCall`]. Held weakly: a child that has ended
/// needs no cancelling.
#[derive(Debug, Default)]
pub(super) struct Children {
    cancelled: bool,
    pub(super) handles: Vec<Weak<CancelState>>,
}

impl ParentCall {
    pub(super) fn children(&self) -> std::sync::MutexGuard<'_, Children> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Cancels the child `handle` belongs to when this call is cancelled.
    /// `false` when it already was: the child must not start.
    #[cfg(any(feature = "client", test))]
    pub(crate) fn adopt(&self, handle: &CancellationHandle) -> bool {
        let mut children = self.children();
        if children.cancelled {
            return false;
        }
        // Drops the children that have ended before the list grows, so a
        // long call making many short ones keeps a short list.
        if children.handles.len() == children.handles.capacity() {
            children.handles.retain(|child| child.strong_count() > 0);
        }
        children.handles.push(Arc::downgrade(&handle.shared));
        true
    }

    /// The call ended cancelled: cancels its children, and those adopted
    /// from now on.
    #[cfg(any(feature = "server", test))]
    pub(crate) fn cancel(&self) {
        let handles = {
            let mut children = self.children();
            children.cancelled = true;
            std::mem::take(&mut children.handles)
        };
        for shared in handles.iter().filter_map(Weak::upgrade) {
            CancellationHandle { shared }.cancel();
        }
    }
}
