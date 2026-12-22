//! [`Watching`]: one task waiting for a [`Set`] to change, cheap to poll
//! when it hasn't.

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::task::{Context, Waker};

use super::set::Set;

/// A task's registration with a [`Set`]: woken by every change until
/// dropped. A poll with nothing new reads one atomic and takes no lock,
/// since a slot's serving loop polls it with every event.
#[derive(Debug)]
pub(super) struct Watching {
    set: Arc<Set>,
    key: Option<u64>,
    waker: Option<Waker>,
    seen: Option<u64>,
}

impl Watching {
    pub(super) fn new(set: Arc<Set>) -> Self {
        Watching {
            set,
            key: None,
            waker: None,
            seen: None,
        }
    }

    /// Whether the set may have changed since this last said so; `cx` is
    /// woken by the next change.
    pub(super) fn changed(&mut self, cx: &mut Context<'_>) -> bool {
        if !self.waker.as_ref().is_some_and(|w| w.will_wake(cx.waker())) {
            // Registered before the version is read: a change after the
            // read wakes `cx`.
            self.key = Some(self.set.watch(self.key, cx.waker()));
            self.waker = Some(cx.waker().clone());
        }
        let version = self.set.version.load(Ordering::Acquire);
        let changed = self.seen != Some(version);
        self.seen = Some(version);
        changed
    }
}

impl Drop for Watching {
    fn drop(&mut self) {
        if let Some(key) = self.key {
            self.set.unwatch(key);
        }
    }
}
