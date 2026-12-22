//! [`Gate`]: holds a server from accepting until every slot can take the
//! calls it may hand over.

use std::sync::Arc;

use super::set::Set;

/// A server's part in the slots' start; open for a server without slots.
#[derive(Debug, Clone, Default)]
pub(in crate::server) struct Gate(Option<(Arc<Set>, usize)>);

impl Gate {
    /// For a server on slot `slot`.
    pub(super) fn new(set: &Arc<Set>, slot: usize) -> Self {
        Gate(Some((set.clone(), slot)))
    }

    /// This server takes hand-offs from now on: waits until every other
    /// does, on every slot.
    pub(in crate::server) async fn pass(self) {
        if let Some((set, slot)) = &self.0 {
            set.registered(*slot);
        }
        self.opened().await;
    }

    /// Waits for it to open, where another part of the server passes it.
    pub(in crate::server) async fn opened(self) {
        if let Some((set, slot)) = &self.0 {
            set.opened(*slot).await;
        }
    }
}
