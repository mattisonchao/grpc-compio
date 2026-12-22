//! Lanes: which of a slot's servers a hand-off or a steered connection is
//! for.

/// One server of every slot of a set: its place in `Slots::add_server`
/// order. A slot may run several servers, say one on a port for clients and
/// one on a port for the servers' own traffic; a call or connection one of
/// them accepted is handed to the owner slot's server in the same place.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash)]
pub(crate) struct Lane(usize);

impl Lane {
    /// The lane of the `index`th server added.
    pub(crate) fn new(index: usize) -> Self {
        Lane(index)
    }
}

impl std::fmt::Display for Lane {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "server {}", self.0)
    }
}
