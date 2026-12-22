//! Lanes: which of a slot's servers a hand-off or a steered connection is
//! for.
//!
//! Several servers may serve as one slot, one per listening port: say a
//! port for clients and another for the servers' own traffic. A server's
//! lane is its listener's port, so the servers on port P of every slot share
//! lane P (they bind P with `SO_REUSEPORT`), and a call or connection that
//! arrived on port P is handed to the owner slot's server on port P. A
//! listener without a port (a Unix socket, an in-process listener, the
//! application's own stream of connections) is on the portless lane, which
//! a slot has at most one server on. A server that listens nowhere, and takes
//! only the calls that cross its bridge, is on a lane of that bridge.

use crate::server::Listener;

/// The lane a server serves on: its listening port, or none.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(crate) enum Lane {
    /// The server listens on this port.
    Port(u16),
    /// The server's listener has no port.
    Portless,
    /// The server listens nowhere: it takes only the calls that cross the
    /// bridge with this id.
    Bridge(usize),
}

impl Lane {
    /// The lane of a server serving `listener`.
    pub(crate) fn of(listener: &Listener) -> Lane {
        listener
            .local_addr()
            .map_or(Lane::Portless, |addr| Lane::Port(addr.port()))
    }
}

impl std::fmt::Display for Lane {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Lane::Port(port) => write!(f, "port {port}"),
            Lane::Portless => f.write_str("a listener without a port"),
            Lane::Bridge(_) => f.write_str("a bridge alone"),
        }
    }
}
