//! [`SteeringVotes`]: when to steer HTTP/3 datagrams to their slots.

use std::sync::atomic::{AtomicUsize, Ordering};

/// Attaches the steering program once every slot's server has steering on:
/// with a slot issuing random connection IDs, the program could send that
/// slot's datagrams elsewhere.
#[derive(Debug)]
pub(in crate::server) struct SteeringVotes {
    // Counted across the slots, once each at start.
    votes: AtomicUsize,
    slots: usize,
    /// A duplicate of one of the group's sockets: any socket of a
    /// reuseport group attaches the program for the whole group.
    socket: std::net::UdpSocket,
}

impl SteeringVotes {
    /// Votes for `slots` slots, attaching through `socket`, a duplicate of
    /// one of the group's sockets.
    pub(super) fn new(slots: usize, socket: std::net::UdpSocket) -> Self {
        SteeringVotes {
            votes: AtomicUsize::new(0),
            slots,
            socket,
        }
    }

    /// Counts one slot's vote; the last one attaches the program.
    pub(in crate::server) fn vote(&self) {
        if self.votes.fetch_add(1, Ordering::AcqRel) + 1 == self.slots {
            crate::transport::http3::reuseport::steer(&self.socket);
        }
    }
}
