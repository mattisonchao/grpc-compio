//! Recordings and what they hold.

use std::cell::RefCell;
use std::fmt;
use std::rc::{Rc, Weak};
use std::time::{Duration, Instant};

use compio_sim::buggify;
use compio_sim::machine::Machine;

use crate::Status;

/// The failpoint whose forced value holds the simulation's recordings, so
/// they belong to that simulation alone.
pub(super) const RECORDINGS: &str = "grpc.sim.timing";

/// The live recordings of one simulation.
#[derive(Clone, Default)]
pub(super) struct Recordings {
    list: Rc<RefCell<Vec<Weak<Recording>>>>,
    /// The next call's number.
    next_call: Rc<std::cell::Cell<u64>>,
}

impl Recordings {
    /// The simulation's recordings, if any was ever made in it.
    pub(super) fn current() -> Option<Recordings> {
        buggify::value::<Recordings>(RECORDINGS)
    }

    /// Runs `f` on every live recording, dropping the dead ones.
    pub(super) fn each(&self, mut f: impl FnMut(&Recording)) {
        self.list.borrow_mut().retain(|weak| match weak.upgrade() {
            Some(recording) => {
                f(&recording);
                true
            }
            None => false,
        });
    }

    /// A number for a new call.
    pub(super) fn next_call(&self) -> u64 {
        let call = self.next_call.get();
        self.next_call.set(call + 1);
        call
    }

    /// The live recordings.
    pub(super) fn live(&self) -> Vec<Rc<Recording>> {
        self.list
            .borrow()
            .iter()
            .filter_map(Weak::upgrade)
            .collect()
    }
}

/// What one recording holds.
#[derive(Default)]
pub(super) struct Recording {
    pub(super) attempts: RefCell<Vec<Attempt>>,
    pub(super) arrivals: RefCell<Vec<Arrival>>,
    pub(super) pings: RefCell<Vec<Ping>>,
}

/// Starts recording, until the returned [`Recorder`] is dropped. Outside a
/// simulation it records nothing.
pub fn record() -> Recorder {
    let recording = Rc::new(Recording::default());
    if compio_sim::is_simulation() {
        let recordings = Recordings::current().unwrap_or_else(|| {
            let recordings = Recordings::default();
            buggify::force_value(RECORDINGS, recordings.clone());
            // Read once, so the simulation counts the failpoint reached.
            let _ = Recordings::current();
            recordings
        });
        recordings.list.borrow_mut().push(Rc::downgrade(&recording));
    }
    Recorder(recording)
}

/// A recording of gRPC timing, from [`record`] until it is dropped.
pub struct Recorder(Rc<Recording>);

impl fmt::Debug for Recorder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Recorder")
            .field("attempts", &self.0.attempts.borrow().len())
            .field("arrivals", &self.0.arrivals.borrow().len())
            .field("pings", &self.0.pings.borrow().len())
            .finish()
    }
}

impl Recorder {
    /// The client attempts of calls to `method` (a full path such as
    /// `/kv.Kv/Put`), in the order they started.
    pub fn attempts(&self, method: &str) -> Vec<Attempt> {
        let attempts = self.0.attempts.borrow();
        attempts
            .iter()
            .filter(|a| a.method == method)
            .cloned()
            .collect()
    }

    /// The calls to `method` that arrived at servers, in order.
    pub fn arrivals(&self, method: &str) -> Vec<Arrival> {
        let arrivals = self.0.arrivals.borrow();
        arrivals
            .iter()
            .filter(|a| a.method == method)
            .cloned()
            .collect()
    }

    /// The keep-alive PINGs, in order.
    pub fn pings(&self) -> Vec<Ping> {
        self.0.pings.borrow().clone()
    }
}

/// What made a client attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum AttemptKind {
    /// The call's first attempt.
    First,
    /// A retry, after its backoff (gRFC A6).
    Retry,
    /// A hedged attempt (gRFC A6).
    Hedge,
    /// A transparent retry of an attempt the server never processed.
    Transparent,
}

/// One attempt of a call on the client.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Attempt {
    /// The call, numbered in the order calls started; its attempts share it.
    pub call: u64,
    /// The method, such as `/kv.Kv/Put`.
    pub method: String,
    /// The attempt's index in its call, from 0.
    pub number: u32,
    pub kind: AttemptKind,
    /// The `grpc-previous-rpc-attempts` it sent (0 when it sent none).
    pub previous: u32,
    /// When it started.
    pub at: Instant,
    /// When it ended, if it has: failed, lost to another attempt, or ended
    /// with the call.
    pub ended: Option<Instant>,
    /// The call's deadline.
    pub deadline: Option<Instant>,
    /// The client's machine; `None` for the test body.
    pub machine: Option<Machine>,
    /// How it ended, if it has.
    pub status: Option<Status>,
}

/// A call arriving at a server.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Arrival {
    pub method: String,
    /// When it arrived.
    pub at: Instant,
    /// The server's machine.
    pub machine: Option<Machine>,
    /// The `grpc-timeout` it carried, as the server reads it.
    pub timeout: Option<Duration>,
    /// The `grpc-previous-rpc-attempts` it carried (0 when none).
    pub previous: u32,
}

/// The side of a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum Side {
    Client,
    Server,
}

/// What happened to a keep-alive PING.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum PingKind {
    /// This side sent a keep-alive PING.
    Sent,
    /// Its ACK came back.
    Acked,
    /// A server received a PING from its client: a keep-alive PING, or one
    /// the client sent to estimate the bandwidth-delay product.
    Received,
}

/// A keep-alive PING event.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Ping {
    pub at: Instant,
    /// Where it happened; `None` for the test body.
    pub machine: Option<Machine>,
    pub side: Side,
    pub kind: PingKind,
}
