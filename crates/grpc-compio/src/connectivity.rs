//! A channel's connectivity state, as gRPC defines it.

use std::fmt;

/// The connectivity state of a [`Channel`](crate::client::Channel), from
/// [`Channel::state`](crate::client::Channel::state), as in gRPC's connectivity
/// semantics.
///
/// A channel to one endpoint, or balanced with `pick_first`, has the state
/// of the connection it uses. A channel balanced with `round_robin` (or a
/// custom picker) adds its connections' states up: `Ready` if any is ready;
/// otherwise `TransientFailure` once every one has failed, and until one is
/// ready again, even while they retry; otherwise `Connecting`. A resolver
/// error or an empty address list, with no addresses to work on, is a
/// `TransientFailure`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum ConnectivityState {
    /// No connection, and none being made: the channel connects when a call
    /// (or [`Channel::state`](crate::client::Channel::state) with
    /// `try_to_connect`) asks. A new channel starts here, `pick_first`
    /// comes back here when its connection is lost, and
    /// [`Channel::close`](crate::client::Channel::close) brings any channel back
    /// here.
    Idle,
    /// Resolving names or connecting. Calls wait.
    Connecting,
    /// A connection is up. Calls go out at once.
    Ready,
    /// Connecting failed, and the channel is backing off before it tries
    /// again. Calls fail with `Unavailable`, unless they wait for ready.
    TransientFailure,
    /// The channel was shut down for good. grpc-compio channels close only
    /// when their last clone is dropped, so a channel you can ask is never
    /// in this state; it is here for gRPC's full set of states.
    Shutdown,
}

impl fmt::Display for ConnectivityState {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            ConnectivityState::Idle => "IDLE",
            ConnectivityState::Connecting => "CONNECTING",
            ConnectivityState::Ready => "READY",
            ConnectivityState::TransientFailure => "TRANSIENT_FAILURE",
            ConnectivityState::Shutdown => "SHUTDOWN",
        })
    }
}
