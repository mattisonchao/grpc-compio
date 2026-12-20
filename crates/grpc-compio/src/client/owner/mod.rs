//! The client's owners, as sans-IO state machines: one per subchannel (its
//! connections to one address) and one per channel (resolver, subchannels,
//! load balancing). Each runs under one driver task, which feeds it events
//! and carries out its actions; calls read what they need from snapshots
//! the owners publish.

pub(crate) mod backoff;
pub(crate) mod channel;
pub(crate) mod happy_eyeballs;
pub(crate) mod queue;
pub(crate) mod subchannel;
