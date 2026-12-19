//! The client's owners, as sans-IO state machines: one per subchannel (its
//! connections to one address) and one per channel (resolver, subchannels,
//! load balancing). Each runs under one driver task, which feeds it events
//! and carries out its actions; calls read what they need from snapshots
//! the owners publish.

// The drivers that use these come in the next change.
#![cfg_attr(not(test), allow(dead_code))]

pub(crate) mod backoff;
pub(crate) mod channel;
pub(crate) mod queue;
pub(crate) mod subchannel;
