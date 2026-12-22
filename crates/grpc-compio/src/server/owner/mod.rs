//! The sans-IO state machines behind the server's owners: one per
//! connection and one per slot. They take events and the current time and
//! answer with actions; the drivers in `server::builder` carry those out.

pub(crate) mod connection;
pub(crate) mod queue;
pub(crate) mod slot;
