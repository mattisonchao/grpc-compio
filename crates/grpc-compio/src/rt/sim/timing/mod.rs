//! Virtual-time records of gRPC calls for simulated tests: each client
//! attempt (first, retry, hedge, transparent retry), each call's arrival at
//! a server, and each keep-alive PING, with the virtual instant it
//! happened at; and checks of retry backoff, hedging delays and deadline
//! propagation against gRFC A6 and the gRPC deadline rules.
//!
//! ```
//! use std::time::Duration;
//!
//! use grpc_compio::rt::sim::timing::{self, Backoff};
//! use grpc_compio::rt;
//!
//! # fn main() {
//! rt::test(|| async {
//!     let recording = timing::record();
//!     // ... calls with a retry policy of 4 attempts, 100 ms initial
//!     // backoff, multiplier 2, at most 1 s ...
//!     let attempts = recording.attempts("/kv.Kv/Put");
//!     let backoff = Backoff::new(Duration::from_millis(100), 2.0, Duration::from_secs(1));
//!     timing::assert_backoff(&attempts, backoff).unwrap();
//! });
//! # }
//! ```
//!
//! A [`Recorder`] records from [`record()`] until it is dropped, in the
//! simulation it was made in; recordings are independent of each other.
//! The hooks exist only under `--cfg compio_sim`, and do nothing while no
//! recording is alive.

mod check;
mod hooks;
mod record;

pub use self::check::{
    Backoff, TimingError, assert_backoff, assert_deadline_propagated, assert_hedging, intervals,
};
#[allow(
    unused_imports,
    reason = "each hook is used by the client or the server"
)]
pub(crate) use self::hooks::{CallTiming, arrival, call, ping};
pub use self::record::{Arrival, Attempt, AttemptKind, Ping, PingKind, Recorder, Side, record};
