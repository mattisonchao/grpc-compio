//! The runtime seam.
//!
//! Library code reaches the runtime only through this module: spawning,
//! timers, the clock, TCP and Unix sockets. Normal builds use compio. Builds with
//! `RUSTFLAGS="--cfg grpc_compio_sim"` use the deterministic runtime in
//! `sim`, so the same code and tests run under a seeded scheduler, virtual
//! time and a simulated network.
//!
//! This module is public only so that tests and the test harness can use it.
//! It is not part of the stable API.

use std::fmt;

#[cfg(not(grpc_compio_sim))]
mod real;
#[cfg(not(grpc_compio_sim))]
pub use real::*;
#[cfg(all(unix, not(grpc_compio_sim)))]
mod real_unix;
#[cfg(all(unix, not(grpc_compio_sim)))]
pub use real_unix::*;

#[cfg(grpc_compio_sim)]
pub mod sim;
#[cfg(grpc_compio_sim)]
pub use sim::api::*;

/// Why a spawned task produced no output.
#[derive(Debug)]
#[non_exhaustive]
pub enum JoinError {
    /// The task was cancelled before it finished.
    Cancelled,
    /// The task panicked.
    Panicked,
}

impl fmt::Display for JoinError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            JoinError::Cancelled => f.write_str("task was cancelled"),
            JoinError::Panicked => f.write_str("task panicked"),
        }
    }
}

impl std::error::Error for JoinError {}

/// A timer ran out before the future finished.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Elapsed;

impl fmt::Display for Elapsed {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("deadline has elapsed")
    }
}

impl std::error::Error for Elapsed {}

/// Runs an async test.
///
/// On compio it runs once. Under the deterministic runtime it runs once per
/// seed: `GRPC_COMPIO_SIM_SEED=<seed>` replays one seed, otherwise
/// `GRPC_COMPIO_SIM_SEEDS` seeds (default 64) run, and a failure reports the
/// seed that caused it.
pub fn test<F, Fut>(f: F)
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = ()> + 'static,
{
    #[cfg(not(grpc_compio_sim))]
    {
        use compio::runtime::ResumeUnwind;
        // Run the body as a spawned task, which is polled only when woken.
        // compio polls `block_on`'s own future on every turn of its loop,
        // woken or not, which would hide a lost wake on the test's task.
        block_on(async { compio::runtime::spawn(f()).await.resume_unwind() })
            .expect("the test's task was cancelled");
    }
    #[cfg(grpc_compio_sim)]
    {
        sim::check(sim::Config::default(), f);
    }
}
