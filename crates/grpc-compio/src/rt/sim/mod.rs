//! The deterministic runtime.
//!
//! Compiled only with `--cfg grpc_compio_sim`. It runs every task on one
//! thread and picks the next ready task with a seeded random generator, so a
//! seed is one interleaving. Time is virtual: when no task is ready, the clock
//! jumps to the next timer. Sockets are in-memory connections between
//! simulated hosts, with latency, partial reads, backpressure, refused
//! connections, partitions and resets chosen by the seed or by the test.
//!
//! The runtime panics when the main task can't make progress and no timer is
//! pending ("simulation stalled"), which catches deadlocks and lost wakeups.

mod executor;
pub mod net;
mod rng;
mod time;
#[cfg(unix)]
mod unix;

use std::future::Future;
use std::net::IpAddr;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::rc::Rc;
use std::time::Duration;

pub(crate) use executor::Sim;

/// What a simulation run looks like. The seed decides everything else.
#[derive(Debug, Clone)]
pub struct Config {
    /// One-way network latency is drawn from this range for each write.
    pub latency: (Duration, Duration),
    /// The most bytes a single read returns: each read returns a random
    /// amount up to this, to exercise partial reads.
    pub max_read_chunk: usize,
    /// The most unread bytes a connection holds in each direction before a
    /// writer has to wait.
    pub socket_buffer: usize,
    /// How far virtual time may advance before the run fails as hung.
    pub time_limit: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Config {
            latency: (Duration::from_micros(50), Duration::from_millis(2)),
            max_read_chunk: 16 * 1024,
            socket_buffer: 256 * 1024,
            time_limit: Duration::from_secs(3600),
        }
    }
}

/// Runs `main` to completion under `seed`, returning its output.
///
/// Every task still running when `main` finishes is dropped.
pub fn run<F: Future + 'static>(seed: u64, config: Config, main: F) -> F::Output {
    RUN.with(|run| run.set(run.get() + 1));
    let sim = Rc::new(Sim::new(seed, config));
    executor::enter(&sim, || {
        // Drop the tasks still running while the simulation is current,
        // also when `main` or a task panics: their destructors may read the
        // clock or cancel timers, and a second panic there while unwinding
        // aborts the whole test binary.
        struct Shutdown<'a>(&'a Sim);
        impl Drop for Shutdown<'_> {
            fn drop(&mut self) {
                self.0.shutdown();
            }
        }
        let _shutdown = Shutdown(&sim);
        sim.block_on(main)
    })
}

/// Runs `f` once per seed, and reports the seed of the first failure.
///
/// `GRPC_COMPIO_SIM_SEED=<seed>` runs that seed alone. Otherwise
/// `GRPC_COMPIO_SIM_SEEDS` seeds run (default 64), starting at
/// `GRPC_COMPIO_SIM_FIRST_SEED` (default 0).
pub fn check<F, Fut>(config: Config, f: F)
where
    F: Fn() -> Fut,
    Fut: Future<Output = ()> + 'static,
{
    let seeds: Vec<u64> = match env_u64("GRPC_COMPIO_SIM_SEED") {
        Some(seed) => vec![seed],
        None => {
            let first = env_u64("GRPC_COMPIO_SIM_FIRST_SEED").unwrap_or(0);
            let count = env_u64("GRPC_COMPIO_SIM_SEEDS").unwrap_or(64);
            (first..first + count).collect()
        }
    };
    for seed in seeds {
        let result = catch_unwind(AssertUnwindSafe(|| run(seed, config.clone(), f())));
        if let Err(panic) = result {
            eprintln!(
                "grpc-compio simulation failed with seed {seed}; \
                 replay with GRPC_COMPIO_SIM_SEED={seed}"
            );
            resume_unwind(panic);
        }
    }
}

fn env_u64(name: &str) -> Option<u64> {
    let value = std::env::var(name).ok()?;
    match value.parse() {
        Ok(n) => Some(n),
        Err(_) => panic!("{name} must be a number, got {value:?}"),
    }
}

thread_local! {
    /// Counts the runs started on this thread.
    static RUN: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Which run on this thread is the latest (0 before any). `check` runs
/// every seed on one thread, so state a thread keeps between runs (a cache
/// in a thread-local) carries from one seed to the next, and a seed
/// replayed alone would not see it: such state starts over when this
/// changes.
pub(crate) fn run_id() -> u64 {
    RUN.with(std::cell::Cell::get)
}

/// The seed of the current run.
pub fn seed() -> u64 {
    executor::with(|sim| sim.seed)
}

/// Runs `future` as a task on the simulated host `ip`. Tasks it spawns, and
/// sockets it opens, belong to that host too.
pub fn spawn_on_host<F: Future + 'static>(ip: IpAddr, future: F) -> api::JoinHandle<F::Output> {
    executor::with(|sim| sim.spawn(Some(ip), future))
}

/// A random number from the run's generator, for tests that want their own
/// seeded choices.
pub fn random(bound: u64) -> u64 {
    executor::with(|sim| sim.rng.borrow_mut().below(bound))
}

/// The runtime API, under the same names as the compio backend.
pub mod api {
    pub use super::executor::{JoinHandle, block_on, spawn, yield_now};
    pub use super::net::{TcpListener, TcpStream, lookup_host};
    #[cfg(unix)]
    pub use super::unix::{UnixListener, UnixStream, remove_unix_socket, remove_unix_socket_later};

    /// A random number from the run's generator.
    pub fn random_u64() -> u64 {
        super::executor::with(|sim| sim.rng.borrow_mut().next_u64())
    }
    pub use super::time::{now, sleep, sleep_until, timeout, timeout_at};
}
