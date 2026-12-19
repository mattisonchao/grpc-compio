//! The runtime seam.
//!
//! Library code reaches the runtime only through this module: spawning,
//! timers, the clock, TCP and Unix sockets. Normal builds use compio. Builds
//! with `RUSTFLAGS="--cfg compio_sim"` use compio too, but compio-sim
//! simulates it: a seeded scheduler, virtual time and a simulated network.
//! Builds with `RUSTFLAGS="--cfg grpc_compio_sim"` use the older
//! deterministic runtime in `sim` instead.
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

/// Runs `f`, file I/O on the real machine's disk: host configuration (root
/// certificates, bootstrap files) and debugging output (key logs, binary
/// logs). Under compio-sim it runs outside the simulation, so the
/// simulation neither records it nor reports it as an escape; the simulated
/// program never writes these files and reads them back.
pub fn on_the_real_disk<T>(f: impl FnOnce() -> T) -> T {
    #[cfg(compio_sim)]
    return compio_sim::outside_simulation(f);
    #[cfg(not(compio_sim))]
    f()
}

/// Runs an async test.
///
/// On compio it runs once. With `RUSTFLAGS="--cfg compio_sim"` it runs on
/// compio-sim once per seed: `COMPIO_SIM_SEED=<seed>` replays one seed,
/// otherwise `COMPIO_SIM_SEEDS` seeds run, and a failure reports the seed
/// that caused it; a seed still running after an hour of virtual time
/// fails. Under the older `--cfg grpc_compio_sim` it runs on the built-in
/// deterministic runtime: `GRPC_COMPIO_SIM_SEED=<seed>` replays one seed,
/// otherwise `GRPC_COMPIO_SIM_SEEDS` seeds (default 64) run.
///
/// On compio-sim the test is named after the function that calls `test`,
/// for the replay hint compio-sim prints.
pub fn test<F, Fut>(f: F)
where
    F: Fn() -> Fut + Sync,
    Fut: std::future::Future<Output = ()> + 'static,
{
    #[cfg(not(any(grpc_compio_sim, compio_sim)))]
    {
        use compio::runtime::ResumeUnwind;
        // Run the body as a spawned task, which is polled only when woken.
        // compio polls `block_on`'s own future on every turn of its loop,
        // woken or not, which would hide a lost wake on the test's task.
        block_on(async { compio::runtime::spawn(f()).await.resume_unwind() })
            .expect("the test's task was cancelled");
    }
    #[cfg(all(compio_sim, not(grpc_compio_sim)))]
    {
        compio_sim::runner::Config::from_env().run_test(test_name::<F>(), &SimTest(f));
    }
    #[cfg(grpc_compio_sim)]
    {
        sim::check(sim::Config::default(), f);
    }
}

/// A test body on compio-sim.
#[cfg(all(compio_sim, not(grpc_compio_sim)))]
struct SimTest<F>(F);

/// A test still running after this much virtual time fails: something keeps
/// a timer going (a keep-alive, a retry) and the test never ends.
#[cfg(all(compio_sim, not(grpc_compio_sim)))]
const TIME_LIMIT: std::time::Duration = std::time::Duration::from_secs(3600);

#[cfg(all(compio_sim, not(grpc_compio_sim)))]
impl<F, Fut> compio_sim::runner::Test for SimTest<F>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = ()> + 'static,
{
    fn configure(&self, builder: &mut compio_sim::Builder) {
        builder.time_limit(TIME_LIMIT);
    }

    fn run(&self, sim: &mut compio_sim::Sim) -> Result<(), compio_sim::Error> {
        sim.block_on(async {
            use compio::runtime::ResumeUnwind;
            // fastrand seeds itself from the clock and the thread; h3 uses
            // it, so it follows the run instead.
            fastrand::seed(compio_sim::rand::u64());
            // As on compio: the body runs as a spawned task, polled only
            // when woken, so a lost wake on it shows.
            compio::runtime::spawn((self.0)())
                .await
                .resume_unwind()
                .expect("the test's task was cancelled");
        })
    }
}

/// The name of the test whose body is the closure `F`: its type's path
/// without the crate and the closures, such as `module::case` for
/// `crate_name::module::case::{{closure}}`.
#[cfg(any(test, compio_sim))]
fn test_name<F>() -> &'static str {
    let path = std::any::type_name::<F>();
    let path = path.trim_end_matches("::{{closure}}");
    path.split_once("::").map_or(path, |(_, rest)| rest)
}

#[cfg(test)]
mod tests {
    #[test]
    fn test_name_is_the_calling_function() {
        fn name_in_case() -> &'static str {
            fn of<F>(_: &F) -> &'static str {
                super::test_name::<F>()
            }
            of(&|| ())
        }
        assert_eq!(
            name_in_case(),
            "rt::tests::test_name_is_the_calling_function::name_in_case"
        );
    }
}
