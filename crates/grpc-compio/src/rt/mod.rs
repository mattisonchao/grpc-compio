//! The runtime seam, and the entry point for tests that run on both
//! runtimes.
//!
//! Library code reaches the runtime only through this module: spawning,
//! timers, the clock, TCP, UDP and Unix sockets, randomness and host files.
//! Normal builds use compio. Builds with `RUSTFLAGS="--cfg compio_sim"` use
//! compio too, but [compio-sim](https://github.com/mattisonchao/compio-sim)
//! simulates it: a seeded scheduler, virtual time, simulated machines and a
//! simulated network. grpc-compio's code is the same in both builds.
//!
//! # Who it is for
//!
//! - **Tests of grpc-compio and its companion crates.** Every test body runs
//!   through [`test`], so it runs on compio and, under the cfg, once per
//!   compio-sim seed.
//! - **Tests of your own services**, written the same way: [`test`] for the
//!   body, and [`spawn`], [`sleep`], [`timeout`] and [`now`] instead of
//!   compio's or std's, so the simulator controls them. The
//!   [testing skill](https://github.com/mattisonchao/grpc-compio/blob/main/skills/testing/SKILL.md)
//!   shows a whole test and how to run, replay and shard it.
//!
//! The module is `#[doc(hidden)]`: it is public for those tests, not for
//! application code, which should use compio directly.
//!
//! # What is stable
//!
//! Nothing here is covered by the semver promise in `STABILITY.md` yet: an
//! item may change or go in a minor release, and is listed under Upgrading
//! in the release notes when it does. In practice:
//!
//! - **Settled:** [`test`], [`spawn`] with [`JoinHandle`] and
//!   [`JoinError`], [`sleep`], [`sleep_until`], [`timeout`],
//!   [`timeout_at`] with [`Elapsed`], [`now`], [`yield_now`] and
//!   [`block_on`]. They have the shapes of compio's and tokio's, and tests
//!   across the workspace depend on them.
//! - **For tests that need sockets or files:** [`TcpListener`],
//!   [`TcpStream`], [`UdpSocket`], [`SocketOptions`], the Unix socket types (Unix only),
//!   [`lookup_host`], [`random_u64`] and [`on_the_real_disk`]. Expect these
//!   to change as compio-sim grows.
//!
//! # The items
//!
//! | Item | What it does |
//! |---|---|
//! | [`test`] | Runs an async test body: once on compio; once per seed on compio-sim, naming the seed of a failure for replay |
//! | [`block_on`] | Runs a future on a fresh compio runtime on this thread. Not simulated: inside a test, use [`test`] |
//! | [`spawn`], [`JoinHandle`] | A task on this core; dropping the handle cancels it, [`JoinHandle::detach`] lets it run on |
//! | [`sleep`], [`sleep_until`], [`timeout`], [`timeout_at`], [`now`] | Timers and the monotonic clock; virtual time on compio-sim, where a long sleep costs no wall time |
//! | [`yield_now`] | Lets the other ready tasks run |
//! | [`TcpListener`], [`TcpStream`] | TCP on compio, with tokio's I/O traits (which h2 takes); the simulated machine's sockets on compio-sim |
//! | [`UdpSocket`] | UDP on compio (bind, `send_to`, `recv_from`); the simulated machine's sockets on compio-sim |
//! | [`SocketOptions`] | `SO_SNDBUF`/`SO_RCVBUF` set before [`TcpStream::connect_with_socket_options`] connects or [`TcpListener::bind_with_socket_options`] binds, for tests of flow control and back-pressure with small kernel buffers |
//! | `UnixListener`, `UnixStream`, `remove_unix_socket*` | Unix domain sockets and their socket files, simulated on compio-sim |
//! | [`lookup_host`] | DNS; compio-sim's DNS in a simulated run |
//! | [`random_u64`] | Random numbers; the run's generator on compio-sim, so a seed replays them |
//! | [`on_the_real_disk`] | Runs host file I/O (root certificates, bootstrap files, key and binary logs) outside the simulation |
//! | [`runtime_generation`] | Names the runtime running this core, never reused: keys per-core caches that must not outlive their runtime |
//!
//! # Example
//!
//! ```
//! use std::time::Duration;
//!
//! use grpc_compio::rt;
//!
//! # fn main() {
//! // On compio: runs once. With --cfg compio_sim: once per seed, in
//! // virtual time.
//! rt::test(|| async {
//!     let start = rt::now();
//!     let ticker = rt::spawn(async { rt::sleep(Duration::from_millis(10)).await });
//!     ticker.await.expect("the task ends");
//!     assert!(rt::now() - start >= Duration::from_millis(10));
//! });
//! # }
//! ```

use std::fmt;

// Only the client keeps per-core statics today.
#[cfg(feature = "client")]
mod core_local;
#[cfg(feature = "server")]
mod cores;
mod io;
#[cfg(feature = "client")]
pub(crate) use core_local::{TryWithLocal, core_local};
#[cfg(feature = "server")]
pub(crate) use cores::{check_cores, spawn_core};
mod real;
pub use real::*;
#[cfg(all(test, feature = "server"))]
mod real_tests;
#[cfg(unix)]
mod real_unix;
// The only `unsafe` in `rt`: reading `TCP_INFO` (see lib.rs).
#[cfg(all(target_os = "linux", not(compio_sim)))]
#[allow(unsafe_code)]
pub(crate) mod tcp_info;
mod zerocopy;
#[cfg(unix)]
pub use real_unix::*;
// The gRPC simulation layer: clusters and RPC faults for simulated tests.
#[cfg(compio_sim)]
#[doc(hidden)]
pub mod sim;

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

/// Names the runtime running this core: a number no other runtime in the
/// process gets, so a per-core cache keyed by it never hands out state
/// (a channel, a connection) from a runtime that has ended, even when a new
/// runtime runs on the same thread afterwards.
///
/// On compio a core is a thread, and its runtime counts as ended once its
/// tasks were dropped (as dropping the runtime does). Under compio-sim, it
/// is the simulated core's runtime: every seed, core and restart of a
/// process gets its own. Numbers are never reused.
///
/// # Panics
///
/// On compio, when called outside a runtime.
pub fn runtime_generation() -> u64 {
    use std::sync::atomic::{AtomicU64, Ordering};
    static NEXT: AtomicU64 = AtomicU64::new(1);
    #[cfg(compio_sim)]
    {
        compio_sim::core_local! {
            static GENERATION: u64 = NEXT.fetch_add(1, Ordering::Relaxed);
        }
        GENERATION.with(|generation| *generation)
    }
    #[cfg(not(compio_sim))]
    {
        use std::cell::RefCell;
        use std::rc::{Rc, Weak};
        thread_local! {
            /// This thread's runtime's number, while the runtime still
            /// holds the other end of the `Weak`.
            static CURRENT: RefCell<Option<(u64, Weak<()>)>> = const { RefCell::new(None) };
        }
        CURRENT.with(|current| {
            let mut current = current.borrow_mut();
            if let Some((generation, alive)) = &*current
                && alive.strong_count() > 0
            {
                return *generation;
            }
            // A task that never ends holds the marker: the runtime drops it
            // with its tasks when it ends.
            let alive = Rc::new(());
            let generation = NEXT.fetch_add(1, Ordering::Relaxed);
            *current = Some((generation, Rc::downgrade(&alive)));
            spawn(async move {
                let _alive = alive;
                std::future::pending::<()>().await;
            })
            .detach();
            generation
        })
    }
}

/// Runs an async test.
///
/// On compio it runs once. With `RUSTFLAGS="--cfg compio_sim"` it runs on
/// compio-sim once per seed: `COMPIO_SIM_SEED=<seed>` replays one seed,
/// otherwise `COMPIO_SIM_SEEDS` seeds run, and a failure reports the seed
/// that caused it; a seed still running after an hour of virtual time
/// fails.
///
/// On compio-sim the test is named after the function that calls `test`,
/// for the replay hint compio-sim prints.
pub fn test<F, Fut>(f: F)
where
    F: Fn() -> Fut + Sync,
    Fut: std::future::Future<Output = ()> + 'static,
{
    #[cfg(not(compio_sim))]
    {
        use compio::runtime::ResumeUnwind;
        // Run the body as a spawned task, which is polled only when woken.
        // compio polls `block_on`'s own future on every turn of its loop,
        // woken or not, which would hide a lost wake on the test's task.
        block_on(async { compio::runtime::spawn(f()).await.resume_unwind() })
            .expect("the test's task was cancelled");
    }
    #[cfg(compio_sim)]
    {
        let test = SimTest(f, test_name::<F>(), sim::report::Tally::default());
        // Written when the seeds end, passed or failed (on unwind).
        let _report = Report(&test);
        compio_sim::runner::Config::from_env().run_test(test.1, &test);
    }
}

/// A test body on compio-sim, its name and what its seeds explored.
#[cfg(compio_sim)]
struct SimTest<F>(F, &'static str, sim::report::Tally);

/// Writes a test's report line when it is dropped (see `rt::sim::report`).
#[cfg(compio_sim)]
struct Report<'a, F>(&'a SimTest<F>);

#[cfg(compio_sim)]
impl<F> Drop for Report<'_, F> {
    fn drop(&mut self) {
        self.0.2.write(self.0.1, std::thread::panicking());
    }
}

/// A test still running after this much virtual time fails: something keeps
/// a timer going (a keep-alive, a retry) and the test never ends.
#[cfg(compio_sim)]
const TIME_LIMIT: std::time::Duration = std::time::Duration::from_secs(3600);

#[cfg(compio_sim)]
impl<F, Fut> compio_sim::runner::Test for SimTest<F>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = ()> + 'static,
{
    fn configure(&self, builder: &mut compio_sim::Builder) {
        builder.time_limit(TIME_LIMIT);
    }

    fn run(&self, sim: &mut compio_sim::Sim) -> Result<(), compio_sim::Error> {
        // A seed that fails still counts in the report.
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.body(sim)));
        self.2.add(sim.seed(), sim.elapsed());
        let result = result.unwrap_or_else(|panic| std::panic::resume_unwind(panic));
        // `GRPC_COMPIO_SIM_DIGESTS=1` prints each seed's trace digest, to
        // check that a change leaves existing seeds' runs as they were.
        if std::env::var_os("GRPC_COMPIO_SIM_DIGESTS").is_some() {
            eprintln!(
                "grpc-compio-sim: digest {} seed {} {:016x}",
                self.1,
                sim.seed(),
                sim.trace().digest()
            );
        }
        result
    }
}

#[cfg(compio_sim)]
impl<F, Fut> SimTest<F>
where
    F: Fn() -> Fut,
    Fut: std::future::Future<Output = ()> + 'static,
{
    fn body(&self, sim: &mut compio_sim::Sim) -> Result<(), compio_sim::Error> {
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
    /// A runtime keeps its number while it runs; the next runtime on the
    /// same thread gets a new one.
    #[cfg(not(compio_sim))]
    #[test]
    fn each_runtime_on_a_thread_has_its_own_generation() {
        let (first, again) = super::block_on(async {
            let first = super::runtime_generation();
            super::yield_now().await;
            (first, super::runtime_generation())
        });
        assert_eq!(first, again);
        let next = super::block_on(async { super::runtime_generation() });
        assert_ne!(next, first);
        let other = std::thread::spawn(|| super::block_on(async { super::runtime_generation() }))
            .join()
            .unwrap();
        assert!(other != first && other != next);
    }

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
