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
//! | [`spawn`], [`JoinHandle`] | A task on this slot; dropping the handle cancels it, [`JoinHandle::detach`] lets it run on |
//! | [`sleep`], [`sleep_until`], [`timeout`], [`timeout_at`], [`now`] | Timers and the monotonic clock; virtual time on compio-sim, where a long sleep costs no wall time |
//! | [`yield_now`] | Lets the other ready tasks run |
//! | [`TcpListener`], [`TcpStream`] | TCP on compio, with tokio's I/O traits (which h2 takes); the simulated machine's sockets on compio-sim |
//! | [`UdpSocket`] | UDP on compio (bind, `send_to`, `recv_from`); the simulated machine's sockets on compio-sim |
//! | [`SocketOptions`] | `SO_SNDBUF`/`SO_RCVBUF` set before [`TcpStream::connect_with_socket_options`] connects or [`TcpListener::bind_with_socket_options`] binds, for tests of flow control and back-pressure with small kernel buffers |
//! | `UnixListener`, `UnixStream`, `remove_unix_socket*` | Unix domain sockets and their socket files, simulated on compio-sim |
//! | [`lookup_host`] | DNS; compio-sim's DNS in a simulated run |
//! | [`random_u64`] | Random numbers; the run's generator on compio-sim, so a seed replays them |
//! | [`on_the_real_disk`] | Runs host file I/O (root certificates, bootstrap files, key and binary logs) outside the simulation |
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

// Only the client keeps per-slot statics today.
mod io;
#[cfg(feature = "client")]
mod slot_local;
#[cfg(feature = "server")]
mod slots;
#[cfg(feature = "client")]
pub(crate) use slot_local::{TryWithLocal, slot_local};
#[cfg(feature = "server")]
pub(crate) use slots::{check_slots, spawn_slot};
mod real;
#[cfg(feature = "server")]
pub(crate) use real::wake_all;
pub use real::*;
// `remote_waker` is for the server's cross-thread waits.
#[cfg_attr(not(feature = "server"), allow(unused_imports))]
pub(crate) use real::{RemoteWaker, remote_waker};
#[cfg(all(test, feature = "server"))]
mod real_tests;
#[cfg(unix)]
mod real_unix;
// The only `unsafe` in `rt`: reading `TCP_INFO` (see lib.rs).
#[cfg(target_os = "linux")]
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

/// Runs `f` against the real machine's clocks: a library's one-time
/// calibration of its own clock against the monotonic one (the CPU counter
/// that nanometer's latency histograms read). Under compio-sim it runs
/// outside the simulation, so its busy reads of the clock neither move
/// virtual time nor depend on how fast the real machine is.
pub fn on_the_real_clock<T>(f: impl FnOnce() -> T) -> T {
    #[cfg(compio_sim)]
    return compio_sim::outside_simulation(f);
    #[cfg(not(compio_sim))]
    f()
}

/// An address nothing listens on, for a test that needs its dial refused
/// at once: port 1 on the loopback address (TCP or UDP).
///
/// Port 1 is privileged, so a test, which doesn't run as root, can't bind
/// it, and the kernel never gives it to a port-0 bind. A port picked and
/// freed instead can be another test's server by the time it is dialed, and
/// a call there gets that server's answer (#188). It assumes tests don't run
/// as root and nothing serves tcpmux on the machine:
/// [`nothing_listens`] checks the second and fails loudly otherwise. A test
/// that stops a server and starts it again on its port needs a port held
/// for it instead.
pub const NOTHING_LISTENS: std::net::SocketAddr = std::net::SocketAddr::V4(
    std::net::SocketAddrV4::new(std::net::Ipv4Addr::LOCALHOST, 1),
);

/// [`NOTHING_LISTENS`], once a TCP dial there has been refused: it panics,
/// saying so, if something listens there, rather than let a call get a
/// confusing status. Under compio-sim each run's ports are its own, so
/// nothing is dialed.
pub fn nothing_listens() -> std::net::SocketAddr {
    #[cfg(not(compio_sim))]
    assert!(
        std::net::TcpStream::connect(NOTHING_LISTENS).is_err(),
        "something listens on 127.0.0.1:1, which tests need refused"
    );
    NOTHING_LISTENS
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
mod tests;
