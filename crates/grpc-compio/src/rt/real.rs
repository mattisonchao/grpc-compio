//! The runtime on compio: tasks, time and TCP for the real world.

use std::cell::Cell;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant};

use super::{Elapsed, JoinError};

/// Runs `future` on a fresh compio runtime on this thread, until it ends.
///
/// # Panics
///
/// If the runtime can't start (for example, no io_uring and no polling
/// driver).
pub fn block_on<F: Future>(future: F) -> F::Output {
    run(&build(&builder()), future)
}

/// Runs the future `start` makes on a fresh compio runtime on this thread,
/// with the thread pinned to `cpu` when there is one.
///
/// compio's `RuntimeBuilder::thread_affinity` pins the thread while the
/// runtime is built, before its io_uring driver exists, so the driver's
/// kernel workers inherit the CPU. compio only logs a pin that fails, so on
/// Linux the thread's affinity is read back afterwards and must be exactly
/// `{cpu}`; `start` gets the result. Elsewhere compio does what the platform
/// allows (on macOS, an affinity hint) and `start` gets `Ok`.
///
/// # Panics
///
/// If the runtime can't start (for example, no io_uring and no polling
/// driver).
#[cfg(all(feature = "server", not(compio_sim)))]
pub(crate) fn block_on_pinned<S, Fut>(cpu: Option<usize>, start: S)
where
    S: FnOnce(io::Result<()>) -> Fut,
    Fut: Future<Output = ()>,
{
    let mut builder = builder();
    if let Some(cpu) = cpu {
        builder.thread_affinity(std::collections::HashSet::from([cpu]));
    }
    let runtime = build(&builder);
    let pinned = cpu.map_or(Ok(()), check_pinned);
    run(&runtime, start(pinned));
}

/// Whether the calling thread may run on `cpu` alone, as
/// [`block_on_pinned`] asked compio for. Only Linux can tell; elsewhere a
/// pin is best effort and always `Ok`.
#[cfg(all(feature = "server", not(compio_sim)))]
pub(crate) fn check_pinned(cpu: usize) -> io::Result<()> {
    #[cfg(target_os = "linux")]
    {
        let set = rustix::thread::sched_getaffinity(None)?;
        let on: Vec<usize> = (0..rustix::thread::CpuSet::MAX_CPU)
            .filter(|&id| set.is_set(id))
            .collect();
        if on != [cpu] {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("the thread could not be pinned to CPU {cpu}; it may run on CPUs {on:?}"),
            ));
        }
    }
    #[cfg(not(target_os = "linux"))]
    let _ = cpu;
    Ok(())
}

/// How many wakes from other threads a runtime can queue: compio's
/// `RuntimeBuilder::sync_queue_size`, 64 by default.
///
/// When the queue is full, compio-executor 0.1.4 has the waking thread spin
/// until the woken runtime makes room. A slot that wakes another slot's
/// tasks while holding a lock that slot is waiting for then never gets the
/// room: h2 wakes a connection's task while it holds the connection's lock,
/// so two slots sharing a connection (a call handed off with `route_by` or
/// across a `Server::bridge`) could deadlock, one spinning and one blocked.
/// A task is in the queue at most once, so a runtime with fewer tasks than
/// this never fills it. It costs 16 bytes a wake (1 MiB a runtime), set
/// aside when the runtime starts.
pub(crate) const REMOTE_WAKES: usize = 65_536;

/// A compio runtime builder with grpc-compio's buffer pool and room for
/// [`REMOTE_WAKES`] wakes from other threads.
fn builder() -> compio::runtime::RuntimeBuilder {
    let mut proactor = compio::driver::ProactorBuilder::new();
    proactor
        .buffer_pool_size(std::num::NonZero::new(super::io::POOL_BUFFERS).expect("not zero"))
        .buffer_pool_buffer_len(super::io::POOL_BUFFER_LEN);
    let mut builder = compio::runtime::Runtime::builder();
    builder
        .with_proactor(proactor)
        .sync_queue_size(REMOTE_WAKES);
    builder
}

/// The runtime `builder` builds.
///
/// # Panics
///
/// If the runtime can't start.
fn build(builder: &compio::runtime::RuntimeBuilder) -> compio::runtime::Runtime {
    match builder.build() {
        Ok(runtime) => runtime,
        Err(error) => panic!("cannot start a compio runtime: {error}"), // coverage: unreachable (the compio runtime fails to start)
    }
}

/// Runs `future` on `runtime` until it ends. Wakes from other threads end
/// before the runtime is dropped.
fn run<F: Future>(runtime: &compio::runtime::Runtime, future: F) -> F::Output {
    let gate = wake_gate::open();
    let output = {
        let future = std::pin::pin!(async {
            // Detached: it ends with the runtime. (Cancelling it while a
            // panic unwinds through `block_on` aborts in compio.)
            spawn(gate.wake_listed()).detach();
            future.await
        });
        runtime.block_on(ticks::TickWhileHot::new(runtime, future))
    };
    runtime.block_on(gate.drain());
    output
}

/// Whether a compio runtime runs on this thread.
#[cfg(feature = "server")]
pub(crate) fn in_runtime() -> bool {
    compio::runtime::Runtime::try_current().is_some()
}

/// Runs `future` as a task on this slot.
///
/// The task is cancelled when the handle is dropped, unless it was
/// [detached](JoinHandle::detach).
pub fn spawn<F: Future + 'static>(future: F) -> JoinHandle<F::Output> {
    JoinHandle {
        task: Some(compio::runtime::spawn(future)),
    }
}

/// Owns a spawned task: await it for its output, drop it to cancel it.
#[derive(Debug)]
#[must_use = "dropping a JoinHandle cancels the task; call detach() to keep it running"]
pub struct JoinHandle<T> {
    /// `None` once the output was taken or the task detached.
    task: Option<compio::runtime::JoinHandle<T>>,
}

impl<T> JoinHandle<T> {
    /// Lets the task run on by itself; its output is dropped.
    pub fn detach(mut self) {
        if let Some(task) = self.task.take() {
            task.detach();
        }
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = Result<T, JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let Some(task) = self.task.as_mut() else {
            panic!("JoinHandle polled after it completed");
        };
        let output = ready!(Pin::new(task).poll(cx));
        self.task = None;
        Poll::Ready(output.map_err(|error| match error {
            compio::runtime::JoinError::Cancelled => JoinError::Cancelled,
            // Anything else means the task did not finish normally.
            _ => JoinError::Panicked,
        }))
    }
}

/// The time now, on the monotonic clock.
pub fn now() -> Instant {
    Instant::now()
}

/// The wall-clock time now. compio-sim interposes `SystemTime::now` on
/// Linux, so a simulated run sees its own clock.
pub(crate) fn system_time() -> std::time::SystemTime {
    std::time::SystemTime::now()
}

/// A deadline at least this far off means "never" (it is what
/// `Duration::MAX` timeouts become): no timer is armed for it.
const NEVER: Duration = Duration::from_secs(50 * 365 * 24 * 60 * 60);

/// What to arm for `deadline`, seen at `now`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Arm {
    /// Nothing: the deadline never comes.
    Never,
    /// A timer for this instant, at most [`LONGEST_TIMER`](crate::util::LONGEST_TIMER) after `now`; the
    /// deadline itself when it is that close.
    Until(Instant),
}

fn arm(now: Instant, deadline: Instant) -> Arm {
    match deadline.checked_duration_since(now) {
        Some(left) if left >= NEVER => Arm::Never,
        Some(left) if left > crate::util::LONGEST_TIMER => {
            Arm::Until(now + crate::util::LONGEST_TIMER)
        }
        _ => Arm::Until(deadline),
    }
}

/// Completes after `duration`; never, for a duration of 50 years or more.
pub async fn sleep(duration: Duration) {
    sleep_until(crate::util::later(now(), duration)).await;
}

/// Completes at `deadline` (at once if it has passed); never, for a
/// deadline 50 years or more off.
pub async fn sleep_until(deadline: Instant) {
    // `grpc.timer`: under compio-sim a fault rule can make the timer late.
    // `sleep` comes here too.
    #[cfg(compio_sim)]
    let deadline = crate::util::later(deadline, super::sim::fault::timer_delay());
    loop {
        match arm(now(), deadline) {
            Arm::Never => std::future::pending::<()>().await,
            Arm::Until(step) => {
                compio::time::sleep_until(step).await;
                if step >= deadline {
                    return;
                } // coverage: unreachable (a deadline over a year away)
            }
        }
    }
}

/// `future`'s output, or [`Elapsed`] if `duration` passes first.
pub async fn timeout<F: Future>(duration: Duration, future: F) -> Result<F::Output, Elapsed> {
    timeout_at(crate::util::later(now(), duration), future).await
}

/// `future`'s output, or [`Elapsed`] if `deadline` comes first. A deadline
/// 50 years or more off never comes.
pub async fn timeout_at<F: Future>(deadline: Instant, future: F) -> Result<F::Output, Elapsed> {
    // `grpc.timer`, as for `sleep_until`. `timeout` comes here too.
    #[cfg(compio_sim)]
    let deadline = crate::util::later(deadline, super::sim::fault::timer_delay());
    let mut future = std::pin::pin!(future);
    loop {
        match arm(now(), deadline) {
            Arm::Never => return Ok(future.await),
            Arm::Until(step) => match compio::time::timeout_at(step, future.as_mut()).await {
                Ok(output) => return Ok(output),
                Err(_) if step >= deadline => return Err(Elapsed),
                Err(_) => {} // coverage: unreachable (a deadline over a year away)
            },
        }
    }
}

/// Gives the other ready tasks a turn before going on.
pub async fn yield_now() {
    YieldOnce(false).await;
}

/// Pending once (asking to be polled again), then ready.
struct YieldOnce(bool);

impl Future for YieldOnce {
    type Output = ();

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0 {
            return Poll::Ready(());
        }
        self.0 = true;
        cx.waker().wake_by_ref();
        Poll::Pending
    }
}

mod tcp;
mod ticks;
mod wake_gate;
pub use tcp::*;
#[cfg(feature = "server")]
pub(crate) use wake_gate::wake_all;
pub use wake_gate::{RemoteWaker, remote_waker};

/// A UDP socket on this slot; the simulated machine's on compio-sim.
#[derive(Debug)]
pub struct UdpSocket(compio::net::UdpSocket);

impl UdpSocket {
    /// A socket bound to `addr` (port 0 for any free port).
    pub async fn bind(addr: SocketAddr) -> io::Result<Self> {
        compio::net::UdpSocket::bind(addr).await.map(UdpSocket)
    }

    /// Sends `data` to `to` as one datagram; how many bytes went.
    pub async fn send_to(&self, data: Vec<u8>, to: SocketAddr) -> io::Result<usize> {
        let compio::BufResult(sent, _) = self.0.send_to(data, to).await;
        sent
    }

    /// Waits for the next datagram, keeping at most `max` of its bytes:
    /// the bytes and who sent them.
    pub async fn recv_from(&self, max: usize) -> io::Result<(Vec<u8>, SocketAddr)> {
        let compio::BufResult(received, buffer) = self.0.recv_from(Vec::with_capacity(max)).await;
        let (_, from) = received?;
        Ok((buffer, from))
    }

    /// The address the socket is bound to.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.0.local_addr()
    }
}

/// The addresses of `host`, each with `port`. The lookup (`getaddrinfo`)
/// runs on compio's blocking pool, not on the slot.
pub async fn lookup_host(host: &str, port: u16) -> io::Result<Vec<SocketAddr>> {
    use compio::net::ToSocketAddrsAsync;
    let addrs = (host, port).to_socket_addrs_async().await?;
    Ok(addrs.collect())
}

/// A pseudo-random number for jitter and load balancing; never for
/// anything that must be unpredictable.
///
/// xorshift64* per thread, seeded from the process's random hasher keys.
/// Inside a compio-sim run it is the run's generator, so each draw is in the
/// run's trace.
pub fn random_u64() -> u64 {
    #[cfg(compio_sim)]
    if compio_sim::is_simulation() {
        return compio_sim::rand::u64();
    }
    thread_local! {
        static STATE: Cell<u64> = Cell::new(seed());
    }
    fn seed() -> u64 {
        use std::hash::BuildHasher;
        // Xorshift must not start at zero.
        std::collections::hash_map::RandomState::new().hash_one(0x5eed_u32) | 1
    }
    STATE.with(|state| {
        let mut x = state.get();
        x ^= x >> 12;
        x ^= x << 25;
        x ^= x >> 27;
        state.set(x);
        x.wrapping_mul(0x2545_f491_4f6c_dd1d)
    })
}

#[cfg(test)]
mod tests;
