//! Wakes from other threads that a runtime waits out before it is dropped.
//!
//! A task on one runtime can be woken from another thread: a server slot
//! telling whoever awaits its [`SlotsHandle`](crate::server::SlotsHandle) it
//! stopped, a shutdown reaching the slots, a job handed to another slot, a
//! call cancelled from elsewhere. That wake can still be running on the
//! other thread after the woken task has finished and the runtime is being
//! dropped, and compio-executor 0.1.4 then frees state the wake still reads
//! (compio's half of the bug: grpc-compio #211). So each runtime
//! [`block_on`](super::block_on) makes has a gate. Wakers handed to other
//! threads go through it, and before the runtime is dropped it closes the
//! gate and waits for the wakes going through it. A wake that comes later
//! is dropped: nothing would run its task.

use std::cell::RefCell;
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::task::{Wake, Waker};

thread_local! {
    /// The gate of the runtime `block_on` runs on this thread, if any.
    static GATE: RefCell<Option<Arc<Gate>>> = const { RefCell::new(None) };
}

/// Spins this many times before yielding the thread, while a wake is in
/// flight: a wake is a queue push and a notify, microseconds at most, but
/// the waking thread may have been preempted.
const SPINS: u32 = 64;

#[derive(Default)]
struct Gate {
    closed: AtomicBool,
    /// Wakes going through the gate right now.
    waking: AtomicUsize,
}

impl Gate {
    /// Closes the gate and says whether wakes are still going through it.
    fn close(&self) -> bool {
        // With `Gated::wake_by_ref`, a Dekker pair (both SeqCst): either
        // this sees a wake counted and waits for it, or the wake sees the
        // gate closed and stays out.
        self.closed.store(true, Ordering::SeqCst);
        self.busy()
    }

    fn busy(&self) -> bool {
        self.waking.load(Ordering::SeqCst) != 0
    }
}

/// A waker that goes through its runtime's gate.
struct Gated {
    waker: Waker,
    gate: Arc<Gate>,
}

impl Wake for Gated {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.gate.waking.fetch_add(1, Ordering::SeqCst);
        if !self.gate.closed.load(Ordering::SeqCst) {
            if std::thread::panicking() {
                wake_from_another_thread(&self.waker, &self.gate);
            } else {
                self.waker.wake_by_ref();
            }
        }
        // Release: the runtime's load orders this whole wake before the
        // runtime is dropped.
        self.gate.waking.fetch_sub(1, Ordering::Release);
    }
}

/// Wakes `waker` from a new thread, counted by `gate` until it is done.
///
/// For a wake made while the thread unwinds a panic (a destructor that
/// tells another slot it stopped): compio-executor 0.1.4 aborts the process
/// when a wake from another thread runs during an unwind (its
/// `panic_guard`), so a thread that isn't unwinding makes it.
fn wake_from_another_thread(waker: &Waker, gate: &Arc<Gate>) {
    gate.waking.fetch_add(1, Ordering::SeqCst);
    let (waker, gate) = (waker.clone(), gate.clone());
    let waking = std::thread::Builder::new()
        .name("grpc-compio-wake".into())
        .spawn(move || {
            waker.wake();
            gate.waking.fetch_sub(1, Ordering::Release);
        });
    // Without a thread the wake is lost: its task would never run. Abort as
    // compio would have, saying why.
    // coverage: unreachable (os: a thread fails to start)
    if let Err(error) = waking {
        tracing::error!(%error, "no thread to wake a task from during a panic: aborting");
        std::process::abort();
    }
}

/// `waker`, for another thread to wake: through the gate of this thread's
/// runtime when [`block_on`](super::block_on) made it, else as it is.
pub(crate) fn remote_waker(waker: &Waker) -> Waker {
    GATE.with(|gate| match &*gate.borrow() {
        Some(gate) => Waker::from(Arc::new(Gated {
            waker: waker.clone(),
            gate: gate.clone(),
        })),
        // Not a runtime grpc-compio started: no gate to go through.
        None => waker.clone(),
    })
}

/// Wakes tasks of other threads, from code that may run while this thread
/// panics (a `Drop`).
///
/// compio-executor 0.1.4 aborts the process when a panicking thread wakes
/// another thread's task. So then a thread of its own wakes them. Under
/// compio-sim, which has no other threads, nothing does: the panic has failed
/// the seed.
#[cfg(feature = "server")]
pub(crate) fn wake_all(wakers: impl IntoIterator<Item = Waker>) {
    if !std::thread::panicking() {
        for waker in wakers {
            waker.wake();
        }
        return;
    }
    let wakers: Vec<Waker> = wakers.into_iter().collect();
    if cfg!(compio_sim) || wakers.is_empty() {
        return;
    }
    let waking = std::thread::Builder::new()
        .name("grpc-compio-wake".to_owned())
        .spawn(move || wakers.into_iter().map(Waker::wake).count());
    if let Ok(waking) = waking {
        let _ = waking.join();
    } // coverage: unreachable (os: a thread fails to start)
}

/// A task's waker for another thread to wake ([`remote_waker`]), kept as
/// long as the task's waker stays the same, so a task polled again and
/// again doesn't make a new one each time.
pub(crate) struct RemoteWaker {
    task: Waker,
    remote: Waker,
}

impl RemoteWaker {
    /// Stores `waker`, for another thread to wake, in `slot`: what is there
    /// stays when it wakes the same task.
    pub(crate) fn store(slot: &mut Option<Self>, waker: &Waker) {
        if !slot.as_ref().is_some_and(|kept| kept.task.will_wake(waker)) {
            *slot = Some(RemoteWaker {
                task: waker.clone(),
                remote: remote_waker(waker),
            });
        }
    }

    /// The waker for the other thread.
    pub(crate) fn waker(&self) -> &Waker {
        &self.remote
    }
}

impl fmt::Debug for RemoteWaker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteWaker").finish_non_exhaustive()
    }
}

/// Opens a gate for the runtime about to run on this thread.
pub(super) fn open() -> Closer {
    let gate = Arc::new(Gate::default());
    let outer = GATE.with(|slot| slot.borrow_mut().replace(gate.clone()));
    Closer { gate, outer }
}

/// Closes a runtime's gate. [`drain`](Self::drain) does it on the runtime,
/// which keeps running its tasks meanwhile; dropping it undrained (the
/// runtime's future panicked) does it on the bare thread.
pub(super) struct Closer {
    gate: Arc<Gate>,
    /// The gate of the runtime this one runs inside of, put back on drop.
    outer: Option<Arc<Gate>>,
}

impl Closer {
    /// Closes the gate and waits for the wakes going through it, to be run
    /// on the runtime: while a wake waits for room in the runtime's queue
    /// of remote wakes (bounded in compio-executor 0.1.4), the runtime
    /// keeps draining it.
    pub(super) async fn drain(&self) {
        let mut spins = 0;
        if !self.gate.close() {
            return;
        }
        while self.gate.busy() {
            pause(&mut spins);
            super::yield_now().await;
        }
    }
}

impl Drop for Closer {
    fn drop(&mut self) {
        let mut spins = 0;
        if self.gate.close() {
            // coverage: unreachable (race: the runtime's future panicked while another thread was waking one of its tasks)
            while self.gate.busy() {
                pause(&mut spins);
            }
        }
        let outer = self.outer.take();
        // The thread may be exiting: its thread-locals may be gone.
        let _ = GATE.try_with(|slot| *slot.borrow_mut() = outer);
    }
}

/// Waits a moment for a wake in flight: spins at first, then yields the
/// thread, so a waking thread that was preempted gets to run.
fn pause(spins: &mut u32) {
    if *spins < SPINS {
        *spins += 1;
        std::hint::spin_loop();
    } else {
        std::thread::yield_now();
    }
}

#[cfg(test)]
#[path = "wake_gate_tests.rs"]
mod tests;
