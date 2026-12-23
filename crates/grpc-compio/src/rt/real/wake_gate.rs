//! Wakes from other threads: gated, so a runtime waits them out before it is
//! dropped, and queued on our side, so a wake never waits for the woken
//! runtime.
//!
//! A task on one runtime can be woken from another thread: a server slot
//! telling whoever awaits its [`SlotsHandle`](crate::server::SlotsHandle) it
//! stopped, a shutdown reaching the slots, a job handed to another slot, a
//! call cancelled from elsewhere, or h2 waking a connection's task from the
//! slot a call was handed to. Two things go wrong with a bare compio waker:
//!
//! - The wake can still be running on the other thread after the woken task
//!   has finished and the runtime is being dropped, and compio-executor 0.1.4
//!   then frees state the wake still reads (compio's half of grpc-compio
//!   #211). So each runtime [`block_on`](super::block_on) makes has a gate.
//!   Wakers handed to other threads go through it, and before the runtime is
//!   dropped it closes the gate and waits for the wakes going through it. A
//!   wake that comes later is dropped: nothing would run its task.
//! - compio-executor 0.1.4 queues wakes from other threads in a bounded
//!   queue, and a wake that finds it full spins until the woken runtime
//!   drains it. A thread that wakes while holding a lock the woken runtime
//!   waits for (h2 wakes under its connection lock) then deadlocks both. So
//!   a wake from another thread doesn't wake the task: it puts the waker on
//!   the gate's list, which has no bound, and wakes the runtime's drainer
//!   task, which wakes the listed tasks from the runtime's own thread. The
//!   drainer is one task, so compio's queue holds at most one of our wakes.
//!   A wake from the runtime's own thread wakes the task directly.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::task::{Poll, Wake, Waker};

thread_local! {
    /// The gate of the runtime `block_on` runs on this thread, if any.
    static GATE: RefCell<Option<Arc<Gate>>> = const { RefCell::new(None) };
    /// The same gate, as an address to compare a waker's gate with.
    static HOME: Cell<*const Gate> = const { Cell::new(std::ptr::null()) };
}

/// Spins this many times before yielding the thread, while a wake is in
/// flight: a wake is a list push and a notify, microseconds at most, but
/// the waking thread may have been preempted.
const SPINS: u32 = 64;

#[derive(Default)]
struct Gate {
    closed: AtomicBool,
    /// Wakes going through the gate right now.
    waking: AtomicUsize,
    /// Tasks woken from other threads, for the drainer to wake.
    // Locked by any thread for a push or a take, never across a wake.
    woken: Mutex<Vec<Arc<Gated>>>,
    /// The drainer was woken and hasn't taken `woken` since.
    notified: AtomicBool,
    /// The drainer's waker, once it has run.
    drainer: OnceLock<Waker>,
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

    fn woken(&self) -> std::sync::MutexGuard<'_, Vec<Arc<Gated>>> {
        self.woken.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Whether this is the thread of the gate's runtime.
    fn is_home(self: &Arc<Self>) -> bool {
        HOME.try_with(|home| std::ptr::eq(home.get(), Arc::as_ptr(self)))
            .unwrap_or(false)
    }
}

/// A waker that goes through its runtime's gate.
struct Gated {
    waker: Waker,
    gate: Arc<Gate>,
    /// On the gate's list, not yet woken.
    listed: AtomicBool,
}

impl Wake for Gated {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        if self.gate.is_home() {
            // The runtime's own thread: compio's local queue has no bound.
            self.waker.wake_by_ref();
            return;
        }
        self.gate.waking.fetch_add(1, Ordering::SeqCst);
        if !self.gate.closed.load(Ordering::SeqCst) && !self.listed.swap(true, Ordering::AcqRel) {
            self.gate.woken().push(self.clone());
            if !self.gate.notified.swap(true, Ordering::AcqRel)
                && let Some(drainer) = self.gate.drainer.get()
            {
                if std::thread::panicking() {
                    wake_from_another_thread(drainer, &self.gate);
                } else {
                    // The one wake of ours in compio's queue.
                    drainer.wake_by_ref();
                }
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
///
/// Every waker a task leaves where another thread (another slot) wakes it
/// goes through here, or through [`RemoteWaker`]. Public for grpc-compio's
/// own crates (the health service's reporter wakes its pumps on every
/// slot); hidden and unstable, like the rest of `rt`.
pub fn remote_waker(waker: &Waker) -> Waker {
    GATE.with(|gate| match &*gate.borrow() {
        Some(gate) => Waker::from(Arc::new(Gated {
            waker: waker.clone(),
            gate: gate.clone(),
            listed: AtomicBool::new(false),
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
/// again doesn't make a new one each time. Hidden and unstable, as
/// [`remote_waker`] is.
pub struct RemoteWaker {
    task: Waker,
    remote: Waker,
}

impl RemoteWaker {
    /// Stores `waker`, for another thread to wake, in `slot`: what is there
    /// stays when it wakes the same task.
    pub fn store(slot: &mut Option<Self>, waker: &Waker) {
        if !slot.as_ref().is_some_and(|kept| kept.task.will_wake(waker)) {
            *slot = Some(RemoteWaker {
                task: waker.clone(),
                remote: remote_waker(waker),
            });
        }
    }

    /// The waker for the other thread.
    pub fn waker(&self) -> &Waker {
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
    let outer_home = HOME.with(|home| home.replace(Arc::as_ptr(&gate)));
    Closer {
        gate,
        outer,
        outer_home,
    }
}

/// Closes a runtime's gate. [`drain`](Self::drain) does it on the runtime,
/// which keeps running its tasks meanwhile; dropping it undrained (the
/// runtime's future panicked) does it on the bare thread.
pub(super) struct Closer {
    gate: Arc<Gate>,
    /// The gate of the runtime this one runs inside of, put back on drop.
    outer: Option<Arc<Gate>>,
    outer_home: *const Gate,
}

impl Closer {
    /// Wakes, from the runtime's thread, the tasks other threads woke; to
    /// be spawned on the runtime, for as long as it runs.
    pub(super) fn wake_listed(&self) -> impl std::future::Future<Output = ()> + use<> {
        let gate = self.gate.clone();
        std::future::poll_fn(move |cx| {
            // Before taking the list: a wake that lists a task after the
            // take sees `notified` clear and wakes this task again.
            let _ = gate.drainer.set(cx.waker().clone());
            gate.notified.store(false, Ordering::SeqCst);
            let woken = std::mem::take(&mut *gate.woken());
            for task in woken {
                task.listed.store(false, Ordering::Release);
                task.waker.wake_by_ref();
            }
            Poll::<()>::Pending
        })
    }

    /// Closes the gate and waits for the wakes going through it, to be run
    /// on the runtime; tasks still listed are not woken.
    pub(super) async fn drain(&self) {
        let mut spins = 0;
        if self.gate.close() {
            while self.gate.busy() {
                pause(&mut spins);
                super::yield_now().await;
            }
        }
        // Dropped here, on the runtime's thread.
        drop(std::mem::take(&mut *self.gate.woken()));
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
        drop(std::mem::take(&mut *self.gate.woken()));
        let outer = self.outer.take();
        // The thread may be exiting: its thread-locals may be gone.
        let _ = GATE.try_with(|slot| *slot.borrow_mut() = outer);
        let _ = HOME.try_with(|home| home.set(self.outer_home));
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
