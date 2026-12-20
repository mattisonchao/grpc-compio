//! The seeded single-thread executor.

use std::cell::{Cell, RefCell};
use std::future::Future;
use std::net::{IpAddr, Ipv4Addr};
use std::pin::Pin;
use std::rc::Rc;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Wake, Waker};
use std::time::{Duration, Instant};

use super::Config;
use super::net::Net;
use super::rng::Rng;
use super::time::Timers;
use crate::rt::JoinError;

/// Polls without the clock moving before the run fails as a livelock: some
/// task keeps waking itself instead of waiting for something.
const MAX_STEPS_WITHOUT_TIME: u64 = 5_000_000;

/// The host of tasks spawned without one.
pub(crate) const DEFAULT_HOST: IpAddr = IpAddr::V4(Ipv4Addr::LOCALHOST);

thread_local! {
    static CURRENT: RefCell<Option<Rc<Sim>>> = const { RefCell::new(None) };
}

/// Makes `sim` the current simulation while `f` runs.
pub(crate) fn enter<R>(sim: &Rc<Sim>, f: impl FnOnce() -> R) -> R {
    struct Reset(Option<Rc<Sim>>);
    impl Drop for Reset {
        fn drop(&mut self) {
            let previous = self.0.take();
            CURRENT.with(|c| *c.borrow_mut() = previous);
        }
    }
    let previous = CURRENT.with(|c| c.borrow_mut().replace(sim.clone()));
    assert!(
        previous.is_none(),
        "a grpc-compio simulation can't run inside another"
    );
    let _reset = Reset(previous);
    f()
}

/// Runs `f` with the current simulation.
pub(crate) fn with<R>(f: impl FnOnce(&Rc<Sim>) -> R) -> R {
    CURRENT.with(|c| {
        let sim = c.borrow();
        let sim = sim
            .as_ref()
            .expect("not inside a grpc-compio simulation (use rt::test or sim::run)");
        f(sim)
    })
}

type BoxFuture = Pin<Box<dyn Future<Output = ()>>>;

struct Slot {
    generation: u64,
    /// Taken out while the task is being polled.
    future: Option<BoxFuture>,
    host: IpAddr,
    /// In the run queue already.
    queued: bool,
    /// Cancelled while it was being polled: drop it once the poll returns.
    cancelled: bool,
}

/// A wakeup for the task in `index` at `generation`; stale ones are ignored.
struct TaskWaker {
    index: usize,
    generation: u64,
    woken: Arc<Mutex<Vec<(usize, u64)>>>,
}

impl Wake for TaskWaker {
    fn wake(self: Arc<Self>) {
        self.wake_by_ref();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.woken
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((self.index, self.generation));
    }
}

/// One simulation run.
pub(crate) struct Sim {
    pub(crate) seed: u64,
    pub(crate) config: Config,
    pub(crate) rng: RefCell<Rng>,
    /// Real time when the run started; `now()` is this plus `clock`.
    pub(crate) start: Instant,
    pub(crate) clock: Cell<Duration>,
    pub(crate) timers: RefCell<Timers>,
    pub(crate) net: RefCell<Net>,
    slots: RefCell<Vec<Option<Slot>>>,
    free: RefCell<Vec<usize>>,
    next_generation: Cell<u64>,
    woken: Arc<Mutex<Vec<(usize, u64)>>>,
    runnable: RefCell<Vec<(usize, u64)>>,
    current_host: Cell<IpAddr>,
}

impl Sim {
    pub(crate) fn new(seed: u64, config: Config) -> Self {
        Sim {
            seed,
            config,
            rng: RefCell::new(Rng::new(seed)),
            start: Instant::now(),
            clock: Cell::new(Duration::ZERO),
            timers: RefCell::new(Timers::default()),
            net: RefCell::new(Net::default()),
            slots: RefCell::new(Vec::new()),
            free: RefCell::new(Vec::new()),
            next_generation: Cell::new(0),
            woken: Arc::new(Mutex::new(Vec::new())),
            runnable: RefCell::new(Vec::new()),
            current_host: Cell::new(DEFAULT_HOST),
        }
    }

    /// The host of the task being polled.
    pub(crate) fn current_host(&self) -> IpAddr {
        self.current_host.get()
    }

    pub(crate) fn now(&self) -> Instant {
        self.start + self.clock.get()
    }

    pub(crate) fn spawn<F: Future + 'static>(
        &self,
        host: Option<IpAddr>,
        future: F,
    ) -> JoinHandle<F::Output> {
        let state = Rc::new(RefCell::new(JoinState {
            output: None,
            finished: false,
            waker: None,
        }));
        let task_state = state.clone();
        let task: BoxFuture = Box::pin(async move {
            let output = future.await;
            let waker = {
                let mut state = task_state.borrow_mut();
                state.output = Some(output);
                state.finished = true;
                state.waker.take()
            };
            if let Some(waker) = waker {
                waker.wake();
            }
        });
        let generation = self.next_generation.get();
        self.next_generation.set(generation + 1);
        let slot = Slot {
            generation,
            future: Some(task),
            host: host.unwrap_or(self.current_host.get()),
            queued: true,
            cancelled: false,
        };
        let index = match self.free.borrow_mut().pop() {
            Some(index) => {
                self.slots.borrow_mut()[index] = Some(slot);
                index
            }
            None => {
                let mut slots = self.slots.borrow_mut();
                slots.push(Some(slot));
                slots.len() - 1
            }
        };
        self.runnable.borrow_mut().push((index, generation));
        JoinHandle {
            state,
            task: Some((index, generation)),
        }
    }

    /// Drops the task in `index`, unless it has finished or been replaced.
    fn cancel(&self, index: usize, generation: u64) {
        let dropped = {
            let mut slots = self.slots.borrow_mut();
            match slots.get_mut(index) {
                Some(Some(slot)) if slot.generation == generation => {
                    if slot.future.is_none() {
                        // Being polled right now: drop it when the poll returns.
                        slot.cancelled = true;
                        None
                    } else {
                        let slot = slots[index].take();
                        self.free.borrow_mut().push(index);
                        slot
                    }
                }
                _ => None,
            }
        };
        // Drop outside the borrow: the future's destructors may spawn or cancel.
        drop(dropped);
    }

    /// Moves woken tasks into the run queue.
    fn collect_woken(&self) {
        let woken = std::mem::take(&mut *self.woken.lock().unwrap_or_else(|e| e.into_inner()));
        let mut slots = self.slots.borrow_mut();
        let mut runnable = self.runnable.borrow_mut();
        for (index, generation) in woken {
            if let Some(Some(slot)) = slots.get_mut(index)
                && slot.generation == generation
                && !slot.queued
            {
                slot.queued = true;
                runnable.push((index, generation));
            }
        }
    }

    /// Polls one runnable task, chosen by the seed. False when none is runnable.
    fn step(&self) -> bool {
        self.collect_woken();
        let picked = {
            let mut runnable = self.runnable.borrow_mut();
            if runnable.is_empty() {
                return false;
            }
            let i = self.rng.borrow_mut().below(runnable.len() as u64) as usize;
            runnable.swap_remove(i)
        };
        let (index, generation) = picked;
        let (mut future, host) = {
            let mut slots = self.slots.borrow_mut();
            let Some(Some(slot)) = slots.get_mut(index) else {
                return true;
            };
            if slot.generation != generation {
                return true;
            }
            slot.queued = false;
            let Some(future) = slot.future.take() else {
                return true;
            };
            (future, slot.host)
        };
        let waker = Waker::from(Arc::new(TaskWaker {
            index,
            generation,
            woken: self.woken.clone(),
        }));
        let previous_host = self.current_host.replace(host);
        let poll = future.as_mut().poll(&mut Context::from_waker(&waker));
        self.current_host.set(previous_host);
        let finished_or_cancelled = {
            let mut slots = self.slots.borrow_mut();
            let slot = slots[index].as_mut().expect("a polled task keeps its slot");
            if poll.is_ready() || slot.cancelled {
                slots[index] = None;
                self.free.borrow_mut().push(index);
                true
            } else {
                slot.future = Some(future);
                return true;
            }
        };
        debug_assert!(finished_or_cancelled);
        // `future` is dropped here, outside any borrow.
        true
    }

    /// Runs tasks until `main` finishes.
    pub(crate) fn block_on<F: Future + 'static>(&self, main: F) -> F::Output {
        let main = self.spawn(Some(DEFAULT_HOST), main);
        let mut steps_without_time = 0u64;
        loop {
            if main.state.borrow().finished {
                break;
            }
            if self.step() {
                steps_without_time += 1;
                assert!(
                    steps_without_time < MAX_STEPS_WITHOUT_TIME,
                    "simulation livelock: {MAX_STEPS_WITHOUT_TIME} polls without the clock moving (seed {})",
                    self.seed
                );
                continue;
            }
            // Nothing runnable: move the clock to the next timer.
            let next = self.timers.borrow_mut().next_deadline();
            let Some(next) = next else {
                panic!(
                    "simulation stalled: the main task is waiting and no task or timer can wake it (seed {})",
                    self.seed
                );
            };
            assert!(
                next <= self.config.time_limit,
                "simulation hung: virtual time passed {:?} (seed {})",
                self.config.time_limit,
                self.seed
            );
            if next > self.clock.get() {
                self.clock.set(next);
            }
            steps_without_time = 0;
            let due = self.timers.borrow_mut().take_due(self.clock.get());
            for waker in due {
                waker.wake();
            }
        }
        let output = main.state.borrow_mut().output.take();
        self.shutdown();
        output.expect("main finished with an output")
    }

    /// Drops every remaining task.
    pub(crate) fn shutdown(&self) {
        loop {
            let slot = {
                let mut slots = self.slots.borrow_mut();
                slots.iter_mut().find_map(Option::take)
            };
            match slot {
                Some(slot) => drop(slot),
                None => break,
            }
        }
        self.runnable.borrow_mut().clear();
    }
}

struct JoinState<T> {
    output: Option<T>,
    finished: bool,
    waker: Option<Waker>,
}

/// A handle to a spawned task. Dropping it cancels the task, as compio does.
#[must_use = "dropping a JoinHandle cancels the task; call detach() to keep it running"]
pub struct JoinHandle<T> {
    state: Rc<RefCell<JoinState<T>>>,
    task: Option<(usize, u64)>,
}

impl<T> std::fmt::Debug for JoinHandle<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JoinHandle")
            .field("finished", &self.state.borrow().finished)
            .finish()
    }
}

impl<T> JoinHandle<T> {
    /// Lets the task run to completion on its own.
    pub fn detach(mut self) {
        self.task = None;
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = Result<T, JoinError>;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let mut state = self.state.borrow_mut();
        if let Some(output) = state.output.take() {
            return Poll::Ready(Ok(output));
        }
        if state.finished {
            panic!("JoinHandle polled after completion");
        }
        state.waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl<T> Drop for JoinHandle<T> {
    fn drop(&mut self) {
        if let Some((index, generation)) = self.task.take()
            && !self.state.borrow().finished
        {
            // The simulation may be gone already when a handle outlives it.
            let _ = CURRENT.try_with(|c| {
                if let Some(sim) = c.borrow().as_ref() {
                    sim.cancel(index, generation);
                }
            });
        }
    }
}

/// Spawns `future` on the current simulated host.
pub fn spawn<F: Future + 'static>(future: F) -> JoinHandle<F::Output> {
    with(|sim| sim.spawn(None, future))
}

/// Runs `future` in a new simulation, with the seed from
/// `GRPC_COMPIO_SIM_SEED` (default 0).
pub fn block_on<F: Future + 'static>(future: F) -> F::Output {
    let seed = std::env::var("GRPC_COMPIO_SIM_SEED")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(0);
    super::run(seed, Config::default(), future)
}

/// Lets other tasks run once.
pub async fn yield_now() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}

/// Runs `f` with the current simulation, if there is one.
pub(crate) fn try_with<R>(f: impl FnOnce(&Rc<Sim>) -> R) -> Option<R> {
    CURRENT
        .try_with(|c| c.borrow().as_ref().map(f))
        .ok()
        .flatten()
}
