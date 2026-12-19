//! Out-of-band load reports on the client: one `StreamCoreMetrics` stream
//! per server, shared by every listener.
//!
//! [`OobState`] decides, without I/O, when a stream should be open and at
//! what interval; a driver task carries that out and hands reports to the
//! listeners.

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::fmt;
use std::future::{Future, poll_fn};
use std::pin::pin;
use std::rc::{Rc, Weak};
use std::task::{Poll, Waker};
use std::time::{Duration, Instant};

use grpc_compio::client::GrpcService;
use grpc_compio::{Code, rt};

use crate::pb::{OpenRcaServiceClient, OrcaLoadReport, OrcaLoadReportRequest};

/// The first wait before reopening a stream that failed.
const INITIAL_BACKOFF: Duration = Duration::from_secs(1);
/// How much each failure in a row lengthens the wait.
const BACKOFF_MULTIPLIER: f64 = 1.6;
/// The longest wait.
const MAX_BACKOFF: Duration = Duration::from_secs(120);
/// How far a wait is randomly moved either way, as a fraction.
const JITTER: f64 = 0.2;

/// What the driver should do next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Step {
    /// No one is listening: close any stream and stop.
    Stop,
    /// Open a stream that asks for this interval.
    Open(Duration),
    /// Nothing to do until a listener comes or goes, or until the deadline.
    Wait(Option<Instant>),
}

/// The control state of one server's out-of-band stream.
#[derive(Debug, Default)]
pub(crate) struct OobState {
    /// The interval each listener asked for, by listener id.
    intervals: BTreeMap<u64, Duration>,
    /// The interval of the stream that is open, if one is.
    open: Option<Duration>,
    /// The server said it doesn't serve the stream: never ask again.
    unimplemented: bool,
    /// When a failed stream may be reopened.
    retry_at: Option<Instant>,
    /// Failures in a row since the last report.
    failures: u32,
}

impl OobState {
    pub(crate) fn add(&mut self, id: u64, interval: Duration) {
        self.intervals.insert(id, interval);
    }

    pub(crate) fn remove(&mut self, id: u64) {
        self.intervals.remove(&id);
    }

    /// The interval to ask for: the shortest any listener wants.
    pub(crate) fn wanted(&self) -> Option<Duration> {
        self.intervals.values().min().copied()
    }

    /// Whether the open stream no longer matches what the listeners want,
    /// so it should be closed (and maybe reopened).
    pub(crate) fn should_close(&self) -> bool {
        self.open.is_some() && self.open != self.wanted()
    }

    /// What to do next, with no stream open.
    pub(crate) fn next(&mut self, now: Instant) -> Step {
        let Some(wanted) = self.wanted() else {
            return Step::Stop;
        };
        if self.unimplemented {
            return Step::Wait(None);
        }
        if let Some(at) = self.retry_at.filter(|at| *at > now) {
            return Step::Wait(Some(at));
        }
        self.retry_at = None;
        self.open = Some(wanted);
        Step::Open(wanted)
    }

    /// The open stream delivered a report.
    pub(crate) fn on_report(&mut self) {
        self.failures = 0;
    }

    /// The driver closed the open stream because [`should_close`] said so.
    ///
    /// [`should_close`]: OobState::should_close
    pub(crate) fn on_closed(&mut self) {
        self.open = None;
    }

    /// The open stream ended with `code`. Unless the server doesn't serve
    /// it, it is reopened: straight away if it delivered a report,
    /// otherwise after a backoff that grows with each failure in a row.
    /// `jitter` is a random number in `[0, 1)`.
    pub(crate) fn on_ended(&mut self, code: Code, received: bool, now: Instant, jitter: f64) {
        self.open = None;
        if code == Code::Unimplemented {
            self.unimplemented = true;
            return;
        }
        if received {
            self.failures = 0;
            return;
        }
        let backoff = backoff(self.failures, jitter);
        self.failures = self.failures.saturating_add(1);
        self.retry_at = Some(now + backoff);
    }
}

/// The wait after `failures` failures in a row, moved by up to [`JITTER`]
/// either way.
fn backoff(failures: u32, jitter: f64) -> Duration {
    let base = INITIAL_BACKOFF.as_secs_f64() * BACKOFF_MULTIPLIER.powi(failures.min(64) as i32);
    let base = base.min(MAX_BACKOFF.as_secs_f64());
    Duration::from_secs_f64(base * (1.0 + JITTER * (2.0 * jitter - 1.0)))
}

type Listener = Rc<dyn Fn(&OrcaLoadReport)>;

/// What the watcher, its listeners' handles and its driver share.
#[derive(Default)]
struct Inner {
    state: RefCell<OobState>,
    listeners: RefCell<BTreeMap<u64, Listener>>,
    next_id: Cell<u64>,
    /// A listener came or went since the driver last looked.
    changed: Cell<bool>,
    driver: RefCell<Option<Waker>>,
    /// Whether a driver task is running.
    running: Cell<bool>,
    task: RefCell<Option<rt::JoinHandle<()>>>,
}

impl Inner {
    fn notify(&self) {
        self.changed.set(true);
        if let Some(waker) = self.driver.borrow_mut().take() {
            waker.wake();
        }
    }

    /// Resolves once a listener has come or gone.
    async fn changed(&self) {
        poll_fn(|cx| {
            if self.changed.replace(false) {
                return Poll::Ready(());
            }
            *self.driver.borrow_mut() = Some(cx.waker().clone());
            Poll::Pending
        })
        .await;
    }

    fn deliver(&self, report: &OrcaLoadReport) {
        let listeners: Vec<Listener> = self.listeners.borrow().values().cloned().collect();
        for listener in listeners {
            listener(report);
        }
    }
}

/// Keeps a `StreamCoreMetrics` stream open to one server while anyone
/// listens, and hands every report to every listener.
///
/// Each listener asks for an interval; the stream asks the server for the
/// shortest of them and is reopened when that changes. A stream that fails
/// is reopened after a backoff (straight away if it had delivered a
/// report), unless the server answers `UNIMPLEMENTED`, after which the
/// watcher stops asking. The stream closes when the last listener goes,
/// and the watcher's task stops when the watcher is dropped.
///
/// It lives on the core that made it, like the channel it uses.
///
/// ```no_run
/// use std::time::Duration;
///
/// use grpc_compio::client::Endpoint;
/// use grpc_compio_orca::client::OobWatcher;
///
/// let channel = Endpoint::from_static("http://[::1]:50051").connect_lazy();
/// let watcher = OobWatcher::new(channel);
/// let listener = watcher.register(Duration::from_secs(10), |report| {
///     println!("cpu at {}", report.cpu_utilization);
/// });
/// // ... reports arrive until `listener` (or `watcher`) is dropped.
/// # drop(listener);
/// ```
pub struct OobWatcher<T> {
    inner: Rc<Inner>,
    client: OpenRcaServiceClient<T>,
}

impl<T: GrpcService> OobWatcher<T> {
    /// A watcher of the server behind `channel`. Nothing is sent until a
    /// listener registers.
    pub fn new(channel: T) -> Self {
        Self::from_client(OpenRcaServiceClient::new(channel))
    }

    /// A watcher that uses `client`, as configured.
    pub fn from_client(client: OpenRcaServiceClient<T>) -> Self {
        OobWatcher {
            inner: Rc::default(),
            client,
        }
    }

    /// Calls `listener` with every report, at `interval` or more often
    /// (when another listener wants it so), until the returned handle is
    /// dropped. The server may also raise the interval to its minimum.
    pub fn register(
        &self,
        interval: Duration,
        listener: impl Fn(&OrcaLoadReport) + 'static,
    ) -> OobListener {
        let id = self.inner.next_id.get();
        self.inner.next_id.set(id + 1);
        self.inner
            .listeners
            .borrow_mut()
            .insert(id, Rc::new(listener));
        self.inner.state.borrow_mut().add(id, interval);
        self.inner.notify();
        if !self.inner.running.replace(true) {
            let task = rt::spawn(drive(Rc::clone(&self.inner), self.client.clone()));
            *self.inner.task.borrow_mut() = Some(task);
        }
        OobListener {
            inner: Rc::downgrade(&self.inner),
            id,
        }
    }
}

impl<T> Drop for OobWatcher<T> {
    fn drop(&mut self) {
        // Cancels the driver, which holds the only other strong reference.
        let task = self.inner.task.borrow_mut().take();
        drop(task);
    }
}

impl<T> fmt::Debug for OobWatcher<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OobWatcher")
            .field("listeners", &self.inner.listeners.borrow().len())
            .field("interval", &self.inner.state.borrow().wanted())
            .finish_non_exhaustive()
    }
}

/// A listener registered with [`OobWatcher::register`]. Dropping it
/// unregisters the listener.
pub struct OobListener {
    inner: Weak<Inner>,
    id: u64,
}

impl Drop for OobListener {
    fn drop(&mut self) {
        let Some(inner) = self.inner.upgrade() else {
            return;
        };
        inner.state.borrow_mut().remove(self.id);
        let listener = inner.listeners.borrow_mut().remove(&self.id);
        inner.notify();
        // Dropped after the borrows end, in case it owns something that
        // reaches back here.
        drop(listener);
    }
}

impl fmt::Debug for OobListener {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OobListener")
            .field("id", &self.id)
            .finish_non_exhaustive()
    }
}

/// Runs `inner`'s state machine until no one listens.
async fn drive<T: GrpcService>(inner: Rc<Inner>, client: OpenRcaServiceClient<T>) {
    loop {
        let step = inner.state.borrow_mut().next(rt::now());
        match step {
            Step::Stop => break,
            Step::Wait(deadline) => match deadline {
                Some(deadline) => {
                    let _ = either(inner.changed(), rt::sleep_until(deadline)).await;
                }
                None => inner.changed().await,
            },
            Step::Open(interval) => stream(&inner, &client, interval).await,
        }
    }
    inner.running.set(false);
}

/// Opens a stream at `interval` and delivers its reports until it ends or
/// the listeners want another interval.
async fn stream<T: GrpcService>(
    inner: &Inner,
    client: &OpenRcaServiceClient<T>,
    interval: Duration,
) {
    let request = OrcaLoadReportRequest {
        report_interval: interval.try_into().ok(),
        request_cost_names: Vec::new(),
    };
    let mut received = false;
    let mut stream = match client.stream_core_metrics(request).await {
        Ok(response) => response.into_inner(),
        Err(status) => {
            ended(inner, status.code(), received);
            return;
        }
    };
    loop {
        match either(stream.message(), inner.changed()).await {
            Either::Left(Ok(Some(report))) => {
                received = true;
                inner.state.borrow_mut().on_report();
                inner.deliver(&report);
            }
            Either::Left(Ok(None)) => return ended(inner, Code::Ok, received),
            Either::Left(Err(status)) => return ended(inner, status.code(), received),
            Either::Right(()) => {
                if inner.state.borrow().should_close() {
                    inner.state.borrow_mut().on_closed();
                    return;
                }
            }
        }
    }
}

fn ended(inner: &Inner, code: Code, received: bool) {
    // A uniform number in [0, 1) from the top 53 bits.
    let jitter = (rt::random_u64() >> 11) as f64 / (1u64 << 53) as f64;
    inner
        .state
        .borrow_mut()
        .on_ended(code, received, rt::now(), jitter);
}

enum Either<A, B> {
    Left(A),
    Right(B),
}

/// Whichever of `a` and `b` finishes first; `a` wins a tie.
async fn either<A: Future, B: Future>(a: A, b: B) -> Either<A::Output, B::Output> {
    let mut a = pin!(a);
    let mut b = pin!(b);
    poll_fn(|cx| {
        if let Poll::Ready(out) = a.as_mut().poll(cx) {
            return Poll::Ready(Either::Left(out));
        }
        if let Poll::Ready(out) = b.as_mut().poll(cx) {
            return Poll::Ready(Either::Right(out));
        }
        Poll::Pending
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;

    const S: Duration = Duration::from_secs(1);

    #[test]
    fn opens_at_the_shortest_interval_and_stops_when_empty() {
        let now = Instant::now();
        let mut state = OobState::default();
        assert_eq!(state.next(now), Step::Stop);

        state.add(1, 10 * S);
        assert_eq!(state.next(now), Step::Open(10 * S));
        assert!(!state.should_close());

        // A shorter interval: close and reopen at it.
        state.add(2, 3 * S);
        assert!(state.should_close());
        state.on_closed();
        assert_eq!(state.next(now), Step::Open(3 * S));

        // A longer one changes nothing.
        state.add(3, 20 * S);
        assert!(!state.should_close());

        // The shortest goes: back to the next shortest.
        state.remove(2);
        assert!(state.should_close());
        state.on_closed();
        assert_eq!(state.next(now), Step::Open(10 * S));

        state.remove(1);
        state.remove(3);
        assert!(state.should_close());
        state.on_closed();
        assert_eq!(state.next(now), Step::Stop);
    }

    #[test]
    fn failures_back_off_and_a_report_resets() {
        let start = Instant::now();
        let mut state = OobState::default();
        state.add(1, S);
        assert_eq!(state.next(start), Step::Open(S));

        // Jitter 0.5 is no jitter: 1s, 1.6s, 2.56s, ...
        state.on_ended(Code::Unavailable, false, start, 0.5);
        assert_eq!(state.next(start), Step::Wait(Some(start + S)));
        let t1 = start + S;
        assert_eq!(state.next(t1), Step::Open(S));
        state.on_ended(Code::Unavailable, false, t1, 0.5);
        assert_eq!(
            state.next(t1),
            Step::Wait(Some(t1 + Duration::from_millis(1600)))
        );
        let t2 = t1 + Duration::from_millis(1600);
        assert_eq!(state.next(t2), Step::Open(S));

        // It delivered, then ended: reopen straight away, backoff reset.
        state.on_report();
        state.on_ended(Code::Ok, true, t2, 0.5);
        assert_eq!(state.next(t2), Step::Open(S));
        state.on_ended(Code::Internal, false, t2, 0.5);
        assert_eq!(state.next(t2), Step::Wait(Some(t2 + S)));
    }

    #[test]
    fn unimplemented_stops_asking() {
        let now = Instant::now();
        let mut state = OobState::default();
        state.add(1, S);
        assert_eq!(state.next(now), Step::Open(S));
        state.on_ended(Code::Unimplemented, false, now, 0.5);
        assert_eq!(state.next(now + 1000 * S), Step::Wait(None));
        state.add(2, S / 2);
        assert_eq!(state.next(now), Step::Wait(None));
        state.remove(1);
        state.remove(2);
        assert_eq!(state.next(now), Step::Stop);
    }

    #[test]
    fn backoff_grows_to_its_cap_with_jitter() {
        assert_eq!(backoff(0, 0.5), S);
        assert_eq!(backoff(0, 0.0), Duration::from_millis(800));
        assert_eq!(backoff(1, 0.5), Duration::from_millis(1600));
        assert_eq!(backoff(30, 0.5), MAX_BACKOFF);
        assert!(backoff(u32::MAX, 0.999_999) <= MAX_BACKOFF.mul_f64(1.2));
    }
}
