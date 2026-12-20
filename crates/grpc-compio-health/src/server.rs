//! The reporter that owns the statuses and the per-core service that serves
//! them.
//!
//! All statuses sit in one table behind the [`HealthReporter`]. Every
//! effective change swaps in a new copy of the table and advances an epoch
//! counter. A core's [`HealthService`] keeps the copy it last saw and only
//! takes the lock again once the epoch moves, so `Check` and `List` are
//! normally lock-free.
//!
//! `Watch` calls park on their own core. The first one on a core starts a
//! small pump task that sleeps until the epoch moves and then wakes that
//! core's parked watchers, so an update from another thread costs one
//! cross-thread wakeup per core rather than one per watcher.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::future::poll_fn;
use std::pin::Pin;
use std::rc::{Rc, Weak};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock};
use std::task::{Context, Poll, Waker};

use futures_core::Stream;
use grpc_compio::server::NamedService;
use grpc_compio::{Request, Response, Status, rt};

use crate::ServingStatus;
use crate::pb::health_check_response::ServingStatus as Wire;
use crate::pb::health_server::{Health, HealthServer};
use crate::pb::{HealthCheckRequest, HealthCheckResponse, HealthListRequest, HealthListResponse};

/// `List` refuses to answer once more services than this are registered.
const LIST_LIMIT: usize = 100;

/// Builds a fresh [`HealthReporter`] together with a [`HealthServer`] that
/// serves it on the calling core.
///
/// Other cores get their own server from [`HealthReporter::service`].
pub fn health_reporter() -> (HealthReporter, HealthServer<HealthService>) {
    let reporter = HealthReporter::default();
    let server = reporter.service().into_server();
    (reporter, server)
}

type Table = HashMap<String, ServingStatus>;

struct State {
    table: Arc<Table>,
    /// Set by [`HealthReporter::shutdown`]; individual updates are dropped
    /// while it is set.
    paused: bool,
}

/// What every core shares.
struct Registry {
    state: RwLock<State>,
    /// Advanced, with `state` write-locked, on every effective change.
    epoch: AtomicU64,
    /// Pump tasks (at most one per core) waiting for the epoch to move.
    pumps: Mutex<Vec<Waker>>,
}

impl Registry {
    fn read(&self) -> std::sync::RwLockReadGuard<'_, State> {
        self.state.read().unwrap_or_else(PoisonError::into_inner)
    }

    /// Runs `edit` with the state write-locked. When it reports a change,
    /// the epoch advances and every waiting pump is woken.
    fn edit(&self, edit: impl FnOnce(&mut State) -> bool) {
        let mut state = self.state.write().unwrap_or_else(PoisonError::into_inner);
        if !edit(&mut state) {
            return;
        }
        self.epoch.fetch_add(1, Ordering::AcqRel);
        drop(state);

        let pumps = std::mem::take(&mut *self.pumps.lock().unwrap_or_else(PoisonError::into_inner));
        pumps.into_iter().for_each(Waker::wake);
    }

    /// The current table and the epoch it belongs to.
    fn snapshot(&self) -> (u64, Arc<Table>) {
        let state = self.read();
        (self.epoch.load(Ordering::Acquire), Arc::clone(&state.table))
    }

    /// Resolves once the epoch is no longer `*last`, storing the new value.
    fn poll_moved(&self, last: &mut u64, cx: &mut Context<'_>) -> Poll<()> {
        // `edit` advances the epoch before it takes this lock, so checking
        // under the lock can't miss a change.
        let mut pumps = self.pumps.lock().unwrap_or_else(PoisonError::into_inner);
        let now = self.epoch.load(Ordering::Acquire);
        if now != *last {
            *last = now;
            return Poll::Ready(());
        }
        if !pumps.iter().any(|w| w.will_wake(cx.waker())) {
            pumps.push(cx.waker().clone());
        } // coverage: unreachable (a pump is polled only after a wake, which empties this list)
        Poll::Pending
    }
}

/// Sets the statuses served by the health service.
///
/// The reporter can be cloned cheaply and used from any thread; every
/// [`HealthService`] made from it, on any core, sees each update. A new
/// reporter already marks the server as a whole (the empty service name)
/// as serving.
#[derive(Clone)]
pub struct HealthReporter {
    registry: Arc<Registry>,
}

impl HealthReporter {
    /// A reporter in which only the overall status (`""`) is set, to
    /// serving.
    pub fn new() -> Self {
        let table = Table::from([(String::new(), ServingStatus::Serving)]);
        HealthReporter {
            registry: Arc::new(Registry {
                state: RwLock::new(State {
                    table: Arc::new(table),
                    paused: false,
                }),
                epoch: AtomicU64::new(0),
                pumps: Mutex::new(Vec::new()),
            }),
        }
    }

    /// Makes a health service bound to the calling core. Serve it by
    /// wrapping it in a [`HealthServer`].
    pub fn service(&self) -> HealthService {
        HealthService {
            local: Rc::new(Local::new(Arc::clone(&self.registry))),
        }
    }

    /// Marks the service `S` as serving.
    pub fn set_serving<S: NamedService>(&self) {
        self.set_service_status(S::NAME, ServingStatus::Serving);
    }

    /// Marks the service `S` as not serving.
    pub fn set_not_serving<S: NamedService>(&self) {
        self.set_service_status(S::NAME, ServingStatus::NotServing);
    }

    /// Records `status` for `service_name`, registering the name if needed.
    /// The empty name stands for the whole server.
    ///
    /// Does nothing between [`shutdown`](Self::shutdown) and
    /// [`resume`](Self::resume).
    pub fn set_service_status(&self, service_name: impl AsRef<str>, status: ServingStatus) {
        let name = service_name.as_ref();
        self.registry.edit(|state| {
            if state.paused || state.table.get(name) == Some(&status) {
                return false;
            }
            Arc::make_mut(&mut state.table).insert(name.to_owned(), status);
            true
        });
    }

    /// Forgets `service_name`. Afterwards `Check` answers `NOT_FOUND` for it
    /// and its watchers are sent `SERVICE_UNKNOWN`.
    pub fn clear_service_status(&self, service_name: &str) {
        self.registry.edit(|state| {
            if !state.table.contains_key(service_name) {
                return false;
            }
            Arc::make_mut(&mut state.table).remove(service_name);
            true
        });
    }

    /// The recorded status of `service_name`, or `None` if it isn't
    /// registered.
    pub fn service_status(&self, service_name: &str) -> Option<ServingStatus> {
        self.registry.read().table.get(service_name).copied()
    }

    /// Marks every registered service as not serving and drops further
    /// updates until [`resume`](Self::resume) is called. Meant for a server
    /// that is going away.
    pub fn shutdown(&self) {
        self.registry.edit(|state| {
            state.paused = true;
            mark_all(state, ServingStatus::NotServing)
        });
    }

    /// Marks every registered service as serving and accepts updates again.
    pub fn resume(&self) {
        self.registry.edit(|state| {
            state.paused = false;
            mark_all(state, ServingStatus::Serving)
        });
    }
}

/// Gives every service in `state` the same status, reporting whether any
/// of them changed.
fn mark_all(state: &mut State, status: ServingStatus) -> bool {
    if state.table.values().all(|s| *s == status) {
        return false;
    }
    Arc::make_mut(&mut state.table)
        .values_mut()
        .for_each(|s| *s = status);
    true
}

impl Default for HealthReporter {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for HealthReporter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_map()
            .entries(self.registry.read().table.iter())
            .finish()
    }
}

/// The part of the health service that belongs to one core.
struct Local {
    registry: Arc<Registry>,
    /// The epoch of `table`.
    epoch: Cell<u64>,
    table: RefCell<Arc<Table>>,
    /// Wakers of this core's `Watch` streams, by stream key (in the order
    /// the streams started).
    parked: RefCell<BTreeMap<u64, Waker>>,
    next_key: Cell<u64>,
    /// Wakes `parked` when the epoch moves; cancelled when dropped.
    pump: RefCell<Option<rt::JoinHandle<()>>>,
}

impl Local {
    fn new(registry: Arc<Registry>) -> Self {
        let (epoch, table) = registry.snapshot();
        Local {
            registry,
            epoch: Cell::new(epoch),
            table: RefCell::new(table),
            parked: RefCell::default(),
            next_key: Cell::new(0),
            pump: RefCell::default(),
        }
    }

    /// This core's copy of the table, refreshed if it is out of date.
    fn table(&self) -> Arc<Table> {
        if self.registry.epoch.load(Ordering::Acquire) != self.epoch.get() {
            let (epoch, table) = self.registry.snapshot();
            self.epoch.set(epoch);
            *self.table.borrow_mut() = table;
        }
        Arc::clone(&self.table.borrow())
    }

    fn lookup(&self, name: &str) -> Option<ServingStatus> {
        self.table().get(name).copied()
    }

    fn new_key(&self) -> u64 {
        let key = self.next_key.get();
        self.next_key.set(key + 1);
        key
    }

    /// Parks a watcher's waker, starting the pump if this is the first.
    fn park(self: &Rc<Self>, key: u64, waker: &Waker) {
        let mut pump = self.pump.borrow_mut();
        if pump.is_none() {
            // Read the epoch now rather than when the task first runs, so a
            // change made in between still wakes the watchers.
            let since = self.registry.epoch.load(Ordering::Acquire);
            *pump = Some(rt::spawn(run_pump(
                Arc::clone(&self.registry),
                Rc::downgrade(self),
                since,
            )));
        }
        drop(pump);
        self.parked.borrow_mut().insert(key, waker.clone());
    }
}

async fn run_pump(registry: Arc<Registry>, local: Weak<Local>, mut since: u64) {
    loop {
        poll_fn(|cx| registry.poll_moved(&mut since, cx)).await;
        let Some(local) = local.upgrade() else {
            // coverage: unreachable (Local owns the pump task; dropping it cancels the pump)
            break;
        };
        // In order of stream key: a hash map's order differs from run to run,
        // and the order of wakes is the order the streams run in.
        let wakers: Vec<Waker> = std::mem::take(&mut *local.parked.borrow_mut())
            .into_values()
            .collect();
        drop(local);
        wakers.into_iter().for_each(Waker::wake);
    }
} // coverage: unreachable (the loop only ends at the break above)

/// One core's `grpc.health.v1.Health` implementation.
///
/// Get one from [`HealthReporter::service`]. It is tied to the core that
/// made it and is not `Send`; clones share that core's state.
#[derive(Clone)]
pub struct HealthService {
    local: Rc<Local>,
}

impl HealthService {
    /// Shorthand for `health_reporter.service()`.
    pub fn from_health_reporter(health_reporter: HealthReporter) -> Self {
        health_reporter.service()
    }

    /// Wraps this service in the generated [`HealthServer`], ready for
    /// `Server::add_service`.
    pub fn into_server(self) -> HealthServer<Self> {
        HealthServer::new(self)
    }
}

impl fmt::Debug for HealthService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HealthService").finish_non_exhaustive()
    }
}

fn reply(status: Wire) -> HealthCheckResponse {
    HealthCheckResponse {
        status: status as i32,
    }
}

impl Health for HealthService {
    async fn check(
        &self,
        request: Request<HealthCheckRequest>,
    ) -> Result<Response<HealthCheckResponse>, Status> {
        let name = &request.get_ref().service;
        let status = self
            .local
            .lookup(name)
            .ok_or_else(|| Status::not_found(format!("no health status for service {name:?}")))?;
        Ok(Response::new(reply(status.into())))
    }

    async fn list(
        &self,
        _request: Request<HealthListRequest>,
    ) -> Result<Response<HealthListResponse>, Status> {
        let table = self.local.table();
        if table.len() > LIST_LIMIT {
            return Err(Status::resource_exhausted(format!(
                "{} services are registered, more than the {LIST_LIMIT} that List returns",
                table.len()
            )));
        }
        let statuses = table
            .iter()
            .map(|(name, status)| (name.clone(), reply((*status).into())))
            .collect();
        Ok(Response::new(HealthListResponse { statuses }))
    }

    type WatchStream = WatchStream;

    async fn watch(
        &self,
        request: Request<HealthCheckRequest>,
    ) -> Result<Response<WatchStream>, Status> {
        Ok(Response::new(WatchStream {
            key: self.local.new_key(),
            local: Rc::clone(&self.local),
            name: request.into_inner().service,
            sent: None,
        }))
    }
}

/// The response stream of `Watch`.
///
/// It yields the watched service's status as soon as it is polled and
/// after that only when the status differs from the last one sent. While
/// the service isn't registered the status is `SERVICE_UNKNOWN`; the stream
/// keeps going and reports the service once it shows up.
pub struct WatchStream {
    local: Rc<Local>,
    key: u64,
    name: String,
    sent: Option<Wire>,
}

impl Stream for WatchStream {
    type Item = Result<HealthCheckResponse, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        // Park first: an update that lands after the lookup below then
        // wakes this stream again.
        this.local.park(this.key, cx.waker());
        let now = this
            .local
            .lookup(&this.name)
            .map_or(Wire::ServiceUnknown, Wire::from);
        if this.sent == Some(now) {
            return Poll::Pending;
        }
        this.sent = Some(now);
        Poll::Ready(Some(Ok(reply(now))))
    }
}

impl Drop for WatchStream {
    fn drop(&mut self) {
        self.local.parked.borrow_mut().remove(&self.key);
    }
}

impl fmt::Debug for WatchStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WatchStream")
            .field("service", &self.name)
            .field("last_sent", &self.sent)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests {
    use futures_util::{FutureExt, StreamExt};
    use grpc_compio::{Code, Request, rt};

    use super::*;

    const ECHO: &str = "echo.Echo";

    fn ask(service: &str) -> Request<HealthCheckRequest> {
        Request::new(HealthCheckRequest {
            service: service.to_owned(),
        })
    }

    async fn status_of(svc: &HealthService, service: &str) -> Result<Wire, Code> {
        match svc.check(ask(service)).await {
            Ok(resp) => Ok(Wire::try_from(resp.into_inner().status).unwrap()),
            Err(status) => Err(status.code()),
        }
    }

    async fn next_status(stream: &mut WatchStream) -> Wire {
        let item = stream.next().await.expect("watch stream ended");
        Wire::try_from(item.expect("watch failed").status).unwrap()
    }

    #[test]
    fn check_follows_the_reporter() {
        rt::test(|| async {
            let reporter = HealthReporter::new();
            let svc = reporter.service();

            assert_eq!(status_of(&svc, "").await, Ok(Wire::Serving));
            assert_eq!(status_of(&svc, ECHO).await, Err(Code::NotFound));

            reporter.set_service_status(ECHO, ServingStatus::NotServing);
            assert_eq!(status_of(&svc, ECHO).await, Ok(Wire::NotServing));
            assert_eq!(
                reporter.service_status(ECHO),
                Some(ServingStatus::NotServing)
            );

            reporter.set_service_status(ECHO, ServingStatus::Unknown);
            assert_eq!(status_of(&svc, ECHO).await, Ok(Wire::Unknown));

            reporter.clear_service_status(ECHO);
            assert_eq!(status_of(&svc, ECHO).await, Err(Code::NotFound));
            assert_eq!(reporter.service_status(ECHO), None);
        });
    }

    #[test]
    fn shutdown_freezes_everything_as_not_serving() {
        rt::test(|| async {
            let reporter = HealthReporter::new();
            let svc = reporter.service();
            reporter.set_service_status(ECHO, ServingStatus::Serving);

            reporter.shutdown();
            assert_eq!(status_of(&svc, "").await, Ok(Wire::NotServing));
            assert_eq!(status_of(&svc, ECHO).await, Ok(Wire::NotServing));

            // Ignored while shut down.
            reporter.set_service_status(ECHO, ServingStatus::Serving);
            reporter.set_service_status("late.Service", ServingStatus::Serving);
            assert_eq!(status_of(&svc, ECHO).await, Ok(Wire::NotServing));
            assert_eq!(status_of(&svc, "late.Service").await, Err(Code::NotFound));

            reporter.resume();
            assert_eq!(status_of(&svc, ECHO).await, Ok(Wire::Serving));
            reporter.set_service_status(ECHO, ServingStatus::NotServing);
            assert_eq!(status_of(&svc, ECHO).await, Ok(Wire::NotServing));
        });
    }

    #[test]
    fn list_has_a_limit() {
        rt::test(|| async {
            let reporter = HealthReporter::new();
            let svc = reporter.service();
            // With the overall entry this makes exactly LIST_LIMIT.
            for i in 1..LIST_LIMIT {
                reporter.set_service_status(format!("svc{i}"), ServingStatus::Serving);
            }
            let listed = svc.list(Request::new(HealthListRequest {})).await.unwrap();
            assert_eq!(listed.into_inner().statuses.len(), LIST_LIMIT);

            reporter.set_service_status("one.TooMany", ServingStatus::Unknown);
            let err = svc
                .list(Request::new(HealthListRequest {}))
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::ResourceExhausted);
        });
    }

    #[test]
    fn watch_reports_only_real_changes() {
        rt::test(|| async {
            let reporter = HealthReporter::new();
            let svc = reporter.service();
            let mut stream = svc.watch(ask(ECHO)).await.unwrap().into_inner();

            assert_eq!(next_status(&mut stream).await, Wire::ServiceUnknown);

            reporter.set_service_status(ECHO, ServingStatus::Serving);
            assert_eq!(next_status(&mut stream).await, Wire::Serving);

            // Setting the same status again sends nothing.
            reporter.set_service_status(ECHO, ServingStatus::Serving);
            assert!(stream.next().now_or_never().is_none());

            // A change to another service sends nothing either.
            reporter.set_service_status("other.Service", ServingStatus::NotServing);
            assert!(stream.next().now_or_never().is_none());

            reporter.shutdown();
            assert_eq!(next_status(&mut stream).await, Wire::NotServing);

            reporter.resume();
            reporter.clear_service_status(ECHO);
            assert_eq!(next_status(&mut stream).await, Wire::ServiceUnknown);
        });
    }

    #[test]
    fn dropped_watch_unparks() {
        rt::test(|| async {
            let reporter = HealthReporter::new();
            let svc = reporter.service();
            let mut stream = svc.watch(ask("")).await.unwrap().into_inner();
            assert_eq!(next_status(&mut stream).await, Wire::Serving);
            assert!(stream.next().now_or_never().is_none());
            assert_eq!(svc.local.parked.borrow().len(), 1);
            drop(stream);
            assert!(svc.local.parked.borrow().is_empty());
        });
    }

    #[test]
    fn debug_lists_statuses() {
        let reporter = HealthReporter::new();
        reporter.set_service_status(ECHO, ServingStatus::NotServing);
        let text = format!("{reporter:?}");
        assert!(text.contains(r#""echo.Echo": NotServing"#), "{text}");
        assert_eq!(ServingStatus::NotServing.to_string(), "NotServing");
    }
}
