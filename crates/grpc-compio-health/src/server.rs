//! The reporter that owns the statuses and the per-slot service that serves
//! them.
//!
//! All statuses sit in one table behind the [`HealthReporter`]. Every
//! effective change swaps in a new copy of the table and advances an epoch
//! counter. A slot's [`HealthService`] keeps the copy it last saw and only
//! takes the lock again once the epoch moves, so `Check` and `List` are
//! normally lock-free.
//!
//! `Watch` calls park on their own slot. The first one on a slot starts a
//! small pump task that sleeps until the epoch moves and then wakes that
//! slot's parked watchers, so an update from another thread costs one
//! cross-thread wakeup per slot rather than one per watcher.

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
use grpc_compio::server::__internal::EndOnShutdown;
use grpc_compio::server::NamedService;
use grpc_compio::{Request, Response, Status, rt};

use crate::ServingStatus;
use crate::pb::health_check_response::ServingStatus as Wire;
use crate::pb::health_server::{Health, HealthServer};
use crate::pb::{HealthCheckRequest, HealthCheckResponse, HealthListRequest, HealthListResponse};

/// `List` refuses to answer once more services than this are registered.
const LIST_LIMIT: usize = 100;

/// The message of the `CANCELLED` a `Watch` stream ends with when its
/// server shuts down.
const SHUTTING_DOWN: &str = "the server is shutting down";

/// Builds a fresh [`HealthReporter`] together with a [`HealthServer`] that
/// serves it on the calling slot.
///
/// Other slots get their own server from [`HealthReporter::service`].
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

/// What every slot shares.
struct Registry {
    state: RwLock<State>,
    /// Advanced, with `state` write-locked, on every effective change.
    epoch: AtomicU64,
    /// Pump tasks (at most one per slot) waiting for the epoch to move,
    /// woken by a reporter on any thread: through the wake gate
    /// ([`rt::remote_waker`]).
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
    /// The pump's waker for other threads is kept in `remote`.
    fn poll_moved(
        &self,
        last: &mut u64,
        remote: &mut Option<rt::RemoteWaker>,
        cx: &mut Context<'_>,
    ) -> Poll<()> {
        // `edit` advances the epoch before it takes this lock, so checking
        // under the lock can't miss a change.
        let mut pumps = self.pumps.lock().unwrap_or_else(PoisonError::into_inner);
        let now = self.epoch.load(Ordering::Acquire);
        if now != *last {
            *last = now;
            return Poll::Ready(());
        }
        rt::RemoteWaker::store(remote, cx.waker());
        let waker = remote.as_ref().expect("stored just above").waker();
        if !pumps.iter().any(|w| w.will_wake(waker)) {
            pumps.push(waker.clone());
        } // coverage: unreachable (a pump is polled only after a wake, which empties this list)
        Poll::Pending
    }
}

/// Sets the statuses served by the health service.
///
/// The reporter can be cloned cheaply and used from any thread; every
/// [`HealthService`] made from it, on any slot, sees each update. A new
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

    /// Makes a health service bound to the calling slot. Serve it by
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
    /// that is going away: call it before the server's shutdown, so watchers
    /// hear `NOT_SERVING` before their `Watch` streams end with it.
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

/// The part of the health service that belongs to one slot.
struct Local {
    registry: Arc<Registry>,
    /// The epoch of `table`.
    epoch: Cell<u64>,
    table: RefCell<Arc<Table>>,
    /// Wakers of this slot's `Watch` streams, by stream key (in the order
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

    /// This slot's copy of the table, refreshed if it is out of date.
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
    let mut remote = None;
    loop {
        poll_fn(|cx| registry.poll_moved(&mut since, &mut remote, cx)).await;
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

/// One slot's `grpc.health.v1.Health` implementation.
///
/// Get one from [`HealthReporter::service`]. It is tied to the slot that
/// made it and is not `Send`; clones share that slot's state.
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
        let mut response = Response::new(WatchStream {
            key: self.local.new_key(),
            local: Rc::clone(&self.local),
            name: request.into_inner().service,
            sent: None,
        });
        // Ends the stream when the server starts shutting down, so open
        // watches don't hold the shutdown up.
        let ended = Status::cancelled(SHUTTING_DOWN);
        response.extensions_mut().insert(EndOnShutdown(ended));
        Ok(response)
    }
}

/// The response stream of `Watch`.
///
/// It yields the watched service's status as soon as it is polled and
/// after that only when the status differs from the last one sent. While
/// the service isn't registered the status is `SERVICE_UNKNOWN`; the stream
/// keeps going and reports the service once it shows up.
///
/// Served, the call ends `CANCELLED` once the graceful shutdown of its
/// server starts, so open watches don't hold the shutdown up.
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
mod tests;
