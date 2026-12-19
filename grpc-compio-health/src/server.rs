/*
 *
 * Copyright 2025 gRPC authors.
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy
 * of this software and associated documentation files (the "Software"), to
 * deal in the Software without restriction, including without limitation the
 * rights to use, copy, modify, merge, publish, distribute, sublicense, and/or
 * sell copies of the Software, and to permit persons to whom the Software is
 * furnished to do so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
 * FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
 * IN THE SOFTWARE.
 *
 */

// Adapted from tonic-health 0.14.11 `src/server.rs` for grpc-compio: the
// `HealthReporter` API and the tests follow tonic-health; the shared state is
// rebuilt for one runtime per core.

//! The health service and the reporter that updates it.
//!
//! The statuses live in one [`HealthReporter`], which any thread can update.
//! Each core serves them through its own [`HealthService`]: `Check` reads a
//! per-core copy of the service table and one atomic, without a lock. A
//! change wakes one relay task per core that has watchers, which wakes the
//! core's `Watch` calls locally.

use std::cell::{Cell, RefCell};
use std::collections::HashMap;
use std::fmt;
use std::pin::Pin;
use std::rc::{Rc, Weak};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Arc, Mutex, RwLock};
use std::task::{Context, Poll, Waker};

use futures_core::Stream;
use grpc_compio::server::NamedService;
use grpc_compio::{Request, Response, Status, rt};

use crate::ServingStatus;
use crate::pb::health_check_response::ServingStatus as Wire;
use crate::pb::health_server::{Health, HealthServer};
use crate::pb::{HealthCheckRequest, HealthCheckResponse, HealthListRequest, HealthListResponse};

/// The most services `List` answers with, as in grpc-go.
const MAX_LIST_SERVICES: usize = 100;

/// Creates a [`HealthReporter`] and a [`HealthServer`] for the current core
/// that serves its statuses.
///
/// To serve on more cores, call [`HealthReporter::service`] on each one.
pub fn health_reporter() -> (HealthReporter, HealthServer<HealthService>) {
    let reporter = HealthReporter::new();
    let server = HealthServer::new(reporter.service());
    (reporter, server)
}

/// The statuses of the services, shared by every core.
struct Shared {
    services: RwLock<HashMap<String, Arc<AtomicU8>>>,
    /// Bumped, under the write lock, when a service is added or removed.
    layout: AtomicU64,
    /// Bumped after every change.
    version: AtomicU64,
    /// While set, updates are ignored.
    shut_down: AtomicBool,
    /// The relay tasks waiting for a change, one per core.
    relays: Mutex<Vec<Waker>>,
}

impl Shared {
    fn read(&self) -> std::sync::RwLockReadGuard<'_, HashMap<String, Arc<AtomicU8>>> {
        self.services.read().unwrap_or_else(|e| e.into_inner())
    }

    fn write(&self) -> std::sync::RwLockWriteGuard<'_, HashMap<String, Arc<AtomicU8>>> {
        self.services.write().unwrap_or_else(|e| e.into_inner())
    }

    fn set(&self, name: &str, status: ServingStatus) {
        let status = Wire::from(status) as u8;
        {
            let services = self.read();
            if let Some(cell) = services.get(name) {
                if cell.swap(status, Ordering::AcqRel) != status {
                    drop(services);
                    self.changed();
                }
                return;
            }
        }
        let mut services = self.write();
        match services.get(name) {
            Some(cell) => {
                if cell.swap(status, Ordering::AcqRel) == status {
                    return;
                }
            }
            None => {
                services.insert(name.to_owned(), Arc::new(AtomicU8::new(status)));
                self.layout.fetch_add(1, Ordering::Release);
            }
        }
        drop(services);
        self.changed();
    }

    /// Tells the cores with watchers that something changed.
    fn changed(&self) {
        self.version.fetch_add(1, Ordering::Release);
        let relays = std::mem::take(&mut *self.relays.lock().unwrap_or_else(|e| e.into_inner()));
        for relay in relays {
            relay.wake();
        }
    }

    /// Ready once the version differs from `seen`, which it then updates.
    fn poll_changed(&self, seen: &mut u64, cx: &mut Context<'_>) -> Poll<()> {
        let version = self.version.load(Ordering::Acquire);
        if version != *seen {
            *seen = version;
            return Poll::Ready(());
        }
        let mut relays = self.relays.lock().unwrap_or_else(|e| e.into_inner());
        // A change between the load and the lock bumped the version before
        // taking the wakers, so check again under the lock.
        let version = self.version.load(Ordering::Acquire);
        if version != *seen {
            *seen = version;
            return Poll::Ready(());
        }
        if !relays.iter().any(|w| w.will_wake(cx.waker())) {
            relays.push(cx.waker().clone());
        }
        Poll::Pending
    }
}

/// Updates the statuses that the health service serves.
///
/// `Send + Sync` and cheap to clone: any thread can update the statuses,
/// and every core's [`HealthService`] sees the change. A new reporter has
/// the server's overall status (the service named `""`) set to serving.
#[derive(Clone)]
pub struct HealthReporter {
    shared: Arc<Shared>,
}

impl fmt::Debug for HealthReporter {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let services = self.shared.read();
        let mut map = f.debug_map();
        for (name, cell) in services.iter() {
            map.entry(
                name,
                &Wire::try_from(i32::from(cell.load(Ordering::Acquire))),
            );
        }
        map.finish()
    }
}

impl HealthReporter {
    /// A reporter whose overall status (the service `""`) is serving.
    pub fn new() -> Self {
        let mut services = HashMap::new();
        services.insert(String::new(), Arc::new(AtomicU8::new(Wire::Serving as u8)));
        HealthReporter {
            shared: Arc::new(Shared {
                services: RwLock::new(services),
                layout: AtomicU64::new(0),
                version: AtomicU64::new(0),
                shut_down: AtomicBool::new(false),
                relays: Mutex::new(Vec::new()),
            }),
        }
    }

    /// A health service for the current core, serving this reporter's
    /// statuses. Wrap it in a [`HealthServer`] to add it to a server.
    pub fn service(&self) -> HealthService {
        HealthService {
            shared: self.shared.clone(),
            core: Rc::new(Core::default()),
        }
    }

    /// Sets the status of the service `S` to serving. Watchers see the
    /// change.
    pub fn set_serving<S: NamedService>(&self) {
        self.set_service_status(S::NAME, ServingStatus::Serving);
    }

    /// Sets the status of the service `S` to not serving. Watchers see the
    /// change.
    pub fn set_not_serving<S: NamedService>(&self) {
        self.set_service_status(S::NAME, ServingStatus::NotServing);
    }

    /// Sets the status of the service named `service_name` (`""` for the
    /// whole server), adding the service if it is new. Watchers see the
    /// change. Ignored after [`shutdown`](Self::shutdown).
    pub fn set_service_status(&self, service_name: impl AsRef<str>, status: ServingStatus) {
        if self.shared.shut_down.load(Ordering::Acquire) {
            return;
        }
        self.shared.set(service_name.as_ref(), status);
    }

    /// Removes the service named `service_name`: `Check` then fails with
    /// `NOT_FOUND`, and watchers get `SERVICE_UNKNOWN`.
    pub fn clear_service_status(&self, service_name: &str) {
        let mut services = self.shared.write();
        if services.remove(service_name).is_none() {
            return;
        }
        self.shared.layout.fetch_add(1, Ordering::Release);
        drop(services);
        self.shared.changed();
    }

    /// The status of the service named `service_name`, if it is known.
    pub fn service_status(&self, service_name: &str) -> Option<ServingStatus> {
        let services = self.shared.read();
        let status = services.get(service_name)?.load(Ordering::Acquire);
        ServingStatus::from_wire(status)
    }

    /// Sets every service to not serving and ignores later updates until
    /// [`resume`](Self::resume), as grpc-go and gRPC C++ do when a server
    /// shuts down.
    pub fn shutdown(&self) {
        self.shared.shut_down.store(true, Ordering::Release);
        self.set_all(ServingStatus::NotServing);
    }

    /// Sets every service to serving and accepts updates again.
    pub fn resume(&self) {
        self.shared.shut_down.store(false, Ordering::Release);
        self.set_all(ServingStatus::Serving);
    }

    fn set_all(&self, status: ServingStatus) {
        let status = Wire::from(status) as u8;
        let mut changed = false;
        for cell in self.shared.read().values() {
            changed |= cell.swap(status, Ordering::AcqRel) != status;
        }
        if changed {
            self.shared.changed();
        }
    }
}

impl Default for HealthReporter {
    fn default() -> Self {
        Self::new()
    }
}

/// One core's view of the statuses.
#[derive(Default)]
struct Core {
    /// The `layout` the cache was copied at.
    layout: Cell<Option<u64>>,
    /// The service table, copied when a service is added or removed.
    cache: RefCell<HashMap<String, Arc<AtomicU8>>>,
    /// The `Watch` calls waiting on this core, by id.
    watchers: RefCell<HashMap<u64, Waker>>,
    next_watcher: Cell<u64>,
    /// The task that wakes the watchers when the statuses change.
    relay: RefCell<Option<rt::JoinHandle<()>>>,
}

impl Core {
    /// The status of `name`, without a lock unless the services changed.
    fn status(&self, shared: &Shared, name: &str) -> Option<u8> {
        if self.layout.get() != Some(shared.layout.load(Ordering::Acquire)) {
            let services = shared.read();
            // Writers bump `layout` under the write lock, so it is stable
            // here.
            self.layout.set(Some(shared.layout.load(Ordering::Acquire)));
            *self.cache.borrow_mut() = services.clone();
        }
        let cache = self.cache.borrow();
        Some(cache.get(name)?.load(Ordering::Acquire))
    }

    /// Starts the relay task if it isn't running.
    fn start_relay(self: &Rc<Self>, shared: &Arc<Shared>) {
        let mut relay = self.relay.borrow_mut();
        if relay.is_some() {
            return;
        }
        let seen = shared.version.load(Ordering::Acquire);
        *relay = Some(rt::spawn(run_relay(
            shared.clone(),
            Rc::downgrade(self),
            seen,
        )));
    }
}

/// Wakes `core`'s watchers each time the statuses change, so a change made
/// on another thread costs one cross-thread wakeup per core.
async fn run_relay(shared: Arc<Shared>, core: Weak<Core>, mut seen: u64) {
    loop {
        std::future::poll_fn(|cx| shared.poll_changed(&mut seen, cx)).await;
        let Some(core) = core.upgrade() else {
            return;
        };
        let watchers = std::mem::take(&mut *core.watchers.borrow_mut());
        drop(core);
        for (_, waker) in watchers {
            waker.wake();
        }
    }
}

/// The `grpc.health.v1.Health` service on one core.
///
/// Made by [`HealthReporter::service`]; it isn't `Send`. Clones share the
/// core's view.
#[derive(Clone)]
pub struct HealthService {
    shared: Arc<Shared>,
    core: Rc<Core>,
}

impl fmt::Debug for HealthService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HealthService").finish_non_exhaustive()
    }
}

impl HealthService {
    /// A service serving the statuses of `health_reporter`.
    pub fn from_health_reporter(health_reporter: HealthReporter) -> Self {
        health_reporter.service()
    }

    fn status(&self, name: &str) -> Option<u8> {
        self.core.status(&self.shared, name)
    }
}

fn response(status: u8) -> HealthCheckResponse {
    HealthCheckResponse {
        status: i32::from(status),
    }
}

impl Health for HealthService {
    async fn check(
        &self,
        request: Request<HealthCheckRequest>,
    ) -> Result<Response<HealthCheckResponse>, Status> {
        let name = request.get_ref().service.as_str();
        match self.status(name) {
            Some(status) => Ok(Response::new(response(status))),
            None => Err(Status::not_found("unknown service")),
        }
    }

    async fn list(
        &self,
        _request: Request<HealthListRequest>,
    ) -> Result<Response<HealthListResponse>, Status> {
        let services = self.shared.read();
        if services.len() > MAX_LIST_SERVICES {
            return Err(Status::resource_exhausted(format!(
                "server health list exceeds maximum capacity: {MAX_LIST_SERVICES}"
            )));
        }
        let statuses = services
            .iter()
            .map(|(name, cell)| (name.clone(), response(cell.load(Ordering::Acquire))))
            .collect();
        Ok(Response::new(HealthListResponse { statuses }))
    }

    type WatchStream = WatchStream;

    async fn watch(
        &self,
        request: Request<HealthCheckRequest>,
    ) -> Result<Response<WatchStream>, Status> {
        let id = self.core.next_watcher.get();
        self.core.next_watcher.set(id + 1);
        Ok(Response::new(WatchStream {
            service: self.clone(),
            name: request.into_inner().service,
            id,
            last: None,
        }))
    }
}

/// The responses of a `Watch` call: the service's status now, then each
/// change. An unknown service reports `SERVICE_UNKNOWN`, and the stream
/// goes on, as the spec asks.
pub struct WatchStream {
    service: HealthService,
    name: String,
    id: u64,
    last: Option<u8>,
}

impl fmt::Debug for WatchStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WatchStream")
            .field("service", &self.name)
            .finish()
    }
}

impl Stream for WatchStream {
    type Item = Result<HealthCheckResponse, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let HealthService { shared, core } = &this.service;
        // Start the relay and register before reading the status, so a
        // change after the read wakes this stream.
        core.start_relay(shared);
        core.watchers
            .borrow_mut()
            .insert(this.id, cx.waker().clone());
        let status = core
            .status(shared, &this.name)
            .unwrap_or(Wire::ServiceUnknown as u8);
        if this.last == Some(status) {
            return Poll::Pending;
        }
        this.last = Some(status);
        Poll::Ready(Some(Ok(response(status))))
    }
}

impl Drop for WatchStream {
    fn drop(&mut self) {
        self.service.core.watchers.borrow_mut().remove(&self.id);
    }
}

#[cfg(test)]
mod tests {
    use futures_util::StreamExt;
    use grpc_compio::{Code, Request, Status, rt};

    use crate::ServingStatus;
    use crate::pb::HealthCheckRequest;
    use crate::pb::health_check_response::ServingStatus as Wire;
    use crate::pb::health_server::Health;
    use crate::server::{HealthReporter, HealthService};

    fn assert_serving_status(wire: i32, expected: Wire) {
        assert_eq!(wire, expected as i32);
    }

    fn assert_grpc_status(wire: Option<Status>, expected: Code) {
        let wire = wire.expect("status is not None").code();
        assert_eq!(wire, expected);
    }

    fn make_test_service() -> (HealthReporter, HealthService) {
        let health_reporter = HealthReporter::new();
        health_reporter.set_service_status("TestService", ServingStatus::Unknown);
        let health_service = HealthService::from_health_reporter(health_reporter.clone());
        (health_reporter, health_service)
    }

    fn request(service: &str) -> Request<HealthCheckRequest> {
        Request::new(HealthCheckRequest {
            service: service.to_string(),
        })
    }

    #[test]
    fn test_service_check() {
        rt::test(|| async {
            let (reporter, service) = make_test_service();

            // Overall server health
            let resp = service.check(request("")).await;
            assert!(resp.is_ok());
            let resp = resp.unwrap().into_inner();
            assert_serving_status(resp.status, Wire::Serving);

            // Unregistered service
            let resp = service.check(request("Unregistered")).await;
            assert!(resp.is_err());
            assert_grpc_status(resp.err(), Code::NotFound);

            // Registered service - initial state
            let resp = service.check(request("TestService")).await;
            assert!(resp.is_ok());
            let resp = resp.unwrap().into_inner();
            assert_serving_status(resp.status, Wire::Unknown);

            // Registered service - updated state
            reporter.set_service_status("TestService", ServingStatus::Serving);
            let resp = service.check(request("TestService")).await;
            assert!(resp.is_ok());
            let resp = resp.unwrap().into_inner();
            assert_serving_status(resp.status, Wire::Serving);
        });
    }

    #[test]
    fn test_service_watch() {
        rt::test(|| async {
            let (reporter, service) = make_test_service();

            // Overall server health
            let resp = service.watch(request("")).await;
            assert!(resp.is_ok());
            let mut resp = resp.unwrap().into_inner();
            let item = resp
                .next()
                .await
                .expect("streamed response is Some")
                .expect("response is ok");
            assert_serving_status(item.status, Wire::Serving);

            // Unregistered service: SERVICE_UNKNOWN, and the stream goes on
            // (tonic-health fails with NOT_FOUND here; the spec says this).
            let resp = service.watch(request("Unregistered")).await;
            let mut unregistered = resp.unwrap().into_inner();
            let item = unregistered.next().await.unwrap().unwrap();
            assert_serving_status(item.status, Wire::ServiceUnknown);

            // Registered service
            let resp = service.watch(request("TestService")).await;
            assert!(resp.is_ok());
            let mut resp = resp.unwrap().into_inner();

            // Registered service - initial state
            let item = resp
                .next()
                .await
                .expect("streamed response is Some")
                .expect("response is ok");
            assert_serving_status(item.status, Wire::Unknown);

            // Registered service - updated state
            reporter.set_service_status("TestService", ServingStatus::NotServing);
            let item = resp
                .next()
                .await
                .expect("streamed response is Some")
                .expect("response is ok");
            assert_serving_status(item.status, Wire::NotServing);

            // Registered service - updated state
            reporter.set_service_status("TestService", ServingStatus::Serving);
            let item = resp
                .next()
                .await
                .expect("streamed response is Some")
                .expect("response is ok");
            assert_serving_status(item.status, Wire::Serving);

            // De-registered service: SERVICE_UNKNOWN (tonic-health ends the
            // stream).
            reporter.clear_service_status("TestService");
            let item = resp.next().await.unwrap().unwrap();
            assert_serving_status(item.status, Wire::ServiceUnknown);
        });
    }
}
