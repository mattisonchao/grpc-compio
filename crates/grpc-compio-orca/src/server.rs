//! The server side: the recorders handlers and the application write
//! metrics to, and the service wrapper that sends a call's report in its
//! trailers.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::rc::Rc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use grpc_compio::server::{Call, NamedService, RequestSettings, Service};
use grpc_compio::service::CallType;
use grpc_compio::{Request, Status};

use crate::pb::OrcaLoadReport;
use crate::report::{self, LOAD_REPORT_TRAILER, is_fraction, is_non_negative};

fn lock(report: &Mutex<OrcaLoadReport>) -> MutexGuard<'_, OrcaLoadReport> {
    report.lock().unwrap_or_else(PoisonError::into_inner)
}

/// The metrics of one call, which its handler records and the call sends
/// back in its `endpoint-load-metrics-bin` trailer.
///
/// [`BackendMetrics`] puts a fresh recorder in every call's request
/// extensions; the handler finds it with [`from_request`]. Values out of
/// range are ignored, and recording a value again replaces it. The report
/// goes out however the call ends, unless nothing was recorded.
///
/// ```
/// use grpc_compio::{Request, Response, Status};
/// use grpc_compio_orca::CallMetricRecorder;
///
/// async fn handler(request: Request<()>) -> Result<Response<()>, Status> {
///     if let Some(metrics) = CallMetricRecorder::from_request(&request) {
///         metrics
///             .record_cpu_utilization(0.42)
///             .record_request_cost("db_rows", 1250.0)
///             .record_named_metric("queue_depth", 7.0);
///     }
///     Ok(Response::new(()))
/// }
/// ```
///
/// It is cheap to clone, and clones record into the same report. It is
/// `Send` only because request extensions must be; it is meant to be used
/// on the call's slot.
///
/// [`from_request`]: CallMetricRecorder::from_request
#[derive(Clone, Default)]
pub struct CallMetricRecorder {
    report: Arc<Mutex<OrcaLoadReport>>,
}

impl CallMetricRecorder {
    /// A recorder with nothing recorded.
    pub fn new() -> Self {
        Self::default()
    }

    /// The recorder of the call `request` belongs to, when its service is
    /// wrapped in [`BackendMetrics`].
    pub fn from_request<T>(request: &Request<T>) -> Option<&CallMetricRecorder> {
        request.extensions().get::<CallMetricRecorder>()
    }

    fn record(&self, ok: bool, set: impl FnOnce(&mut OrcaLoadReport)) -> &Self {
        if ok {
            set(&mut lock(&self.report));
        }
        self
    }

    /// Records the CPU utilization: zero or more, where one is fully
    /// used. It may exceed one past the server's soft limit.
    pub fn record_cpu_utilization(&self, value: f64) -> &Self {
        self.record(is_non_negative(value), |r| r.cpu_utilization = value)
    }

    /// Records the memory utilization, from zero to one.
    pub fn record_memory_utilization(&self, value: f64) -> &Self {
        self.record(is_fraction(value), |r| r.mem_utilization = value)
    }

    /// Records the application's own utilization: zero or more, like the
    /// CPU's.
    pub fn record_application_utilization(&self, value: f64) -> &Self {
        self.record(is_non_negative(value), |r| {
            r.application_utilization = value
        })
    }

    /// Records the queries per second the server is serving, zero or more.
    pub fn record_qps(&self, value: f64) -> &Self {
        self.record(is_non_negative(value), |r| r.rps_fractional = value)
    }

    /// Records the errors per second the server is returning, zero or more.
    pub fn record_eps(&self, value: f64) -> &Self {
        self.record(is_non_negative(value), |r| r.eps = value)
    }

    /// Records the utilization of the resource `name`, from zero to one.
    pub fn record_utilization(&self, name: impl Into<String>, value: f64) -> &Self {
        self.record(is_fraction(value), |r| {
            r.utilization.insert(name.into(), value);
        })
    }

    /// Records what this call cost in `name`, an application unit such as
    /// bytes read or rows scanned.
    pub fn record_request_cost(&self, name: impl Into<String>, value: f64) -> &Self {
        self.record(!value.is_nan(), |r| {
            r.request_cost.insert(name.into(), value);
        })
    }

    /// Records an application metric `name` (gRFC A64), which xDS can carry
    /// on to its load reports.
    pub fn record_named_metric(&self, name: impl Into<String>, value: f64) -> &Self {
        self.record(!value.is_nan(), |r| {
            r.named_metrics.insert(name.into(), value);
        })
    }

    /// What has been recorded so far.
    pub fn report(&self) -> OrcaLoadReport {
        lock(&self.report).clone()
    }

    fn take(&self) -> OrcaLoadReport {
        std::mem::take(&mut lock(&self.report))
    }
}

impl fmt::Debug for CallMetricRecorder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("CallMetricRecorder")
            .field(&*lock(&self.report))
            .finish()
    }
}

/// What every slot shares: the server's metrics and the version they are
/// at.
#[derive(Default)]
struct Shared {
    report: Mutex<Arc<OrcaLoadReport>>,
    /// Advanced, with `report` locked, on every change.
    epoch: AtomicU64,
}

/// The metrics of the whole server, shared by every slot: CPU, memory and
/// application utilization, QPS, EPS and named utilizations.
///
/// They are what [`OrcaService`](crate::OrcaService) streams out of band,
/// and, for a [`BackendMetrics`] given them with
/// [`server_metrics`](BackendMetrics::server_metrics), they fill
/// in what a call didn't record itself.
///
/// The recorder is `Send + Sync` and cheap to clone, so whatever samples
/// the server's load can update it from any thread. Values out of range
/// are ignored. Each slot keeps the last version it read and only locks
/// again once it changes.
#[derive(Clone, Default)]
pub struct ServerMetricRecorder {
    shared: Arc<Shared>,
}

impl ServerMetricRecorder {
    /// A recorder with nothing set.
    pub fn new() -> Self {
        Self::default()
    }

    /// Applies `edit` when `ok`, advancing the version.
    fn edit(&self, ok: bool, edit: impl FnOnce(&mut OrcaLoadReport)) {
        if !ok {
            return;
        }
        let mut report = self
            .shared
            .report
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        edit(Arc::make_mut(&mut report));
        self.shared.epoch.fetch_add(1, Ordering::Release);
    }

    /// Sets the CPU utilization: zero or more, where one is fully used.
    pub fn set_cpu_utilization(&self, value: f64) {
        self.edit(is_non_negative(value), |r| r.cpu_utilization = value);
    }

    /// Clears the CPU utilization.
    pub fn clear_cpu_utilization(&self) {
        self.edit(true, |r| r.cpu_utilization = 0.0);
    }

    /// Sets the memory utilization, from zero to one.
    pub fn set_memory_utilization(&self, value: f64) {
        self.edit(is_fraction(value), |r| r.mem_utilization = value);
    }

    /// Clears the memory utilization.
    pub fn clear_memory_utilization(&self) {
        self.edit(true, |r| r.mem_utilization = 0.0);
    }

    /// Sets the application's own utilization, zero or more.
    pub fn set_application_utilization(&self, value: f64) {
        self.edit(is_non_negative(value), |r| {
            r.application_utilization = value;
        });
    }

    /// Clears the application utilization.
    pub fn clear_application_utilization(&self) {
        self.edit(true, |r| r.application_utilization = 0.0);
    }

    /// Sets the queries per second the server is serving, zero or more.
    pub fn set_qps(&self, value: f64) {
        self.edit(is_non_negative(value), |r| r.rps_fractional = value);
    }

    /// Clears the QPS.
    pub fn clear_qps(&self) {
        self.edit(true, |r| r.rps_fractional = 0.0);
    }

    /// Sets the errors per second the server is returning, zero or more.
    pub fn set_eps(&self, value: f64) {
        self.edit(is_non_negative(value), |r| r.eps = value);
    }

    /// Clears the EPS.
    pub fn clear_eps(&self) {
        self.edit(true, |r| r.eps = 0.0);
    }

    /// Sets the utilization of the resource `name`, from zero to one.
    pub fn set_named_utilization(&self, name: impl Into<String>, value: f64) {
        self.edit(is_fraction(value), |r| {
            r.utilization.insert(name.into(), value);
        });
    }

    /// Replaces every named utilization with `values`. Does nothing if any
    /// value is out of range.
    pub fn set_all_named_utilization(&self, values: impl IntoIterator<Item = (String, f64)>) {
        let values: std::collections::HashMap<String, f64> = values.into_iter().collect();
        let ok = values.values().all(|v| is_fraction(*v));
        self.edit(ok, |r| r.utilization = values);
    }

    /// Clears the utilization of the resource `name`.
    pub fn clear_named_utilization(&self, name: &str) {
        self.edit(true, |r| {
            r.utilization.remove(name);
        });
    }

    /// The metrics as they stand.
    pub fn report(&self) -> OrcaLoadReport {
        let (_, report) = self.snapshot();
        (*report).clone()
    }

    /// The current version and the metrics at it.
    fn snapshot(&self) -> (u64, Arc<OrcaLoadReport>) {
        let report = self
            .shared
            .report
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        (
            self.shared.epoch.load(Ordering::Acquire),
            Arc::clone(&report),
        )
    }

    /// A reader of the metrics for the calling slot.
    pub(crate) fn local(&self) -> Rc<LocalMetrics> {
        let (epoch, report) = self.snapshot();
        Rc::new(LocalMetrics {
            recorder: self.clone(),
            epoch: Cell::new(epoch),
            report: RefCell::new(report),
        })
    }
}

impl fmt::Debug for ServerMetricRecorder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ServerMetricRecorder")
            .field(&self.report())
            .finish()
    }
}

/// One slot's copy of the server's metrics, refreshed when the version
/// moves.
pub(crate) struct LocalMetrics {
    recorder: ServerMetricRecorder,
    epoch: Cell<u64>,
    report: RefCell<Arc<OrcaLoadReport>>,
}

impl LocalMetrics {
    /// The server's metrics as they stand, without locking unless they
    /// changed since the last read on this slot.
    pub(crate) fn get(&self) -> Arc<OrcaLoadReport> {
        if self.recorder.shared.epoch.load(Ordering::Acquire) != self.epoch.get() {
            let (epoch, report) = self.recorder.snapshot();
            self.epoch.set(epoch);
            *self.report.borrow_mut() = report;
        }
        Arc::clone(&self.report.borrow())
    }
}

/// A service whose calls report backend metrics in their trailers.
///
/// Every call gets a fresh [`CallMetricRecorder`] in its request
/// extensions. When the call ends, whatever the handler recorded goes back
/// to the client as an `OrcaLoadReport` in the `endpoint-load-metrics-bin`
/// trailer, whether the call succeeded or failed. Nothing is added when
/// nothing was recorded.
///
/// ```
/// # use grpc_compio::server::{Call, NamedService, Service};
/// # use grpc_compio::Status;
/// use grpc_compio_orca::{BackendMetrics, ServerMetricRecorder};
/// # struct Greeter;
/// # impl NamedService for Greeter { const NAME: &'static str = "helloworld.Greeter"; }
/// # impl Service for Greeter { async fn call(&self, _: Call) -> Status { Status::ok("") } }
///
/// let server_metrics = ServerMetricRecorder::new();
/// let service = BackendMetrics::new(Greeter).server_metrics(&server_metrics);
/// # fn is_service(_: impl Service + NamedService) {}
/// # is_service(service);
/// ```
pub struct BackendMetrics<S> {
    inner: S,
    server: Option<Rc<LocalMetrics>>,
}

impl<S> BackendMetrics<S> {
    /// Wraps `inner`, whose handlers then find a recorder in each request.
    pub fn new(inner: S) -> Self {
        BackendMetrics {
            inner,
            server: None,
        }
    }

    /// Fills in what a call didn't record from `recorder`'s server-wide
    /// metrics: a value the call recorded wins. Every call then carries a
    /// report once the server has any metric set.
    #[must_use]
    pub fn server_metrics(mut self, recorder: &ServerMetricRecorder) -> Self {
        self.server = Some(recorder.local());
        self
    }

    /// The wrapped service.
    pub fn inner(&self) -> &S {
        &self.inner
    }

    /// The call's report, merged with the server's metrics, or `None` when
    /// there is nothing to report.
    fn finish(&self, recorder: &CallMetricRecorder) -> Option<OrcaLoadReport> {
        let mut report = recorder.take();
        if let Some(server) = &self.server {
            report::merge(&mut report, &server.get());
        }
        (!report::is_empty(&report)).then_some(report)
    }
}

impl<S: Clone> Clone for BackendMetrics<S> {
    fn clone(&self) -> Self {
        BackendMetrics {
            inner: self.inner.clone(),
            server: self.server.clone(),
        }
    }
}

impl<S: fmt::Debug> fmt::Debug for BackendMetrics<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BackendMetrics")
            .field("inner", &self.inner)
            .field("server_metrics", &self.server.is_some())
            .finish()
    }
}

impl<S: NamedService> NamedService for BackendMetrics<S> {
    const NAME: &'static str = S::NAME;
}

impl<S: Service> Service for BackendMetrics<S> {
    fn call_type(&self, method: &str) -> Option<CallType> {
        self.inner.call_type(method)
    }

    fn is_idempotent(&self, method: &str) -> bool {
        self.inner.is_idempotent(method)
    }

    fn request_settings(&self) -> RequestSettings {
        self.inner.request_settings()
    }

    fn is_shielded(&self) -> bool {
        self.inner.is_shielded()
    }

    async fn call(&self, mut call: Call) -> Status {
        let recorder = CallMetricRecorder::new();
        call.extensions_mut().insert(recorder.clone());
        let mut status = self.inner.call(call).await;
        if let Some(report) = self.finish(&recorder) {
            status
                .metadata_mut()
                .insert_bin(LOAD_REPORT_TRAILER, report::encode(&report));
        }
        status
    }
}

#[cfg(test)]
mod tests;
