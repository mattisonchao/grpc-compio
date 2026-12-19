//! The client side: reading the load report a call ends with, and
//! listening to a server's out-of-band reports.
//!
//! A call's report is in its trailers: read it with [`load_report`] from
//! [`Response::trailers`](grpc_compio::Response::trailers) or
//! [`Streaming::trailers`](grpc_compio::codec::Streaming::trailers). Code
//! that only sees the [`ClientStream`] (a load balancer, say) registers a
//! listener with [`on_load_report`], and [`PerCallLoadReports`] does that
//! for every call made through a channel.
//!
//! [`OobWatcher`] keeps a `StreamCoreMetrics` stream open to one server
//! for any number of listeners.

mod oob;

use std::fmt;
use std::rc::Rc;

use grpc_compio::client::{ClientStream, GrpcService};
use grpc_compio::{Request, Status};

pub use self::oob::{OobListener, OobWatcher};
pub use crate::report::{LOAD_REPORT_TRAILER, LoadReportError, load_report};

use crate::pb::OrcaLoadReport;

/// Has `listener` called with the load report `stream`'s call ends with,
/// if it ends with one (a report that doesn't decode is dropped).
///
/// The report is read from the status the call ends with, so a failed
/// call's report is seen too. The listener runs inline when the call ends,
/// on the task that sees the end: it should only record.
pub fn on_load_report(stream: &ClientStream, listener: impl FnOnce(&OrcaLoadReport) + 'static) {
    stream.on_end(move |status: &Status| {
        if let Ok(Some(report)) = load_report(status.metadata()) {
            listener(&report);
        }
    });
}

/// A channel (or any [`GrpcService`]) that hands the load report of every
/// call made through it to a listener.
///
/// ```no_run
/// use std::cell::Cell;
/// use std::rc::Rc;
///
/// use grpc_compio::client::Endpoint;
/// use grpc_compio_orca::client::PerCallLoadReports;
///
/// let cpu = Rc::new(Cell::new(0.0));
/// let seen = cpu.clone();
/// let channel = Endpoint::from_static("http://[::1]:50051").connect_lazy();
/// let channel = PerCallLoadReports::new(channel, move |report| {
///     seen.set(report.cpu_utilization);
/// });
/// // Make generated clients with `channel` as usual.
/// ```
pub struct PerCallLoadReports<S> {
    inner: S,
    listener: Rc<dyn Fn(&OrcaLoadReport)>,
}

impl<S> PerCallLoadReports<S> {
    /// Wraps `inner`, calling `listener` with each call's report. See
    /// [`on_load_report`] for when it runs.
    pub fn new(inner: S, listener: impl Fn(&OrcaLoadReport) + 'static) -> Self {
        PerCallLoadReports {
            inner,
            listener: Rc::new(listener),
        }
    }

    /// The wrapped channel.
    pub fn inner(&self) -> &S {
        &self.inner
    }
}

impl<S: Clone> Clone for PerCallLoadReports<S> {
    fn clone(&self) -> Self {
        PerCallLoadReports {
            inner: self.inner.clone(),
            listener: Rc::clone(&self.listener),
        }
    }
}

impl<S: fmt::Debug> fmt::Debug for PerCallLoadReports<S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PerCallLoadReports")
            .field("inner", &self.inner)
            .finish_non_exhaustive()
    }
}

impl<S: GrpcService> GrpcService for PerCallLoadReports<S> {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        let stream = self.inner.call(path, request, max_response_size).await?;
        let listener = Rc::clone(&self.listener);
        on_load_report(&stream, move |report| listener(report));
        Ok(stream)
    }
}
