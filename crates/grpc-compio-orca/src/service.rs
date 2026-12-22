//! The out-of-band service: `xds.service.orca.v3.OpenRcaService`, which
//! streams the server's metrics at an interval the client asks for.

use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, ready};
use std::time::Duration;

use futures_core::Stream;
use grpc_compio::{Request, Response, Status, rt};

use crate::pb::{OpenRcaService, OpenRcaServiceServer, OrcaLoadReport, OrcaLoadReportRequest};
use crate::server::{LocalMetrics, ServerMetricRecorder};

/// The shortest interval [`OrcaService`] streams reports at unless set
/// otherwise: 30 seconds, as gRFC A51 recommends.
pub const DEFAULT_MIN_REPORT_INTERVAL: Duration = Duration::from_secs(30);

/// One slot's `OpenRcaService`: streams a [`ServerMetricRecorder`]'s
/// metrics to each client that asks.
///
/// A stream sends the metrics as they stand straight away, then once every
/// interval: the one the client asked for, but never shorter than the
/// minimum ([`DEFAULT_MIN_REPORT_INTERVAL`] unless set with
/// [`min_report_interval`](Self::min_report_interval)). A request with no
/// interval gets the minimum.
///
/// A stream runs until its client ends it. A server's graceful shutdown
/// waits for the calls in flight, these streams included, so clients
/// should drop their [`OobWatcher`](crate::client::OobWatcher)s (or the
/// server should be stopped outright) for it to finish.
///
/// Like the health service, each slot makes its own from the shared
/// recorder:
///
/// ```no_run
/// use std::time::Duration;
///
/// use grpc_compio::server::Server;
/// use grpc_compio_orca::{OrcaService, ServerMetricRecorder};
///
/// # async fn serve_one_slot(recorder: ServerMetricRecorder) -> Result<(), grpc_compio::transport::Error> {
/// let orca = OrcaService::new(&recorder).min_report_interval(Duration::from_secs(5));
/// Server::builder().listen("[::1]:50051".parse().unwrap())
///     .add_service(orca.into_server())
///     .serve()
///     .await
/// # }
/// ```
#[derive(Clone)]
pub struct OrcaService {
    metrics: Rc<LocalMetrics>,
    min_interval: Duration,
}

impl OrcaService {
    /// A service for the calling slot, streaming `recorder`'s metrics.
    pub fn new(recorder: &ServerMetricRecorder) -> Self {
        OrcaService {
            metrics: recorder.local(),
            min_interval: DEFAULT_MIN_REPORT_INTERVAL,
        }
    }

    /// Sets the shortest interval a client may ask for; a shorter one is
    /// raised to it.
    #[must_use]
    pub fn min_report_interval(mut self, interval: Duration) -> Self {
        self.min_interval = interval;
        self
    }

    /// Wraps the service in the generated server, to serve it.
    pub fn into_server(self) -> OpenRcaServiceServer<Self> {
        OpenRcaServiceServer::new(self)
    }

    /// The interval a stream that asked for `requested` gets.
    fn interval(&self, requested: Option<prost_types::Duration>) -> Duration {
        requested
            .and_then(|d| Duration::try_from(d).ok())
            .map_or(self.min_interval, |d| d.max(self.min_interval))
    }
}

impl fmt::Debug for OrcaService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OrcaService")
            .field("min_report_interval", &self.min_interval)
            .finish_non_exhaustive()
    }
}

impl OpenRcaService for OrcaService {
    type StreamCoreMetricsStream = ReportStream;

    async fn stream_core_metrics(
        &self,
        request: Request<OrcaLoadReportRequest>,
    ) -> Result<Response<ReportStream>, Status> {
        let interval = self.interval(request.into_inner().report_interval);
        Ok(Response::new(ReportStream {
            metrics: Rc::clone(&self.metrics),
            interval,
            wait: None,
        }))
    }
}

/// The response stream of `StreamCoreMetrics`: the server's metrics now,
/// then once every interval. It never ends on its own.
pub struct ReportStream {
    metrics: Rc<LocalMetrics>,
    interval: Duration,
    /// Until the next report; `None` before the first.
    wait: Option<Pin<Box<dyn Future<Output = ()>>>>,
}

impl ReportStream {
    /// The interval this stream reports at.
    pub fn interval(&self) -> Duration {
        self.interval
    }
}

impl Stream for ReportStream {
    type Item = Result<OrcaLoadReport, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if let Some(wait) = &mut this.wait {
            ready!(wait.as_mut().poll(cx));
        }
        // The next interval runs from when this report goes out, so a
        // client that reads slowly isn't sent a burst to catch up.
        this.wait = Some(Box::pin(rt::sleep(this.interval)));
        Poll::Ready(Some(Ok((*this.metrics.get()).clone())))
    }
}

impl fmt::Debug for ReportStream {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReportStream")
            .field("interval", &self.interval)
            .finish_non_exhaustive()
    }
}

#[cfg(test)]
mod tests;
