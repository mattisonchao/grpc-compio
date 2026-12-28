use std::cell::Cell;
use std::fmt;
use std::rc::Rc;

use grpc_compio::client::ClientStream;
use grpc_compio::service::{CallHook, ClientInterceptor, ClientNext};
use grpc_compio::{Request, Status};

use crate::pb::OrcaLoadReport;
use crate::report::load_report;

/// A listener for one call's report.
type Listener = Box<dyn FnOnce(&OrcaLoadReport)>;

/// A [`CallHook`] that hands the load report one call ends with, if it ends
/// with one, to a listener (a report that doesn't decode is dropped).
/// Attach it with [`ClientStream::hook`]: code that only sees the stream
/// (a load balancer, say) uses it directly, and [`LoadReportInterceptor`]
/// attaches one to every call a channel makes.
///
/// The report is read from the status the call ends with, so a failed
/// call's report is seen too. The listener runs inline when the call ends,
/// on the task that sees the end: it should only record.
///
/// ```no_run
/// # async fn f(stream: grpc_compio::client::ClientStream) {
/// use grpc_compio_orca::client::LoadReportHook;
///
/// stream.hook(LoadReportHook::new(|report| println!("cpu {}", report.cpu_utilization)));
/// # }
/// ```
pub struct LoadReportHook {
    listener: Cell<Option<Listener>>,
}

impl LoadReportHook {
    /// A hook calling `listener` with the call's report, once, if there is
    /// one.
    pub fn new(listener: impl FnOnce(&OrcaLoadReport) + 'static) -> Self {
        LoadReportHook {
            listener: Cell::new(Some(Box::new(listener))),
        }
    }
}

impl fmt::Debug for LoadReportHook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LoadReportHook").finish_non_exhaustive()
    }
}

impl CallHook for LoadReportHook {
    fn on_end(&self, status: &mut Status) {
        if let Some(listener) = self.listener.take()
            && let Ok(Some(report)) = load_report(status.metadata())
        {
            listener(&report);
        }
    }
}

/// A [`ClientInterceptor`] that hands the load report of every call a channel
/// makes to a listener, through a [`LoadReportHook`] on each call. See
/// there for when the listener runs.
///
/// ```no_run
/// use std::cell::Cell;
/// use std::rc::Rc;
///
/// use grpc_compio::client::Endpoint;
/// use grpc_compio_orca::client::LoadReportInterceptor;
///
/// let cpu = Rc::new(Cell::new(0.0));
/// let seen = cpu.clone();
/// let channel = Endpoint::from_static("http://[::1]:50051")
///     .connect_lazy()
///     .interceptor(LoadReportInterceptor::new(move |report| {
///         seen.set(report.cpu_utilization);
///     }));
/// // Make generated clients with `channel` as usual.
/// ```
#[derive(Clone)]
pub struct LoadReportInterceptor {
    listener: Rc<dyn Fn(&OrcaLoadReport)>,
}

/// The old name of [`LoadReportInterceptor`].
#[deprecated(since = "0.14.0", note = "renamed to `LoadReportInterceptor`")]
pub type LoadReportLayer = LoadReportInterceptor;

impl LoadReportInterceptor {
    /// An interceptor calling `listener` with each call's report.
    pub fn new(listener: impl Fn(&OrcaLoadReport) + 'static) -> Self {
        LoadReportInterceptor {
            listener: Rc::new(listener),
        }
    }
}

impl fmt::Debug for LoadReportInterceptor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LoadReportInterceptor")
            .finish_non_exhaustive()
    }
}

impl ClientInterceptor for LoadReportInterceptor {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        next: ClientNext<'_>,
    ) -> Result<ClientStream, Status> {
        let stream = next.run(path, request).await?;
        let listener = Rc::clone(&self.listener);
        stream.hook(LoadReportHook::new(move |report| listener(report)));
        Ok(stream)
    }
}
