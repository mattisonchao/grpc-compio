//! Client call observers: the channel's [`CallObserver`]s, and the spans of
//! one call, which see it through a [`Tap`].

use std::cell::{Cell, RefCell};
use std::fmt;
use std::future::Future;
use std::rc::Rc;
use std::sync::Arc;
use std::time::{Duration, Instant};

use super::tap::Tap;
use super::{ClientStream, RetryStats};
use crate::metadata::MetadataMap;
use crate::service::{CallInfo, CallObserver, CallType, DynObserver, OverloadEvent, Spans};
use crate::{GrpcMethod, Request, Status, rt};

/// A `CallObserver` an endpoint holds: `Send`, so the endpoint stays so.
pub(crate) trait SendObserver: DynObserver + Send + Sync {}

impl<O: CallObserver + Send + Sync> SendObserver for O {}

/// A per-call attribute, in the request's extensions: a label of the
/// application's own for the call's metrics ([gRFC A108]), as gRPC C++'s
/// `TelemetryLabel`. Metrics observers record it as the optional label
/// `grpc.client.call.custom` when asked to (`OtelObserver::optional_labels`),
/// on every client call, attempt and retry metric; it is empty for a call
/// without one. Observers read it from
/// [`CallInfo::telemetry_label`](crate::service::CallInfo::telemetry_label),
/// load-balancing policies from the pick's extensions.
///
/// ```
/// use grpc_compio::Request;
/// use grpc_compio::client::TelemetryLabel;
///
/// let mut request = Request::new(());
/// request.extensions_mut().insert(TelemetryLabel::new("checkout"));
/// assert_eq!(request.extensions().get::<TelemetryLabel>().unwrap().as_str(), "checkout");
/// ```
///
/// [gRFC A108]: https://github.com/grpc/proposal/blob/master/A108-otel-custom-per-call-label.md
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TelemetryLabel(Arc<str>);

impl TelemetryLabel {
    /// The label `value`.
    pub fn new(value: impl Into<Arc<str>>) -> Self {
        TelemetryLabel(value.into())
    }

    /// Its value.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// The observers an endpoint gives the channels made from it.
#[derive(Clone, Default)]
pub(crate) struct EndpointObservers(Vec<Arc<dyn SendObserver>>);

impl fmt::Debug for EndpointObservers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} CallObserver(s)", self.0.len())
    }
}

impl EndpointObservers {
    pub(crate) fn push(&mut self, observer: impl CallObserver + Send + Sync) {
        self.0.push(Arc::new(observer));
    }
}

/// An endpoint's observer, on one channel.
struct Shared(Arc<dyn SendObserver>);

impl DynObserver for Shared {
    fn start(&self, call: &CallInfo<'_>) -> Box<dyn crate::service::DynSpan> {
        self.0.start(call)
    }

    fn overload(&self, event: OverloadEvent) {
        self.0.overload(event);
    }
}

/// The observers of a channel handle, and the spans of its calls that are
/// on their way to a stream.
#[derive(Clone, Default)]
pub(crate) struct ClientObservers(Option<Rc<Observers>>);

struct Observers {
    list: Vec<Rc<dyn DynObserver>>,
    /// Spans of calls going through the channel's interceptors, by the id their
    /// request carries ([`Observed`]): the channel's own opening takes them,
    /// so they see every event of the stream from its start.
    parked: RefCell<Vec<(u64, ObservedSpans)>>,
}

/// The id of a call's parked spans, in its request's extensions.
#[derive(Clone, Copy, Debug)]
pub(crate) struct Observed(u64);

/// The span of a call made by a generated client (`grpc.client`), which its
/// observers start in.
#[derive(Clone)]
pub(crate) struct TraceSpan(pub(crate) tracing::Span);

thread_local! {
    static NEXT_ID: Cell<u64> = const { Cell::new(0) };
}

impl ClientObservers {
    /// The observers of a channel made from an endpoint with `observers`.
    pub(crate) fn from_endpoint(observers: &EndpointObservers) -> Self {
        let mut this = ClientObservers::default();
        for observer in &observers.0 {
            this.push(Rc::new(Shared(observer.clone())));
        }
        this
    }

    /// Whether there are no observers.
    pub(crate) fn is_empty(&self) -> bool {
        self.0.is_none()
    }

    /// These observers and `observer`, after them.
    pub(crate) fn push(&mut self, observer: Rc<dyn DynObserver>) {
        let mut list = self.0.as_ref().map_or_else(Vec::new, |o| o.list.clone());
        list.push(observer);
        self.0 = Some(Rc::new(Observers {
            list,
            parked: RefCell::new(Vec::new()),
        }));
    }

    /// Starts the spans of a call to `path` made with `request`, if there
    /// are observers, and parks them under an id the request now carries.
    fn start(
        &self,
        path: &str,
        request: &mut Request<()>,
        deadline: Option<Instant>,
    ) -> Option<Parked<'_>> {
        let observers = self.0.as_deref()?;
        let start = rt::now();
        let call_type = match request.extensions().get::<GrpcMethod<'static>>() {
            Some(_) => request.extensions().get::<CallType>().copied(),
            None => None,
        };
        let authority = request.authority().map(|a| a.as_str());
        let label = request.extensions().get::<TelemetryLabel>();
        let info = CallInfo::client(path, authority, request.metadata(), call_type, deadline)
            .with_telemetry_label(label.map(TelemetryLabel::as_str));
        // Observers start in the call's span, when it has one, so what
        // they record joins the call's trace.
        let start_all = || Spans(observers.list.iter().map(|o| o.start(&info)).collect());
        let spans = match request.extensions().get::<TraceSpan>() {
            Some(span) => span.0.in_scope(start_all),
            None => start_all(),
        };
        let id = NEXT_ID.with(|next| next.replace(next.get() + 1));
        observers
            .parked
            .borrow_mut()
            .push((id, ObservedSpans::new(spans, start)));
        request.extensions_mut().insert(Observed(id));
        Some(Parked { observers, id })
    }

    /// Runs `call` on `request` (through the interceptors, to the opening),
    /// with the call observed if there are observers: its spans start now, are
    /// parked for [`open`](Self::open) to attach to the stream, and end with
    /// the call if it never gets that far.
    pub(crate) async fn call<F>(
        &self,
        path: &str,
        mut request: Request<()>,
        deadline: impl FnOnce(&Request<()>) -> Option<Instant>,
        call: impl FnOnce(Request<()>) -> F,
    ) -> Result<ClientStream, Status>
    where
        F: Future<Output = Result<ClientStream, Status>>,
    {
        if self.0.is_none() {
            return call(request).await;
        }
        let deadline = deadline(&request);
        let Some(parked) = self.start(path, &mut request, deadline) else {
            return call(request).await; // coverage: unreachable (start returns None only without observers, which returned earlier)
        };
        let stream = call(request).await;
        // Still parked: the call never reached the opening (an interceptor
        // answered it, or failed it).
        if let Some(spans) = parked.take() {
            match &stream {
                Ok(stream) => stream.observe(spans),
                Err(status) => spans.end(status),
            }
        }
        stream
    }

    /// Opens the call of `request` with `open`, attaching its parked spans
    /// to the stream, so they see it from its start.
    pub(crate) async fn open<F>(
        &self,
        request: Request<()>,
        open: impl FnOnce(Request<()>) -> F,
    ) -> Result<ClientStream, Status>
    where
        F: Future<Output = Result<ClientStream, Status>>,
    {
        let spans = self.take(&request);
        let stream = open(request).await;
        if let Some(spans) = spans {
            match &stream {
                Ok(stream) => stream.observe(spans),
                Err(status) => spans.end(status),
            }
        }
        stream
    }

    /// Takes the spans parked for the call of `request`, if they are this
    /// channel's.
    fn take<T>(&self, request: &Request<T>) -> Option<ObservedSpans> {
        let id = request.extensions().get::<Observed>()?.0;
        take(self.0.as_deref()?, id)
    }
}

fn take(observers: &Observers, id: u64) -> Option<ObservedSpans> {
    let mut parked = observers.parked.borrow_mut();
    let i = parked.iter().position(|(parked, _)| *parked == id)?;
    Some(parked.swap_remove(i).1)
}

/// A call's spans, parked while it goes through the interceptors. Dropped (the
/// call's future was dropped while opening), the spans end `Cancelled`.
pub(crate) struct Parked<'a> {
    observers: &'a Observers,
    id: u64,
}

impl Parked<'_> {
    /// The spans, unless the channel's opening took them.
    pub(crate) fn take(self) -> Option<ObservedSpans> {
        take(self.observers, self.id)
    }
}

impl Drop for Parked<'_> {
    fn drop(&mut self) {
        drop(take(self.observers, self.id));
    }
}

/// The spans of one call: they end once, with the call, or `Cancelled` if
/// dropped before.
pub(crate) struct ObservedSpans {
    spans: RefCell<Option<Spans>>,
    start: Instant,
}

impl ObservedSpans {
    fn new(spans: Spans, start: Instant) -> Self {
        ObservedSpans {
            spans: RefCell::new(Some(spans)),
            start,
        }
    }

    fn each(&self, event: impl Fn(&dyn crate::service::ClientSpan)) {
        if let Some(spans) = &*self.spans.borrow() {
            spans.each(event);
        }
    }

    /// Ends the spans with `status`, if they haven't ended.
    pub(crate) fn end(&self, status: &Status) {
        let spans = self.spans.borrow_mut().take();
        if let Some(spans) = spans {
            spans.end(status, self.elapsed());
        }
    }

    fn elapsed(&self) -> Duration {
        rt::now().saturating_duration_since(self.start)
    }
}

impl Drop for ObservedSpans {
    fn drop(&mut self) {
        if let Some(spans) = self.spans.get_mut().take() {
            spans.cancel();
            spans.end(&Status::cancelled("the call was dropped"), self.elapsed());
        }
    }
}

impl Tap for ObservedSpans {
    fn on_message_queued(&self, message: &[u8]) {
        self.each(|s| s.request_message(message));
    }

    fn on_message_sent(&self, size: usize) {
        self.each(|s| s.sent_bytes(size));
    }

    fn on_half_close(&self) {
        if let Some(spans) = &*self.spans.borrow() {
            spans.request_end();
        }
    }

    fn on_headers(&self, headers: &MetadataMap) {
        if let Some(spans) = &*self.spans.borrow() {
            spans.response_headers(headers);
        }
    }

    fn on_message_received(&self, message: &[u8], size: usize) {
        self.each(|s| s.response_message(message, size));
    }

    fn on_trailers(&self, trailers: &MetadataMap) {
        self.each(|s| s.response_trailers(trailers));
    }

    fn on_optional_label(&self, key: &str, value: &str) {
        self.each(|s| s.optional_label(key, value));
    }

    fn on_remote_addr(&self, addr: std::net::SocketAddr) {
        self.each(|s| s.remote_addr(addr));
    }

    fn on_attempt_end(&self, status: &Status, transparent_retry: bool) {
        self.each(|s| s.attempt_end(status, transparent_retry));
    }

    fn on_cancel(&self) {
        if let Some(spans) = &*self.spans.borrow() {
            spans.cancel();
        }
    }

    fn on_end(&self, status: &Status, retry_stats: RetryStats) {
        self.each(|s| s.retry_stats(retry_stats));
        self.end(status);
    }
}

#[cfg(test)]
mod observe_tests;
