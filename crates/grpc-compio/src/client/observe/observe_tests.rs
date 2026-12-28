//! A channel's observers: endpoint observers on a channel, spans that
//! ended, and a stream that reached the caller without the channel's
//! opening.

use std::sync::Mutex;
use std::task::{Context, Poll};

use bytes::Bytes;
use http::HeaderMap;

use super::*;
use crate::client::call::CallOptions;
use crate::client::transport::{CallStream, Head, Reset, StreamClosed};
use crate::codec::Chunk;
use crate::service::{CallSpan, OverloadEvent};
use crate::transport::header_limits::HeaderLimits;

/// Records what its calls do, in order.
#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<String>>>);

impl Log {
    fn push(&self, event: &str) {
        self.0.lock().unwrap().push(event.to_owned());
    }

    fn all(&self) -> Vec<String> {
        self.0.lock().unwrap().clone()
    }
}

impl CallObserver for Log {
    type Span = Log;

    fn on_start(&self, _call: &CallInfo<'_>) -> Log {
        self.push("start");
        self.clone()
    }

    fn on_overload(&self, _event: OverloadEvent) {
        self.push("overload");
    }
}

impl CallSpan for Log {
    fn on_request_end(&self) {
        self.push("request end");
    }

    fn on_response_headers(&self, _metadata: &MetadataMap) {
        self.push("headers");
    }

    fn on_message_sent_bytes(&self, _size: usize) {
        self.push("sent");
    }

    fn on_cancel(&self) {
        self.push("cancel");
    }

    fn on_end(self, status: &Status, _elapsed: Duration) {
        self.push(&format!("end {:?}", status.code()));
    }
}

/// An endpoint's observers count themselves in its debug form, and one on
/// a channel hears overload events.
#[test]
fn an_endpoint_observer_on_a_channel_hears_overload() {
    let log = Log::default();
    let mut observers = EndpointObservers::default();
    observers.push(log.clone());
    assert_eq!(format!("{observers:?}"), "1 CallObserver(s)");
    let shared = Shared(observers.0[0].clone());
    shared.overload(OverloadEvent::CallShed { peer: None });
    assert_eq!(log.all(), ["overload"]);
}

/// Spans that ended ignore every later event, and end only once.
#[test]
fn spans_that_ended_ignore_later_events() {
    crate::rt::test(|| async {
        let log = Log::default();
        let metadata = MetadataMap::new();
        let info = CallInfo::client("/test.Svc/Call", None, &metadata, None, None);
        let spans = ObservedSpans::new(Spans(vec![log.start(&info)]), rt::now());
        spans.on_half_close();
        spans.end(&Status::internal("over"));
        spans.end(&Status::unknown("again"));
        spans.on_message_sent(1);
        spans.on_half_close();
        spans.on_headers(&MetadataMap::new());
        spans.on_cancel();
        drop(spans);
        assert_eq!(log.all(), ["start", "request end", "end Internal"]);
    });
}

/// A stream that answers nothing and takes nothing.
struct Silent;

impl CallStream for Silent {
    fn poll_capacity(
        &mut self,
        _cx: &mut Context<'_>,
        _len: usize,
    ) -> Poll<Result<(), StreamClosed>> {
        Poll::Pending
    }

    fn send_data(&mut self, _chunk: Chunk) -> Result<(), StreamClosed> {
        Err(StreamClosed)
    }

    fn close_send(&mut self) {}

    fn reset(&mut self, _reset: Reset) {}

    fn poll_head(&mut self, _cx: &mut Context<'_>, _expired: bool) -> Poll<Result<Head, Status>> {
        Poll::Pending
    }

    fn poll_data(
        &mut self,
        _cx: &mut Context<'_>,
        _expired: bool,
    ) -> Poll<Option<Result<Bytes, Status>>> {
        Poll::Pending
    }

    fn poll_trailers(&mut self, _cx: &mut Context<'_>) -> Poll<Option<HeaderMap>> {
        Poll::Pending
    }

    fn release_capacity(&mut self, _n: usize) {}
}

/// A stream that reached the caller without the channel's opening (an
/// interceptor made it) still carries the call's spans: they see it end.
#[test]
fn a_stream_made_past_the_opening_carries_the_spans() {
    crate::rt::test(|| async {
        let log = Log::default();
        let mut observers = ClientObservers::default();
        observers.push(Rc::new(log.clone()));
        let stream = observers
            .call(
                "/test.Svc/Call",
                Request::new(()),
                |_| None,
                |_request| async {
                    Ok(ClientStream::new(
                        Box::new(Silent),
                        CallOptions {
                            deadline: None,
                            max_message_len: 1024,
                            cancel: None,
                            retry: None,
                            max_request_len: None,
                            on_headers: None,
                            socket: None,
                            header_limits: HeaderLimits::default(),
                        },
                    ))
                },
            )
            .await
            .unwrap();
        stream.close_send();
        drop(stream);
        assert_eq!(
            log.all(),
            ["start", "request end", "cancel", "end Cancelled"]
        );
    });
}

/// What an observer saw when its call started: the authority and the
/// telemetry label.
#[derive(Clone, Default)]
struct Seen(Arc<Mutex<Vec<Started>>>);

/// The authority and the telemetry label a call started with.
type Started = (Option<String>, Option<String>);

impl CallObserver for Seen {
    type Span = Log;

    fn on_start(&self, call: &CallInfo<'_>) -> Log {
        self.0.lock().unwrap().push((
            call.authority().map(str::to_owned),
            call.telemetry_label().map(str::to_owned),
        ));
        Log::default()
    }
}

/// A call with an authority, a telemetry label (gRFC A108) and a trace
/// span: its observers see the authority and the label, and start inside
/// the span.
#[test]
fn observers_see_the_calls_authority_and_label_inside_its_span() {
    crate::rt::test(|| async {
        let seen = Seen::default();
        let mut observers = ClientObservers::default();
        observers.push(Rc::new(seen.clone()));
        let mut request = Request::new(());
        request.set_authority(http::uri::Authority::from_static("example.test"));
        request
            .extensions_mut()
            .insert(TelemetryLabel::new("checkout"));
        request
            .extensions_mut()
            .insert(TraceSpan(tracing::Span::none()));
        let failed = observers
            .call(
                "/test.Svc/Call",
                request,
                |_| None,
                |_request| async { Err(Status::unavailable("no server")) },
            )
            .await;
        assert!(failed.is_err());
        assert_eq!(
            *seen.0.lock().unwrap(),
            [(Some("example.test".to_owned()), Some("checkout".to_owned()))]
        );
        assert_eq!(TelemetryLabel::new("checkout").as_str(), "checkout");
    });
}
