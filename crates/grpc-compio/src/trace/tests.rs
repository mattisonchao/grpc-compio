use super::*;

#[test]
fn splits_paths() {
    assert_eq!(split("/pkg.Echo/Say"), ("pkg.Echo", "Say"));
    assert_eq!(split("/x"), ("/x", ""));
    assert_eq!(call_type_name(None), "unknown");
    assert_eq!(
        call_type_name(Some(CallType::BidiStreaming)),
        "bidi_streaming"
    );
}

#[test]
fn a72_names() {
    let name = |prefix, path| A72Name { prefix, path }.to_string();
    assert_eq!(name("Sent", "/pkg.Echo/Say"), "Sent.pkg.Echo.Say");
    assert_eq!(name("Recv", "/x"), "Recv.x");
}

#[test]
fn message_sizes() {
    assert_eq!(
        MessageSize::new(None, 7, false),
        MessageSize {
            plain: Some(7),
            compressed: None
        }
    );
    assert_eq!(
        MessageSize::new(Some(9), 7, false),
        MessageSize {
            plain: Some(9),
            compressed: None
        }
    );
    assert_eq!(
        MessageSize::new(Some(9), 4, true),
        MessageSize {
            plain: Some(9),
            compressed: Some(4)
        }
    );
}

#[test]
fn micros_saturate() {
    assert_eq!(micros(Duration::from_millis(2)), 2000);
    assert_eq!(micros(Duration::MAX), u64::MAX);
}

#[cfg(feature = "server")]
#[test]
fn disabled_spans_cost_no_clock_read() {
    // No subscriber: the span is disabled and nothing is recorded. Another
    // test may have installed a global subscriber, so hide it here.
    crate::test_support::keep_a_second_dispatcher();
    let _none = tracing::subscriber::set_default(tracing::subscriber::NoSubscriber::default());
    let mut trace = CallTrace::server("/pkg.Echo/Say", None, None, None, None);
    assert!(trace.span().is_disabled());
    assert!(trace.started.is_none());
    trace.message_sent(MessageSize::new(None, 1, false));
    trace.message_received(MessageSize::new(None, 1, false));
    trace.end(&Status::ok(""));
}

#[cfg(feature = "client")]
#[test]
fn disabled_client_spans_make_no_attempts() {
    crate::test_support::keep_a_second_dispatcher();
    let _none = tracing::subscriber::set_default(tracing::subscriber::NoSubscriber::default());
    let mut trace = CallTrace::client("/pkg.Echo/Say", CallType::Unary);
    assert!(trace.span().is_disabled());
    assert!(trace.start_attempt(0, 0, false).is_none());
    assert!(trace.attempts.is_empty());
    trace.retry_delay(Duration::from_millis(1));
    trace.connected(None, None);
    trace.end(&Status::ok(""));
}

/// A subscriber that wants every span, so spans are enabled. The client
/// tests use it.
#[cfg(feature = "client")]
struct Everything;

#[cfg(feature = "client")]
impl tracing::Subscriber for Everything {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, _: &tracing::Event<'_>) {}
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// An enabled client span records no target or peer it wasn't given,
/// and its `Debug` shows the span.
#[cfg(feature = "client")]
#[test]
fn an_enabled_span_records_only_what_it_is_given() {
    // On a runtime: the clock is read when the span is enabled.
    rt::test(|| async {
        crate::test_support::keep_a_second_dispatcher();
        tracing::subscriber::with_default(Everything, || {
            let mut trace = CallTrace::client("/pkg.Echo/Say", CallType::Unary);
            assert!(trace.started.is_some());
            trace.connected(None, None);
            assert!(format!("{trace:?}").starts_with("CallTrace { span: "));
            trace.end(&Status::ok(""));
        });
    });
}

/// Hedging: attempt 0 is current, attempt 1 runs beside it and ends first;
/// the current attempt stays 0, and ending an unknown attempt does nothing
/// (#185).
#[cfg(feature = "client")]
#[test]
fn a_hedged_attempt_that_ends_first_leaves_the_current_one() {
    rt::test(|| async {
        crate::test_support::keep_a_second_dispatcher();
        tracing::subscriber::with_default(Everything, || {
            let mut trace = CallTrace::client("/pkg.Echo/Say", CallType::Unary);
            let _first = trace.start_attempt(0, 0, false);
            let _second = trace.start_attempt(1, 1, false);
            assert_eq!(trace.current, Some(0));
            trace.end_attempt(1, &Status::unavailable("hedge lost"));
            assert_eq!(trace.current, Some(0));
            assert_eq!(trace.attempts.len(), 1);
            trace.end_attempt(7, &Status::ok(""));
            assert_eq!(trace.attempts.len(), 1);
            trace.end_attempt(0, &Status::ok(""));
            assert_eq!(trace.current, None);
            trace.end(&Status::ok(""));
        });
    });
}
