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
    // No subscriber: the span is disabled and nothing is recorded.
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
    let mut trace = CallTrace::client("/pkg.Echo/Say", CallType::Unary);
    assert!(trace.span().is_disabled());
    assert!(trace.start_attempt(0, 0, false).is_none());
    assert!(trace.attempts.is_empty());
    trace.retry_delay(Duration::from_millis(1));
    trace.connected(None, None);
    trace.end(&Status::ok(""));
}
