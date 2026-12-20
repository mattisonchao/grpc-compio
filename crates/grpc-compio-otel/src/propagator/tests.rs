use super::*;

const TRACE: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const SPAN: &str = "00f067aa0ba902b7";

fn context(sampled: bool) -> SpanContext {
    let flags = match sampled {
        true => TraceFlags::SAMPLED,
        false => TraceFlags::default(),
    };
    SpanContext::new(
        TraceId::from_hex(TRACE).unwrap(),
        SpanId::from_hex(SPAN).unwrap(),
        flags,
        true,
        TraceState::default(),
    )
}

#[test]
fn traceparent_round_trips() {
    let header = traceparent(&context(true));
    assert_eq!(header, format!("00-{TRACE}-{SPAN}-01"));
    assert_eq!(parse_traceparent(&header, None), Some(context(true)));
    let unsampled = format!("00-{TRACE}-{SPAN}-00");
    assert_eq!(parse_traceparent(&unsampled, None), Some(context(false)));
}

#[test]
fn traceparent_keeps_tracestate() {
    let parsed = parse_traceparent(&format!("00-{TRACE}-{SPAN}-01"), Some("a=1,b=2")).unwrap();
    assert_eq!(parsed.trace_state().header(), "a=1,b=2");
    // A bad tracestate is dropped, not the parent.
    let parsed = parse_traceparent(&format!("00-{TRACE}-{SPAN}-01"), Some("no-separator")).unwrap();
    assert_eq!(parsed.trace_state().header(), "");
}

#[test]
fn traceparent_versions() {
    // A later version may add fields; version 00 may not; ff is invalid.
    let later = format!("cc-{TRACE}-{SPAN}-01-what-the-future-holds");
    assert!(parse_traceparent(&later, None).is_some());
    assert!(parse_traceparent(&format!("00-{TRACE}-{SPAN}-01-x"), None).is_none());
    assert!(parse_traceparent(&format!("ff-{TRACE}-{SPAN}-01"), None).is_none());
}

#[test]
fn bad_traceparents() {
    let zero_trace = "0".repeat(32);
    let zero_span = "0".repeat(16);
    for bad in [
        String::new(),
        "00".to_owned(),
        format!("00-{TRACE}-{SPAN}"),
        format!("00-{zero_trace}-{SPAN}-01"),
        format!("00-{TRACE}-{zero_span}-01"),
        format!("00-{}-{SPAN}-01", TRACE.to_uppercase()),
        format!("00-{TRACE}-{SPAN}-1"),
        format!("00-{TRACE}-{SPAN}-zz"),
        format!("0-{TRACE}-{SPAN}-01"),
        format!("00-{TRACE}a-{SPAN}-01"),
    ] {
        assert_eq!(parse_traceparent(&bad, None), None, "{bad}");
    }
}

#[test]
fn grpc_trace_bin_round_trips() {
    for sampled in [true, false] {
        let bytes = grpc_trace_bin(&context(sampled));
        assert_eq!(bytes.len(), 29);
        assert_eq!((bytes[0], bytes[1], bytes[18], bytes[27]), (0, 0, 1, 2));
        assert_eq!(parse_grpc_trace_bin(&bytes), Some(context(sampled)));
    }
}

#[test]
fn grpc_trace_bin_tolerates_what_it_may() {
    let bytes = grpc_trace_bin(&context(true));
    // No options field: not sampled.
    assert_eq!(parse_grpc_trace_bin(&bytes[..27]), Some(context(false)));
    // An unknown field ends parsing, keeping what came before.
    let mut longer = bytes.to_vec();
    longer.extend([9, 1, 2, 3]);
    assert_eq!(parse_grpc_trace_bin(&longer), Some(context(true)));
}

#[test]
fn bad_grpc_trace_bins() {
    let bytes = grpc_trace_bin(&context(true));
    let mut version = bytes;
    version[0] = 1;
    let mut zero = bytes;
    zero[2..18].fill(0);
    for bad in [
        &[][..],
        &bytes[..1],
        &bytes[..10],
        &bytes[..18],
        &version,
        &zero,
    ] {
        assert_eq!(parse_grpc_trace_bin(bad), None, "{bad:?}");
    }
}

#[test]
fn builder() {
    let p = OtelPropagator::default();
    assert!(p.w3c && !p.binary);
    let p = OtelPropagator::new().w3c(false).grpc_trace_bin(true);
    assert!(!p.w3c && p.binary);
}
