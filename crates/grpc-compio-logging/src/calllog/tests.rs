use std::time::Duration;

use grpc_compio::metadata::{MetadataMap, MetadataValue};
use grpc_compio::{Code, Status};

use super::*;
use crate::capture::{Event, Recorder, Side};
use crate::test_logs::capture;

#[test]
fn events_and_limits_of_a_rule() {
    let rule = Rule::all()
        .events(Events::ALL.without(EventKind::ClientHalfClose))
        .payloads(8, 2);
    let log = CallLog::new(Config::new().client(rule));
    let logged = capture(|| {
        assert!(log.inner.start(Side::Server, "/a.B/C").is_none());
        let call = log.inner.start(Side::Client, "/a.B/C").unwrap();
        let mut metadata = MetadataMap::new();
        metadata.insert("x-a", MetadataValue::from_static("1"));
        metadata.insert("x-bb", MetadataValue::from_static("22"));
        call.record(Event::ClientHeader {
            metadata: &metadata,
            authority: Some("host"),
            timeout: Some(Duration::from_millis(1500)),
            peer: Some("10.0.0.1:5000".parse().unwrap()),
        });
        call.record(Event::ClientMessage(b"abc"));
        call.record(Event::ClientHalfClose);
        let mut status = Status::with_details(Code::Aborted, "stop", b"\x01".to_vec().into());
        status
            .metadata_mut()
            .insert("x-t", MetadataValue::from_static("t"));
        call.record(Event::ServerTrailer {
            metadata: status.metadata(),
            status: &status,
            peer: None,
        });
        call.record(Event::Cancel);
    });
    let kinds: Vec<_> = logged.iter().map(|e| e.message.as_str()).collect();
    assert_eq!(
        kinds,
        [
            "client_header",
            "client_message",
            "server_trailer",
            "cancel"
        ]
    );
    assert!(logged.iter().all(|e| e.target == "grpc_compio::calllog"));
    let seq: Vec<_> = logged
        .iter()
        .map(|e| e.field("sequence_id").unwrap())
        .collect();
    assert_eq!(
        seq,
        ["1", "2", "3", "4"],
        "only logged entries are numbered"
    );
    let id = logged[0].field("call_id").unwrap();
    assert!(logged.iter().all(|e| e.field("call_id") == Some(id)));

    let header = &logged[0];
    assert_eq!(header.field("logger"), Some("CLIENT"));
    assert_eq!(header.field("service_name"), Some("a.B"));
    assert_eq!(header.field("method_name"), Some("C"));
    assert_eq!(header.field("authority"), Some("host"));
    assert_eq!(header.field("peer"), Some("10.0.0.1:5000"));
    assert_eq!(header.field("timeout_us"), Some("1500000"));
    assert_eq!(header.field("metadata"), Some(r#"{"x-a":"1"}"#));
    assert_eq!(
        header.field("payload_truncated"),
        Some("true"),
        "x-bb did not fit"
    );
    assert_eq!(header.field("message_data"), None);

    let message = &logged[1];
    assert_eq!(message.field("message_length"), Some("3"));
    assert_eq!(message.field("message_data"), Some("YWI="));
    assert_eq!(message.field("payload_truncated"), Some("true"));
    assert_eq!(message.field("metadata"), None);

    let trailer = &logged[2];
    assert_eq!(trailer.field("status_code"), Some("ABORTED"));
    assert_eq!(trailer.field("status_message"), Some("stop"));
    assert_eq!(trailer.field("status_details"), Some("AQ=="));
    assert_eq!(trailer.field("metadata"), Some(r#"{"x-t":"t"}"#));
    assert_eq!(trailer.field("payload_truncated"), None);

    // A cancel carries nothing but the call.
    let cancel = &logged[3];
    for field in ["metadata", "status_code", "message_length", "timeout_us"] {
        assert_eq!(cancel.field(field), None, "{field}");
    }
}

#[test]
fn binary_metadata_is_base64() {
    let log = CallLog::new(Config::new().server(Rule::all().payloads(usize::MAX, usize::MAX)));
    let logged = capture(|| {
        let call = log.inner.start(Side::Server, "/a.B/C").unwrap();
        let mut metadata = MetadataMap::new();
        metadata.insert_bin("x-c-bin", MetadataValue::from_bytes(b"\x00\x01"));
        call.record(Event::ServerHeader {
            metadata: &metadata,
            peer: None,
        });
        // A status without details has none.
        let status = Status::ok("");
        call.record(Event::ServerTrailer {
            metadata: &MetadataMap::new(),
            status: &status,
            peer: None,
        });
    });
    assert_eq!(logged[0].field("logger"), Some("SERVER"));
    assert_eq!(logged[0].field("metadata"), Some(r#"{"x-c-bin":"AAE="}"#));
    assert_eq!(logged[1].field("status_code"), Some("OK"));
    assert_eq!(logged[1].field("status_details"), None);
    assert_eq!(logged[1].field("metadata"), Some("{}"));
}

#[test]
fn no_subscriber_logs_no_call() {
    let log = CallLog::new(Config::new().client(Rule::all()));
    // No subscriber is interested in the target here.
    assert!(log.inner.start(Side::Client, "/a.B/C").is_none());
}

#[test]
fn every_code_has_its_name() {
    use crate::emit::code_name;
    let names: Vec<_> = (0..17).map(|c| code_name(Code::from_i32(c))).collect();
    assert_eq!(names[0], "OK");
    assert_eq!(names[4], "DEADLINE_EXCEEDED");
    assert_eq!(names[16], "UNAUTHENTICATED");
    let unique: std::collections::BTreeSet<_> = names.iter().collect();
    assert_eq!(unique.len(), 17);
}
