use std::cell::RefCell;
use std::rc::Rc;
use std::time::{Duration, UNIX_EPOCH};

use grpc_compio::metadata::{MetadataMap, MetadataValue};
use grpc_compio::{Code, Status};

use super::*;
use crate::capture::{Event, Recorder, Side};

#[test]
fn dates() {
    for (secs, want) in [
        (0, "1970-01-01T00:00:00.000000000Z"),
        (951_782_400, "2000-02-29T00:00:00.000000000Z"),
        (1_766_050_200, "2025-12-18T09:30:00.000000000Z"),
        (4_107_542_399, "2100-02-28T23:59:59.000000000Z"),
        (4_107_542_400, "2100-03-01T00:00:00.000000000Z"),
    ] {
        assert_eq!(rfc3339(UNIX_EPOCH + Duration::from_secs(secs)), want);
    }
    let t = UNIX_EPOCH + Duration::new(1, 5);
    assert_eq!(rfc3339(t), "1970-01-01T00:00:01.000000005Z");
}

fn memory() -> (Rc<RefCell<Vec<LogEntry>>>, impl LogSink) {
    let entries = Rc::new(RefCell::new(Vec::new()));
    let sink = {
        let entries = entries.clone();
        move |entry| entries.borrow_mut().push(entry)
    };
    (entries, sink)
}

#[test]
fn events_and_limits_of_a_rule() {
    let (entries, sink) = memory();
    let rule = Rule::all()
        .events(Events::ALL.without(EventKind::ClientHalfClose))
        .payloads(8, 2);
    let log = CallLog::new(Config::new().client(rule), sink);
    assert!(log.inner.start(Side::Server, "/a.B/C").is_none());
    let call = log.inner.start(Side::Client, "/a.B/C").unwrap();
    let mut metadata = MetadataMap::new();
    metadata.insert("x-a", MetadataValue::from_static("1"));
    metadata.insert("x-bb", MetadataValue::from_static("22"));
    call.record(Event::ClientHeader {
        metadata: &metadata,
        authority: None,
        timeout: Some(Duration::from_millis(1500)),
        peer: None,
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
    });
    let entries = entries.borrow();
    let kinds: Vec<_> = entries.iter().map(|e| e.kind).collect();
    assert_eq!(
        kinds,
        [
            EventKind::ClientHeader,
            EventKind::ClientMessage,
            EventKind::ServerTrailer
        ]
    );
    let seq: Vec<_> = entries.iter().map(|e| e.sequence_id).collect();
    assert_eq!(seq, [1, 2, 3], "only logged entries are numbered");
    let header = &entries[0];
    assert_eq!(
        (header.service_name.as_str(), header.method_name.as_str()),
        ("a.B", "C")
    );
    assert_eq!(header.payload.metadata, [("x-a".into(), b"1".to_vec())]);
    assert!(header.payload_truncated, "x-bb did not fit");
    let message = &entries[1];
    assert_eq!(message.payload.message_length, Some(3));
    assert_eq!(message.payload.message.as_deref(), Some(&b"ab"[..]));
    assert!(message.payload_truncated);
    let trailer = &entries[2];
    assert_eq!(trailer.payload.status_code, Some(Code::Aborted));
    assert!(!trailer.payload_truncated);

    let json = header.to_json();
    assert_eq!(json["type"], "CLIENT_HEADER");
    assert_eq!(json["logger"], "CLIENT");
    assert_eq!(json["serviceName"], "a.B");
    assert_eq!(json["payload"]["metadata"]["x-a"], "1");
    assert_eq!(json["payload"]["timeout"], "1.5s");
    assert_eq!(json["payloadTruncated"], true);
    let json = message.to_json();
    assert_eq!(json["payload"]["message"], "YWI=");
    assert_eq!(json["payload"]["messageLength"], 3);
    let json = trailer.to_json();
    assert_eq!(json["payload"]["statusCode"], "ABORTED");
    assert_eq!(json["payload"]["statusMessage"], "stop");
    assert_eq!(json["payload"]["statusDetails"], "AQ==");
    assert_eq!(json["payload"]["metadata"]["x-t"], "t");
    assert!(json.get("payloadTruncated").is_none());
}
