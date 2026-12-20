use std::time::Duration;

use base64::Engine;
use base64::engine::general_purpose::STANDARD;
use prost::Message as _;

use grpc_compio::metadata::{MetadataMap, MetadataValue};
use grpc_compio::{Code, Status};

use super::binary_log::{address, log_message, log_metadata, log_trailer};
use super::pb::grpc_log_entry::{EventType, Logger, Payload};
use super::pb::{GrpcLogEntry, Metadata};
use super::*;
use crate::capture::{Event, Recorder, Side};
use crate::test_logs::capture;

fn metadata(pairs: &[(&'static str, &'static str)]) -> MetadataMap {
    let mut map = MetadataMap::new();
    for (k, v) in pairs {
        map.append(*k, MetadataValue::from_static(v));
    }
    map
}

fn keys(m: &Metadata) -> Vec<&str> {
    m.entry.iter().map(|e| e.key.as_str()).collect()
}

#[test]
fn metadata_leaves_out_grpc_and_transport_keys() {
    let mut map = metadata(&[
        ("x-a", "1"),
        ("grpc-timeout", "1S"),
        ("content-type", "application/grpc"),
        ("user-agent", "me"),
        ("te", "trailers"),
        ("x-b", "2"),
    ]);
    map.insert_bin("x-c-bin", MetadataValue::from_bytes(b"\x00\x01"));
    let (logged, truncated) = log_metadata(&map, usize::MAX);
    assert!(!truncated);
    assert_eq!(keys(&logged), ["x-a", "x-b", "x-c-bin"]);
    assert_eq!(logged.entry[2].value, b"\x00\x01", "binary values decoded");
}

#[test]
fn metadata_limit_keeps_what_fits_in_order() {
    let mut map = metadata(&[("x-a", "1234"), ("x-b", "12"), ("x-c", "1")]);
    map.insert_bin("grpc-trace-bin", MetadataValue::from_bytes(b"trace"));
    // x-a is 7 bytes, x-b 5, x-c 4.
    let (logged, truncated) = log_metadata(&map, 12);
    assert_eq!(keys(&logged), ["x-a", "x-b", "grpc-trace-bin"]);
    assert!(truncated);
    let (logged, truncated) = log_metadata(&map, 16);
    assert_eq!(keys(&logged), ["x-a", "x-b", "x-c", "grpc-trace-bin"]);
    assert!(!truncated);
    let (logged, truncated) = log_metadata(&map, 0);
    assert_eq!(keys(&logged), ["grpc-trace-bin"]);
    assert!(truncated);
    // Once one is left out, later ones are too, even if they'd fit.
    let (logged, truncated) = log_metadata(&map, 4);
    assert_eq!(keys(&logged), ["grpc-trace-bin"]);
    assert!(truncated);
}

#[test]
fn message_limit() {
    let (m, t) = log_message(b"hello", usize::MAX);
    assert_eq!((m.length, m.data.as_slice(), t), (5, &b"hello"[..], false));
    let (m, t) = log_message(b"hello", 2);
    assert_eq!((m.length, m.data.as_slice(), t), (5, &b"he"[..], true));
    let (m, t) = log_message(b"hello", 0);
    assert_eq!((m.length, m.data.as_slice(), t), (5, &b""[..], true));
    let (m, t) = log_message(b"", 0);
    assert_eq!((m.length, t), (0, false));
}

#[test]
fn trailer_has_the_status() {
    let mut status = Status::with_details(Code::NotFound, "gone", b"details".to_vec().into());
    status
        .metadata_mut()
        .insert("x-t", MetadataValue::from_static("v"));
    let (trailer, truncated) = log_trailer(status.metadata(), &status, usize::MAX);
    assert!(!truncated);
    assert_eq!(trailer.status_code, 5);
    assert_eq!(trailer.status_message, "gone");
    assert_eq!(trailer.status_details, b"details");
    assert_eq!(keys(trailer.metadata.as_ref().unwrap()), ["x-t"]);
}

#[test]
fn addresses() {
    let v4 = address("10.0.0.1:80".parse().unwrap());
    assert_eq!(v4.r#type, pb::address::Type::Ipv4 as i32);
    assert_eq!((v4.address.as_str(), v4.ip_port), ("10.0.0.1", 80));
    let v6 = address("[2001:db8:0:0:0:0:0:1]:443".parse().unwrap());
    assert_eq!(v6.r#type, pb::address::Type::Ipv6 as i32);
    assert_eq!((v6.address.as_str(), v6.ip_port), ("2001:db8::1", 443));
}

#[test]
fn records_number_their_entries() {
    let log = BinaryLog::new("a.B/*{h:0;m:1}".parse().unwrap());
    let logged = capture(|| {
        assert!(log.inner.start(Side::Client, "/x.Y/Z").is_none());
        let call = log.inner.start(Side::Client, "/a.B/C").unwrap();
        let md = metadata(&[("x-a", "1")]);
        call.record(Event::ClientHeader {
            metadata: &md,
            authority: None,
            timeout: Some(Duration::from_millis(1500)),
            peer: None,
        });
        call.record(Event::ClientMessage(b"ab"));
        call.record(Event::ClientHalfClose);
        call.record(Event::Cancel);
    });
    assert!(logged.iter().all(|e| e.target == "grpc_compio::binarylog"));
    let entries: Vec<GrpcLogEntry> = logged
        .iter()
        .map(|e| {
            let bytes = STANDARD.decode(e.field("grpc_log_entry").unwrap()).unwrap();
            GrpcLogEntry::decode(&bytes[..]).unwrap()
        })
        .collect();
    // The event's own fields agree with the entry.
    assert_eq!(logged[0].field("method_name"), Some("C"));
    assert_eq!(logged[0].field("service_name"), Some("a.B"));
    assert_eq!(logged[1].field("message_data"), Some("YQ=="));
    assert_eq!(logged[1].field("message_length"), Some("2"));
    let seq: Vec<_> = entries.iter().map(|e| e.sequence_id_within_call).collect();
    assert_eq!(seq, [1, 2, 3, 4]);
    assert!(entries.iter().all(|e| e.call_id == entries[0].call_id));
    assert!(entries.iter().all(|e| e.logger == Logger::Client as i32));
    let Some(Payload::ClientHeader(header)) = &entries[0].payload else {
        panic!("{:?}", entries[0]);
    };
    assert_eq!(header.method_name, "/a.B/C");
    assert_eq!(
        header.timeout,
        Some(prost_types::Duration {
            seconds: 1,
            nanos: 500_000_000
        })
    );
    assert!(entries[0].payload_truncated, "no header bytes allowed");
    assert!(entries[1].payload_truncated, "one message byte allowed");
    assert_eq!(entries[3].r#type, EventType::Cancel as i32);
}
