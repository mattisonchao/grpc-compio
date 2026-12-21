use super::*;
use std::rc::Rc;

use crate::metadata::MetadataValue;

fn double(field: u8, value: f64) -> Vec<u8> {
    let mut out = vec![field << 3 | 1];
    out.extend_from_slice(&value.to_le_bytes());
    out
}

/// A `map<string, double>` entry of field `field`.
fn entry(field: u8, key: &str, value: f64) -> Vec<u8> {
    let mut body = vec![0x0a, key.len() as u8];
    body.extend_from_slice(key.as_bytes());
    body.extend(double(2, value));
    let mut out = vec![field << 3 | 2, body.len() as u8];
    out.extend(body);
    out
}

fn report_bytes() -> Vec<u8> {
    let mut msg = double(1, 0.5);
    msg.extend(double(2, 0.9));
    // rps (a varint) and request_cost (a map): skipped.
    msg.extend([3 << 3, 0x96, 0x01]);
    msg.extend(entry(4, "cost", 9.0));
    msg.extend(entry(5, "gpu", 0.7));
    msg.extend(entry(8, "queue", 3.0));
    msg.extend(entry(8, "", 1.0));
    msg.extend(double(6, 120.0));
    msg.extend(double(7, 4.0));
    msg.extend(double(9, 0.25));
    msg
}

#[test]
fn decodes_the_fields_policies_use() {
    let report = decode(&report_bytes()).unwrap();
    assert_eq!(
        report,
        LoadReport {
            cpu_utilization: 0.5,
            mem_utilization: 0.9,
            utilization: Rc::from([("gpu".into(), 0.7)]),
            named_metrics: Rc::from([("queue".into(), 3.0), ("".into(), 1.0)]),
            application_utilization: 0.25,
            qps: 120.0,
            eps: 4.0,
        }
    );
    assert_eq!(decode(&[]), Some(LoadReport::default()));
}

#[test]
fn malformed_reports_are_dropped() {
    let bytes = report_bytes();
    assert!(decode(&bytes[..bytes.len() - 1]).is_none());
    assert!(decode(&[1 << 3 | 3]).is_none());
    assert!(decode(&[0x80]).is_none());
    // A map entry that doesn't decode, or isn't UTF-8.
    assert!(decode(&[5 << 3 | 2, 1, 0x08]).is_none());
    assert!(decode(&[5 << 3 | 2, 3, 0x0a, 1, 0xff]).is_none());
    assert!(decode(&[5 << 3 | 2, 2, 0x11, 0]).is_none());
}

#[test]
fn reads_the_trailer() {
    let mut trailers = MetadataMap::new();
    assert!(from_trailers(&trailers).is_none());
    trailers.insert_bin(TRAILER, MetadataValue::from_bytes(&report_bytes()));
    assert_eq!(from_trailers(&trailers).unwrap().qps, 120.0);
}
