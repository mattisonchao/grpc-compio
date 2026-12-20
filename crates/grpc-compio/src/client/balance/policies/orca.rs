//! ORCA load reports in call trailers: the `endpoint-load-metrics-bin`
//! trailer holds an `xds.data.orca.v3.OrcaLoadReport` message, of which the
//! policies use some numbers.

use super::LoadReport;
use crate::metadata::MetadataMap;

/// The trailer a server's per-call ORCA report comes in.
pub(crate) const TRAILER: &str = "endpoint-load-metrics-bin";

/// The report in `trailers`, if there is one that decodes.
pub(crate) fn from_trailers(trailers: &MetadataMap) -> Option<LoadReport> {
    let value = trailers.get_bin(TRAILER)?;
    decode(&value.to_bytes().ok()?)
}

/// Reads a varint at the start of `buf`, moving past it.
fn varint(buf: &mut &[u8]) -> Option<u64> {
    let mut value = 0u64;
    for shift in (0..64).step_by(7) {
        let (&byte, rest) = buf.split_first()?;
        *buf = rest;
        value |= u64::from(byte & 0x7f) << shift;
        if byte & 0x80 == 0 {
            return Some(value);
        }
    }
    None
}

fn take<'a>(buf: &mut &'a [u8], n: usize) -> Option<&'a [u8]> {
    if buf.len() < n {
        return None;
    }
    let (head, rest) = buf.split_at(n);
    *buf = rest;
    Some(head)
}

/// Decodes an `OrcaLoadReport`: `cpu_utilization` (1), `mem_utilization`
/// (2), `rps_fractional` (6), `eps` (7) and `application_utilization` (9),
/// all doubles, and the maps `utilization` (5) and `named_metrics` (8).
/// Other fields are skipped. `None` when the message is malformed.
pub(crate) fn decode(mut buf: &[u8]) -> Option<LoadReport> {
    let mut report = LoadReport::default();
    let (mut utilization, mut named_metrics) = (Vec::new(), Vec::new());
    while !buf.is_empty() {
        let key = varint(&mut buf)?;
        let (field, wire) = (key >> 3, key & 7);
        match wire {
            0 => {
                varint(&mut buf)?;
            }
            1 => {
                let bytes: [u8; 8] = take(&mut buf, 8)?.try_into().ok()?;
                let value = f64::from_le_bytes(bytes);
                match field {
                    1 => report.cpu_utilization = value,
                    2 => report.mem_utilization = value,
                    6 => report.qps = value,
                    7 => report.eps = value,
                    9 => report.application_utilization = value,
                    _ => {}
                }
            }
            2 => {
                let len = usize::try_from(varint(&mut buf)?).ok()?;
                let bytes = take(&mut buf, len)?;
                match field {
                    5 => utilization.push(entry(bytes)?),
                    8 => named_metrics.push(entry(bytes)?),
                    _ => {}
                }
            }
            5 => {
                take(&mut buf, 4)?;
            }
            _ => return None,
        }
    }
    if !utilization.is_empty() {
        report.utilization = utilization.into();
    }
    if !named_metrics.is_empty() {
        report.named_metrics = named_metrics.into();
    }
    Some(report)
}

/// Decodes an entry of a `map<string, double>`: its key (1) and value (2).
fn entry(mut buf: &[u8]) -> Option<(Box<str>, f64)> {
    let (mut key, mut value) = (Box::<str>::default(), 0.0);
    while !buf.is_empty() {
        match varint(&mut buf)? {
            // Field 1, length-delimited: the key.
            0x0a => {
                let len = usize::try_from(varint(&mut buf)?).ok()?;
                key = std::str::from_utf8(take(&mut buf, len)?).ok()?.into();
            }
            // Field 2, a double: the value.
            0x11 => {
                let bytes: [u8; 8] = take(&mut buf, 8)?.try_into().ok()?;
                value = f64::from_le_bytes(bytes);
            }
            _ => return None,
        }
    }
    Some((key, value))
}

#[cfg(test)]
mod tests {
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
}
