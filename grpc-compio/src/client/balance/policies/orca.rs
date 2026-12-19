//! ORCA load reports in call trailers: the `endpoint-load-metrics-bin`
//! trailer holds an `xds.data.orca.v3.OrcaLoadReport` message, of which the
//! policies use four numbers.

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

/// Decodes an `OrcaLoadReport`: `cpu_utilization` (1), `rps_fractional` (6),
/// `eps` (7) and `application_utilization` (9), all doubles. Other fields
/// are skipped. `None` when the message is malformed.
pub(crate) fn decode(mut buf: &[u8]) -> Option<LoadReport> {
    let mut report = LoadReport::default();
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
                    6 => report.qps = value,
                    7 => report.eps = value,
                    9 => report.application_utilization = value,
                    _ => {}
                }
            }
            2 => {
                let len = usize::try_from(varint(&mut buf)?).ok()?;
                take(&mut buf, len)?;
            }
            5 => {
                take(&mut buf, 4)?;
            }
            _ => return None,
        }
    }
    Some(report)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::metadata::MetadataValue;

    fn double(field: u8, value: f64) -> Vec<u8> {
        let mut out = vec![field << 3 | 1];
        out.extend_from_slice(&value.to_le_bytes());
        out
    }

    fn report_bytes() -> Vec<u8> {
        let mut msg = double(1, 0.5);
        // mem_utilization, rps (varint) and a utilization map entry: skipped.
        msg.extend(double(2, 0.9));
        msg.extend([3 << 3, 0x96, 0x01]);
        msg.extend([5 << 3 | 2, 3, 1, 2, 3]);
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
    }

    #[test]
    fn reads_the_trailer() {
        let mut trailers = MetadataMap::new();
        assert!(from_trailers(&trailers).is_none());
        trailers.insert_bin(TRAILER, MetadataValue::from_bytes(&report_bytes()));
        assert_eq!(from_trailers(&trailers).unwrap().qps, 120.0);
    }
}
