//! The placement service, `grpc_compio.v1.Placement`, which tells clients
//! how a server places route keys on its cores and which port reaches each
//! core; and the stamp a server puts on calls it had to redirect.
//!
//! The messages are protobuf (`proto/grpc_compio/v1/placement.proto`),
//! encoded here by hand so the service needs no codec feature:
//!
//! ```text
//! message GetPlacementRequest {}
//! message PlacementReport {
//!   uint32 cores = 1;                   // N
//!   uint32 core = 2;                    // the core that answered
//!   repeated uint32 ports = 3;          // each core's own port, 0 if none
//!   Kind kind = 4;                      // 0 unknown, 1 hash, 2 buckets
//!   uint64 version = 5;                 // the placement's version
//!   repeated uint32 bucket_owners = 6;  // buckets: the core of each bucket
//! }
//! ```

use std::sync::Arc;
#[cfg(feature = "server")]
use std::task::{Context, Poll};

#[cfg(feature = "client")]
use bytes::Buf;
use bytes::Bytes;
#[cfg(feature = "server")]
use bytes::{BufMut, BytesMut};
#[cfg(feature = "server")]
use http::{HeaderMap, HeaderValue, Response};

#[cfg(feature = "client")]
use super::bucket::BucketTable;
#[cfg(feature = "server")]
use super::group::CoreGroup;
#[cfg(feature = "client")]
use super::placement::HashPlacement;
#[cfg(feature = "server")]
use super::placement::Placement;
use super::placement::{CoreId, PlacementSpec};
#[cfg(feature = "server")]
use crate::Status;
#[cfg(feature = "server")]
use crate::codec::Chunk;
#[cfg(feature = "server")]
use crate::server::{Call, NamedService, Service};
#[cfg(feature = "server")]
use crate::transport::stream::{ServerStream, StreamGone};

/// The placement service's name.
#[cfg(feature = "server")]
pub(crate) const SERVICE: &str = "grpc_compio.v1.Placement";

/// The path of its one method.
pub(crate) const GET: &str = "/grpc_compio.v1.Placement/Get";

/// The response header (or trailer) on a call the server redirected:
/// `<cores>.<version>` of the server's placement.
pub(crate) const STAMP: &str = "grpc-compio-placement";

/// What a server reports about its placement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Report {
    /// The core that answered.
    pub(crate) core: CoreId,
    /// Each core's own port, if it has one.
    pub(crate) ports: Vec<Option<u16>>,
    /// The placement, when a client can compute it.
    pub(crate) spec: Option<PlacementSpec>,
    /// The number of cores.
    pub(crate) cores: u32,
    pub(crate) version: u64,
}

const KIND_HASH: u64 = 1;
const KIND_BUCKETS: u64 = 2;

impl Report {
    #[cfg(feature = "server")]
    pub(crate) fn encode(&self) -> Bytes {
        let mut out = BytesMut::new();
        put_field(&mut out, 1, u64::from(self.cores));
        put_field(&mut out, 2, u64::from(self.core.get()));
        put_packed(
            &mut out,
            3,
            self.ports.iter().map(|p| u64::from(p.unwrap_or(0))),
        );
        match &self.spec {
            Some(PlacementSpec::Hash(_)) => put_field(&mut out, 4, KIND_HASH),
            Some(PlacementSpec::Buckets(table)) => {
                put_field(&mut out, 4, KIND_BUCKETS);
                put_packed(
                    &mut out,
                    6,
                    table.owners().iter().map(|c| u64::from(c.get())),
                );
            }
            None => {}
        }
        put_field(&mut out, 5, self.version);
        out.freeze()
    }

    /// Decodes and checks a report.
    #[cfg(feature = "client")]
    pub(crate) fn decode(mut buf: Bytes) -> Result<Report, String> {
        let (mut cores, mut core, mut kind, mut version) = (0u64, 0u64, 0u64, 0u64);
        let mut ports = Vec::new();
        let mut owners = Vec::new();
        while buf.has_remaining() {
            let key = get_varint(&mut buf)?;
            let (field, wire) = (key >> 3, key & 7);
            match (field, wire) {
                (1, 0) => cores = get_varint(&mut buf)?,
                (2, 0) => core = get_varint(&mut buf)?,
                (4, 0) => kind = get_varint(&mut buf)?,
                (5, 0) => version = get_varint(&mut buf)?,
                (3, 0) => ports.push(get_varint(&mut buf)?),
                (6, 0) => owners.push(get_varint(&mut buf)?),
                (3, 2) => get_packed(&mut buf, &mut ports)?,
                (6, 2) => get_packed(&mut buf, &mut owners)?,
                (_, wire) => skip(&mut buf, wire)?,
            }
        }
        let cores = u32::try_from(cores).map_err(|_| "too many cores")?;
        if cores == 0 {
            return Err("the placement has no cores".into());
        }
        let core = u32::try_from(core).ok().filter(|&c| c < cores);
        let core = core.ok_or("the answering core is out of range")?;
        let ports = ports
            .into_iter()
            .take(cores as usize)
            .map(|p| u16::try_from(p).ok().filter(|&p| p != 0))
            .collect();
        let spec = match kind {
            KIND_HASH => Some(PlacementSpec::Hash(HashPlacement::new(cores))),
            KIND_BUCKETS => {
                let owners: Vec<CoreId> = owners
                    .into_iter()
                    .map(|c| {
                        u32::try_from(c)
                            .ok()
                            .filter(|&c| c < cores)
                            .map(CoreId::new)
                            .ok_or("a bucket's core is out of range")
                    })
                    .collect::<Result<_, _>>()?;
                if owners.len() < cores as usize || u32::try_from(owners.len()).is_err() {
                    return Err("too few or too many buckets".into());
                }
                let table = BucketTable::from_owners(cores, version, owners);
                Some(PlacementSpec::Buckets(Arc::new(table)))
            }
            _ => None,
        };
        Ok(Report {
            core: CoreId::new(core),
            ports,
            spec,
            cores,
            version,
        })
    }
}

#[cfg(feature = "server")]
fn put_varint(out: &mut BytesMut, mut v: u64) {
    while v >= 0x80 {
        out.put_u8((v as u8) | 0x80);
        v >>= 7;
    }
    out.put_u8(v as u8);
}

#[cfg(feature = "server")]
fn put_field(out: &mut BytesMut, field: u64, v: u64) {
    if v != 0 {
        put_varint(out, field << 3);
        put_varint(out, v);
    }
}

#[cfg(feature = "server")]
fn put_packed(out: &mut BytesMut, field: u64, values: impl Iterator<Item = u64> + Clone) {
    let mut body = BytesMut::new();
    for v in values {
        put_varint(&mut body, v);
    }
    if !body.is_empty() {
        put_varint(out, (field << 3) | 2);
        put_varint(out, body.len() as u64);
        out.put(body);
    }
}

#[cfg(feature = "client")]
fn get_varint(buf: &mut Bytes) -> Result<u64, String> {
    let mut v = 0u64;
    for shift in (0..64).step_by(7) {
        if !buf.has_remaining() {
            return Err("a varint is cut short".into());
        }
        let b = buf.get_u8();
        v |= u64::from(b & 0x7f) << shift;
        if b & 0x80 == 0 {
            return Ok(v);
        }
    }
    Err("a varint is too long".into())
}

#[cfg(feature = "client")]
fn get_len(buf: &mut Bytes) -> Result<Bytes, String> {
    let len = usize::try_from(get_varint(buf)?).map_err(|_| "a field is too long")?;
    if len > buf.remaining() {
        return Err("a field is cut short".into());
    }
    Ok(buf.split_to(len))
}

#[cfg(feature = "client")]
fn get_packed(buf: &mut Bytes, out: &mut Vec<u64>) -> Result<(), String> {
    let mut body = get_len(buf)?;
    while body.has_remaining() {
        out.push(get_varint(&mut body)?);
    }
    Ok(())
}

#[cfg(feature = "client")]
fn skip(buf: &mut Bytes, wire: u64) -> Result<(), String> {
    let n = match wire {
        0 => return get_varint(buf).map(drop),
        1 => 8,
        2 => return get_len(buf).map(drop),
        5 => 4,
        _ => return Err(format!("unknown wire type {wire}")),
    };
    if buf.remaining() < n {
        return Err("a field is cut short".into());
    }
    buf.advance(n);
    Ok(())
}

/// The stamp of a placement: `<cores>.<version>`.
#[cfg(feature = "server")]
pub(crate) fn stamp(cores: u32, version: u64) -> HeaderValue {
    HeaderValue::try_from(format!("{cores}.{version}")).expect("digits and a dot")
}

/// Reads a stamp.
#[cfg(feature = "client")]
pub(crate) fn parse_stamp(value: &[u8]) -> Option<(u32, u64)> {
    let text = std::str::from_utf8(value).ok()?;
    let (cores, version) = text.split_once('.')?;
    Some((cores.parse().ok()?, version.parse().ok()?))
}

/// Answers `grpc_compio.v1.Placement/Get` for one core of a group.
#[cfg(feature = "server")]
pub(crate) struct PlacementService {
    pub(crate) group: CoreGroup,
    pub(crate) me: CoreId,
    pub(crate) placement: Arc<dyn Placement>,
}

#[cfg(feature = "server")]
impl PlacementService {
    pub(crate) fn report(&self) -> Report {
        let spec = self.placement.spec();
        Report {
            core: self.me,
            ports: self
                .group
                .ids()
                .map(|id| self.group.core_port(id))
                .collect(),
            cores: self.group.len(),
            version: spec
                .as_ref()
                .map_or(self.placement.version(), PlacementSpec::version),
            spec: spec.filter(|spec| spec.cores() == self.group.len()),
        }
    }
}

#[cfg(feature = "server")]
impl NamedService for PlacementService {
    const NAME: &'static str = SERVICE;
}

#[cfg(feature = "server")]
impl Service for PlacementService {
    async fn call(&self, mut call: Call) -> Status {
        if call.method() != GET {
            return Status::unimplemented(format!("unknown method {}", call.method()));
        }
        if let Err(status) = call.requests.single().await {
            return status;
        }
        match call.responses.send(self.report().encode()).await {
            Ok(()) => Status::ok(""),
            Err(status) => status,
        }
    }
}

/// A redirected call's stream: its answer carries the server's placement
/// stamp, so a client routing by an older placement fetches it again.
#[cfg(feature = "server")]
pub(crate) struct Stamped<S> {
    pub(crate) inner: S,
    pub(crate) stamp: HeaderValue,
}

#[cfg(feature = "server")]
impl<S: ServerStream> ServerStream for Stamped<S> {
    fn poll_data(&mut self, cx: &mut Context<'_>) -> Poll<Option<Result<Bytes, StreamGone>>> {
        self.inner.poll_data(cx)
    }

    fn release_capacity(&mut self, n: usize) {
        self.inner.release_capacity(n);
    }

    fn poll_reset(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        self.inner.poll_reset(cx)
    }

    fn send_headers(&mut self, mut head: Response<()>, end: bool) -> Result<(), StreamGone> {
        if end {
            head.headers_mut().insert(STAMP, self.stamp.clone());
        }
        self.inner.send_headers(head, end)
    }

    fn poll_capacity(&mut self, cx: &mut Context<'_>, len: usize) -> Poll<Result<(), StreamGone>> {
        self.inner.poll_capacity(cx, len)
    }

    fn send_data(&mut self, chunk: Chunk) -> Result<(), StreamGone> {
        self.inner.send_data(chunk)
    }

    fn send_trailers(&mut self, mut trailers: HeaderMap) -> Result<(), StreamGone> {
        trailers.insert(STAMP, self.stamp.clone());
        self.inner.send_trailers(trailers)
    }
}

#[cfg(all(test, feature = "client", feature = "server"))]
mod tests {
    use super::*;
    use crate::routing::BucketPlacement;

    #[test]
    fn hash_report_round_trips() {
        let report = Report {
            core: CoreId::new(2),
            ports: vec![Some(7000), None, Some(7002), Some(65535)],
            spec: Some(PlacementSpec::Hash(HashPlacement::new(4))),
            cores: 4,
            version: 0,
        };
        assert_eq!(Report::decode(report.encode()).unwrap(), report);
    }

    #[test]
    fn bucket_report_round_trips() {
        let placement = BucketPlacement::new(3, 64);
        placement.reassign([(5, CoreId::new(2)), (6, CoreId::new(0))]);
        let report = Report {
            core: CoreId::new(0),
            ports: vec![None, None, None],
            spec: placement.spec(),
            cores: 3,
            version: 1,
        };
        let decoded = Report::decode(report.encode()).unwrap();
        assert_eq!(decoded, report);
        let spec = decoded.spec.unwrap();
        for key in 0..1000 {
            assert_eq!(spec.core(key), placement.core(key));
        }
    }

    #[test]
    fn custom_placement_has_no_spec() {
        let report = Report {
            core: CoreId::new(0),
            ports: vec![Some(1)],
            spec: None,
            cores: 1,
            version: 9,
        };
        assert_eq!(Report::decode(report.encode()).unwrap(), report);
    }

    #[test]
    fn bad_reports_are_refused() {
        // No cores.
        assert!(Report::decode(Bytes::new()).is_err());
        // The answering core out of range: cores = 2, core = 5.
        assert!(Report::decode(Bytes::from_static(&[0x08, 2, 0x10, 5])).is_err());
        // A bucket owner out of range: cores = 1, kind = buckets, owners [3].
        let bad = Bytes::from_static(&[0x08, 1, 0x20, 2, 0x32, 1, 3]);
        assert!(Report::decode(bad).is_err());
        // Cut short.
        assert!(Report::decode(Bytes::from_static(&[0x08])).is_err());
        assert!(Report::decode(Bytes::from_static(&[0x1a, 9, 1])).is_err());
    }

    #[test]
    fn unknown_fields_are_skipped() {
        // cores = 1, then field 15 (varint), field 16 (bytes), field 17 (fixed32).
        let buf = Bytes::from_static(&[
            0x08, 1, 0x78, 0x7f, 0x82, 0x01, 2, 0xaa, 0xbb, 0x8d, 0x01, 1, 2, 3, 4,
        ]);
        let report = Report::decode(buf).unwrap();
        assert_eq!(report.cores, 1);
        assert_eq!(report.ports, Vec::<Option<u16>>::new());
    }

    #[test]
    fn stamps_round_trip() {
        let s = stamp(16, 42);
        assert_eq!(s, "16.42");
        assert_eq!(parse_stamp(s.as_bytes()), Some((16, 42)));
        assert_eq!(parse_stamp(b"16"), None);
        assert_eq!(parse_stamp(b"x.1"), None);
    }
}
