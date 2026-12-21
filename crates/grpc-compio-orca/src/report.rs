//! The load report on the wire: the trailer that carries it, the ranges its
//! values must be in, and how per-call and server metrics combine.

use std::collections::HashMap;

use grpc_compio::metadata::{Binary, MetadataMap, MetadataValue};
use prost::Message;

use crate::pb::OrcaLoadReport;

/// The trailer that carries a call's load report: an `OrcaLoadReport`,
/// serialized, as a binary header (gRFC A51).
pub const LOAD_REPORT_TRAILER: &str = "endpoint-load-metrics-bin";

/// Why a call's load report trailer couldn't be read.
#[derive(Debug, thiserror::Error)]
#[must_use]
#[non_exhaustive]
pub enum LoadReportError {
    /// The trailer is not valid base64.
    #[error("the {LOAD_REPORT_TRAILER} trailer is not valid base64")]
    Base64,
    /// The trailer doesn't decode as an `OrcaLoadReport`.
    #[error("the {LOAD_REPORT_TRAILER} trailer is not an OrcaLoadReport: {0}")]
    Decode(#[from] prost::DecodeError),
}

/// Whether `value` may be reported as a utilization that can exceed its
/// soft limit: CPU and application utilization, QPS, EPS. Any finite value
/// from zero up.
pub(crate) fn is_non_negative(value: f64) -> bool {
    value.is_finite() && value >= 0.0
}

/// Whether `value` may be reported as a bounded utilization: memory and
/// named utilizations, a fraction from zero to one.
pub(crate) fn is_fraction(value: f64) -> bool {
    (0.0..=1.0).contains(&value)
}

/// `report`, serialized, as the value of [`LOAD_REPORT_TRAILER`].
pub(crate) fn encode(report: &OrcaLoadReport) -> MetadataValue<Binary> {
    MetadataValue::from_bytes(&report.encode_to_vec())
}

/// The load report in `metadata`, or `None` when it carries none.
///
/// `metadata` is a call's trailers: [`Response::trailers`] for a unary
/// call, [`Streaming::trailers`] for a streaming one, or the metadata of
/// the [`Status`] the call ended with, which holds them too (a failed call
/// carries a report as well).
///
/// ```
/// # use grpc_compio::Response;
/// # fn after_the_call(response: Response<()>) {
/// let report = response
///     .trailers()
///     .and_then(|trailers| grpc_compio_orca::load_report(trailers).ok().flatten());
/// if let Some(report) = report {
///     println!("cpu at {}", report.cpu_utilization);
/// }
/// # }
/// ```
///
/// [`Response::trailers`]: grpc_compio::Response::trailers
/// [`Streaming::trailers`]: grpc_compio::codec::Streaming::trailers
/// [`Status`]: grpc_compio::Status
pub fn load_report(metadata: &MetadataMap) -> Result<Option<OrcaLoadReport>, LoadReportError> {
    let Some(value) = metadata.get_bin(LOAD_REPORT_TRAILER) else {
        return Ok(None);
    };
    let bytes = value.to_bytes().map_err(|_| LoadReportError::Base64)?;
    Ok(Some(OrcaLoadReport::decode(bytes)?))
}

/// Fills in what `call` left unset from `server`: a value the call
/// recorded wins over the server's.
pub(crate) fn merge(call: &mut OrcaLoadReport, server: &OrcaLoadReport) {
    fn scalar(call: &mut f64, server: f64) {
        if *call == 0.0 {
            *call = server;
        }
    }
    fn map(call: &mut HashMap<String, f64>, server: &HashMap<String, f64>) {
        for (name, value) in server {
            call.entry(name.clone()).or_insert(*value);
        }
    }
    scalar(&mut call.cpu_utilization, server.cpu_utilization);
    scalar(&mut call.mem_utilization, server.mem_utilization);
    scalar(
        &mut call.application_utilization,
        server.application_utilization,
    );
    scalar(&mut call.rps_fractional, server.rps_fractional);
    scalar(&mut call.eps, server.eps);
    map(&mut call.utilization, &server.utilization);
    map(&mut call.request_cost, &server.request_cost);
    map(&mut call.named_metrics, &server.named_metrics);
}

/// Whether `report` says nothing: every field unset.
pub(crate) fn is_empty(report: &OrcaLoadReport) -> bool {
    *report == OrcaLoadReport::default()
}

#[cfg(test)]
mod tests;
