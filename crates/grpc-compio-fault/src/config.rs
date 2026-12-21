//! The fault configuration, as xDS's HTTPFault filter carries it, and the
//! decision for one call: plain logic, no I/O and no clock.

use std::time::Duration;

use grpc_compio::metadata::MetadataMap;
use grpc_compio::{Code, Status};

/// The header naming a delay in milliseconds, for [`DelaySource::Header`].
pub const DELAY_HEADER: &str = "x-envoy-fault-delay-request";
/// The header capping the delay percentage's numerator.
pub const DELAY_PERCENTAGE_HEADER: &str = "x-envoy-fault-delay-request-percentage";
/// The header naming an HTTP status to abort with, for
/// [`AbortSource::Header`].
pub const ABORT_HTTP_HEADER: &str = "x-envoy-fault-abort-request";
/// The header naming a gRPC status code to abort with; it wins over
/// [`ABORT_HTTP_HEADER`].
pub const ABORT_GRPC_HEADER: &str = "x-envoy-fault-abort-grpc-request";
/// The header capping the abort percentage's numerator.
pub const ABORT_PERCENTAGE_HEADER: &str = "x-envoy-fault-abort-request-percentage";

/// What a percentage is out of.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Denominator {
    /// Out of 100.
    #[default]
    Hundred,
    /// Out of 10 000.
    TenThousand,
    /// Out of 1 000 000.
    Million,
}

impl Denominator {
    /// The number it stands for.
    pub fn value(self) -> u32 {
        match self {
            Denominator::Hundred => 100,
            Denominator::TenThousand => 10_000,
            Denominator::Million => 1_000_000,
        }
    }
}

/// A share of calls: `numerator` out of the denominator's value (a
/// numerator above it means every call).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct FractionalPercent {
    /// How many.
    pub numerator: u32,
    /// Out of how many.
    pub denominator: Denominator,
}

impl FractionalPercent {
    /// `numerator` out of `denominator`.
    pub fn new(numerator: u32, denominator: Denominator) -> Self {
        FractionalPercent {
            numerator,
            denominator,
        }
    }

    /// `numerator` out of 100.
    pub fn from_percent(numerator: u32) -> Self {
        FractionalPercent {
            numerator,
            denominator: Denominator::Hundred,
        }
    }

    /// Every call.
    pub fn all() -> Self {
        FractionalPercent::from_percent(100)
    }
}

/// Where a delay's length comes from.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum DelaySource {
    /// Always this long.
    Fixed(Duration),
    /// The milliseconds in the call's [`DELAY_HEADER`]; calls without it
    /// are not delayed.
    Header,
}

/// Delays a share of calls before they start.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct FaultDelay {
    /// How long.
    pub source: DelaySource,
    /// Which share of calls.
    pub percentage: FractionalPercent,
}

impl FaultDelay {
    /// Delays `percentage` of calls by what `source` says.
    pub fn new(source: DelaySource, percentage: FractionalPercent) -> Self {
        FaultDelay { source, percentage }
    }
}

/// What an aborted call fails with.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AbortSource {
    /// This gRPC status code.
    Grpc(Code),
    /// The gRPC code of this HTTP status (gRPC's HTTP-to-gRPC mapping).
    Http(u16),
    /// The code in the call's [`ABORT_GRPC_HEADER`], or else the HTTP
    /// status in its [`ABORT_HTTP_HEADER`]; calls with neither are not
    /// aborted.
    Header,
}

/// Fails a share of calls before they reach the server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub struct FaultAbort {
    /// With what.
    pub source: AbortSource,
    /// Which share of calls.
    pub percentage: FractionalPercent,
}

impl FaultAbort {
    /// Fails `percentage` of calls with what `source` says.
    pub fn new(source: AbortSource, percentage: FractionalPercent) -> Self {
        FaultAbort { source, percentage }
    }
}

/// The fault injection of gRFC A33: a delay, an abort, or both, for a
/// share of calls, as xDS's `HTTPFault` filter configures it. Build it in
/// code; its fields are those of the filter's proto.
///
/// ```
/// use std::time::Duration;
///
/// use grpc_compio::Code;
/// use grpc_compio_fault::{
///     AbortSource, DelaySource, FaultAbort, FaultConfig, FaultDelay, FractionalPercent,
/// };
///
/// let config = FaultConfig::new()
///     .delay(FaultDelay::new(DelaySource::Fixed(Duration::from_millis(200)), FractionalPercent::from_percent(10)))
///     .abort(FaultAbort::new(AbortSource::Grpc(Code::Unavailable), FractionalPercent::from_percent(1)))
///     .max_active_faults(100);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct FaultConfig {
    /// Delays calls first.
    pub delay: Option<FaultDelay>,
    /// Then fails calls.
    pub abort: Option<FaultAbort>,
    /// No new fault starts while this many are active.
    pub max_active_faults: Option<u32>,
}

/// The fault decided for one call.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct Fault {
    /// Wait this long before the call starts.
    pub delay: Option<Duration>,
    /// Then fail it with this status instead of starting it.
    pub abort: Option<Status>,
}

impl Fault {
    /// Whether the call is left alone.
    pub fn is_none(&self) -> bool {
        self.delay.is_none() && self.abort.is_none()
    }
}

impl FaultConfig {
    /// No faults; add them with [`delay`](Self::delay) and [`abort`](Self::abort).
    pub fn new() -> Self {
        FaultConfig::default()
    }

    /// Delays calls first; `None` delays none.
    pub fn delay(mut self, delay: impl Into<Option<FaultDelay>>) -> Self {
        self.delay = delay.into();
        self
    }

    /// Then fails calls; `None` fails none.
    pub fn abort(mut self, abort: impl Into<Option<FaultAbort>>) -> Self {
        self.abort = abort.into();
        self
    }

    /// No new fault starts while this many are active; `None` (the
    /// default) sets no limit.
    pub fn max_active_faults(mut self, max: impl Into<Option<u32>>) -> Self {
        self.max_active_faults = max.into();
        self
    }

    /// The fault for a call with `metadata`. `random(n)` must return a
    /// number uniform in `0..n`; the delay and the abort draw one each.
    ///
    /// A header-driven delay or abort applies only to calls with the
    /// header (an invalid value counts as none). A percentage header caps
    /// the configured numerator; the denominator stays the configured one.
    pub fn decide(&self, metadata: &MetadataMap, random: &mut dyn FnMut(u32) -> u32) -> Fault {
        let mut fault = Fault::default();
        if let Some(delay) = &self.delay {
            let length = match delay.source {
                DelaySource::Fixed(length) => Some(length),
                DelaySource::Header => number(metadata, DELAY_HEADER).map(Duration::from_millis),
            };
            if let Some(length) = length
                && chosen(delay.percentage, metadata, DELAY_PERCENTAGE_HEADER, random)
            {
                fault.delay = Some(length);
            }
        }
        if let Some(abort) = &self.abort {
            let code = match abort.source {
                AbortSource::Grpc(code) => Some(code),
                AbortSource::Http(status) => Some(code_of_http(status)),
                AbortSource::Header => match number(metadata, ABORT_GRPC_HEADER) {
                    Some(code) => i32::try_from(code)
                        .ok()
                        .filter(|c| *c <= 16)
                        .map(Code::from),
                    None => number(metadata, ABORT_HTTP_HEADER)
                        .and_then(|s| u16::try_from(s).ok())
                        .map(code_of_http),
                },
            };
            if let Some(code) = code
                && chosen(abort.percentage, metadata, ABORT_PERCENTAGE_HEADER, random)
            {
                fault.abort = Some(Status::new(code, "RPC aborted by fault injection"));
            }
        }
        fault
    }
}

/// Whether this call is in the share `percentage`, its numerator capped by
/// the `header` when the call has it.
fn chosen(
    percentage: FractionalPercent,
    metadata: &MetadataMap,
    header: &str,
    random: &mut dyn FnMut(u32) -> u32,
) -> bool {
    let mut numerator = percentage.numerator;
    if let Some(cap) = number(metadata, header) {
        numerator = numerator.min(u32::try_from(cap).unwrap_or(u32::MAX));
    }
    let denominator = percentage.denominator.value();
    if numerator == 0 {
        return false;
    }
    numerator >= denominator || random(denominator) < numerator
}

/// A header's value as a non-negative integer.
fn number(metadata: &MetadataMap, name: &str) -> Option<u64> {
    metadata.get(name)?.to_str().ok()?.trim().parse().ok()
}

/// gRPC's mapping of an HTTP status to a gRPC code.
fn code_of_http(status: u16) -> Code {
    match status {
        400 => Code::Internal,
        401 => Code::Unauthenticated,
        403 => Code::PermissionDenied,
        404 => Code::Unimplemented,
        429 | 502 | 503 | 504 => Code::Unavailable,
        _ => Code::Unknown,
    }
}

#[cfg(test)]
mod tests;
