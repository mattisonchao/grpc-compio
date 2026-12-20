use std::error::Error;
use std::fmt;
use std::io;
use std::sync::Arc;

use base64::Engine as _;
use bytes::Bytes;
use http::{HeaderMap, HeaderName, HeaderValue};
use percent_encoding::{AsciiSet, CONTROLS, percent_decode, percent_encode};

use crate::metadata::{GRPC_CONTENT_TYPE, MetadataMap};
use crate::util::base64::{STANDARD, STANDARD_NO_PAD};

type DynError = dyn Error + Send + Sync + 'static;

/// Bytes escaped in `grpc-message`, as the spec says: those outside
/// 0x20-0x7E, and `%`. `percent_encode` escapes every byte above 0x7E
/// whatever the set, so the set is the controls (0x00-0x1F, 0x7F) and `%`.
/// Spaces go as they are.
const MESSAGE_ESCAPES: &AsciiSet = &CONTROLS.add(b'%');

/// The canonical gRPC status codes.
///
/// The numbering and meanings follow gRPC's [status code reference].
///
/// [status code reference]: https://github.com/grpc/grpc/blob/master/doc/statuscodes.md
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Code {
    /// Success; not an error.
    Ok = 0,
    /// The caller cancelled the operation.
    Cancelled = 1,
    /// An error with no better fitting code, or from an unknown error space.
    Unknown = 2,
    /// The request was malformed, whatever the state of the system.
    InvalidArgument = 3,
    /// The deadline passed before the operation finished.
    DeadlineExceeded = 4,
    /// The requested entity does not exist.
    NotFound = 5,
    /// The entity to be created is already there.
    AlreadyExists = 6,
    /// The caller is not allowed to do this.
    PermissionDenied = 7,
    /// A quota or limit ran out, such as memory or a per-user rate.
    ResourceExhausted = 8,
    /// The system is not in the state the operation needs.
    FailedPrecondition = 9,
    /// The operation was abandoned, typically because of a concurrency
    /// conflict.
    Aborted = 10,
    /// The operation went past the valid range, such as reading past the end.
    OutOfRange = 11,
    /// The operation is not implemented or not supported.
    Unimplemented = 12,
    /// An invariant the system relies on was broken.
    Internal = 13,
    /// The service cannot be reached right now; retrying later may help.
    Unavailable = 14,
    /// Data was lost or corrupted beyond recovery.
    DataLoss = 15,
    /// The caller's identity could not be established.
    Unauthenticated = 16,
}

/// Every code, indexed by its number.
const CODES: [Code; 17] = [
    Code::Ok,
    Code::Cancelled,
    Code::Unknown,
    Code::InvalidArgument,
    Code::DeadlineExceeded,
    Code::NotFound,
    Code::AlreadyExists,
    Code::PermissionDenied,
    Code::ResourceExhausted,
    Code::FailedPrecondition,
    Code::Aborted,
    Code::OutOfRange,
    Code::Unimplemented,
    Code::Internal,
    Code::Unavailable,
    Code::DataLoss,
    Code::Unauthenticated,
];

/// `grpc-status` values, indexed by code number.
const CODE_DIGITS: [&str; 17] = [
    "0", "1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12", "13", "14", "15", "16",
];

impl Code {
    /// The code numbered `value`, or [`Code::Unknown`] for a number gRPC
    /// does not define.
    pub const fn from_i32(value: i32) -> Code {
        if value >= 0 && (value as usize) < CODES.len() {
            CODES[value as usize]
        } else {
            Code::Unknown
        }
    }

    /// Parses a `grpc-status` value: the code's number in decimal ASCII.
    /// Anything else, including numbers gRPC does not define, gives
    /// [`Code::Unknown`].
    pub fn from_bytes(bytes: &[u8]) -> Code {
        let well_formed = match bytes {
            [d] => d.is_ascii_digit(),
            [b'1'..=b'9', d] => d.is_ascii_digit(),
            _ => false,
        };
        if !well_formed {
            tracing::trace!(value = ?bytes, "unparseable grpc-status");
            return Code::Unknown;
        }
        let number = bytes.iter().fold(0, |n, d| n * 10 + i32::from(d - b'0'));
        Code::from_i32(number)
    }

    fn to_header_value(self) -> HeaderValue {
        HeaderValue::from_static(CODE_DIGITS[self as usize])
    }

    /// A short English explanation of the code, also what `Display` prints.
    ///
    /// ```
    /// use grpc_compio::Code;
    ///
    /// assert_eq!(Code::NotFound.description(), "requested entity not found");
    /// assert_eq!(Code::Unavailable.to_string(), Code::Unavailable.description());
    /// ```
    pub fn description(&self) -> &'static str {
        match self {
            Code::Ok => "success",
            Code::Cancelled => "operation cancelled",
            Code::Unknown => "unknown error",
            Code::InvalidArgument => "invalid argument",
            Code::DeadlineExceeded => "deadline exceeded",
            Code::NotFound => "requested entity not found",
            Code::AlreadyExists => "entity already exists",
            Code::PermissionDenied => "permission denied",
            Code::ResourceExhausted => "resource exhausted",
            Code::FailedPrecondition => "system not in the required state",
            Code::Aborted => "operation aborted",
            Code::OutOfRange => "out of the valid range",
            Code::Unimplemented => "not implemented or not supported",
            Code::Internal => "internal error",
            Code::Unavailable => "service unavailable",
            Code::DataLoss => "unrecoverable data loss",
            Code::Unauthenticated => "missing or invalid credentials",
        }
    }
}

impl fmt::Display for Code {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.pad(self.description())
    }
}

impl From<i32> for Code {
    fn from(value: i32) -> Code {
        Code::from_i32(value)
    }
}

impl From<Code> for i32 {
    #[inline]
    fn from(code: Code) -> i32 {
        code as i32
    }
}

/// The outcome of an RPC: a [`Code`], a message for humans, and optionally
/// binary details and extra metadata, all carried in the response
/// trailers.
///
/// Handlers return a `Status` as their error, and clients get one when a
/// call fails.
///
/// ```rust
/// use grpc_compio::{Code, Status};
///
/// let err = Status::not_found("no user 42");
/// assert_eq!(err.code(), Code::NotFound);
/// assert_eq!(err.message(), "no user 42");
/// assert_eq!(err.code(), Status::new(Code::NotFound, "").code());
/// ```
#[derive(Clone)]
pub struct Status(Box<Parts>);

// Boxed so that `Result<T, Status>` stays small.
#[derive(Clone)]
struct Parts {
    code: Code,
    message: String,
    details: Bytes,
    metadata: MetadataMap,
    source: Option<Arc<DynError>>,
    /// compio-sim only: the call failed before any request left the client,
    /// so it surely never reached a server (`rt::sim::history`). Never sent,
    /// not part of `Debug`; a status built anew, from the wire too, has it
    /// unset.
    #[cfg(compio_sim)]
    unsent: bool,
}

macro_rules! constructors {
    ($($(#[$doc:meta])* $name:ident => $code:ident;)*) => {
        $(
            $(#[$doc])*
            pub fn $name(message: impl Into<String>) -> Status {
                Status::new(Code::$code, message)
            }
        )*
    };
}

/// The number in a `grpc-status` value, read as gRPC C++ was seen to read
/// it: decimal digits after an optional `+` or `-`, any number of leading
/// zeros, spaces or tabs around them, and a value from 0 up to (not
/// including) `i32::MAX`. `None` for anything else, a negative number
/// included (`-0` is 0).
fn status_number(raw: &[u8]) -> Option<i32> {
    let blank = |b: &u8| *b == b' ' || *b == b'\t';
    let start = raw.iter().position(|b| !blank(b))?;
    let end = raw.iter().rposition(|b| !blank(b))? + 1;
    let (negative, digits) = match &raw[start..end] {
        [b'+', digits @ ..] => (false, digits),
        [b'-', digits @ ..] => (true, digits),
        digits => (false, digits),
    };
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    let mut number: i32 = 0;
    for digit in digits {
        number = number
            .checked_mul(10)?
            .checked_add(i32::from(digit - b'0'))?;
    }
    (number < i32::MAX && (!negative || number == 0)).then_some(number)
}

impl Status {
    #[doc(hidden)]
    pub const GRPC_STATUS: HeaderName = HeaderName::from_static("grpc-status");
    #[doc(hidden)]
    pub const GRPC_MESSAGE: HeaderName = HeaderName::from_static("grpc-message");
    #[doc(hidden)]
    pub const GRPC_STATUS_DETAILS: HeaderName = HeaderName::from_static("grpc-status-details-bin");

    /// A status with `code` and `message`, and no details or metadata.
    pub fn new(code: Code, message: impl Into<String>) -> Status {
        Status::with_details_and_metadata(code, message, Bytes::new(), MetadataMap::new())
    }

    constructors! {
        /// A [`Code::Ok`] status.
        ok => Ok;
        /// A [`Code::Cancelled`] status.
        cancelled => Cancelled;
        /// A [`Code::Unknown`] status.
        unknown => Unknown;
        /// A [`Code::InvalidArgument`] status.
        invalid_argument => InvalidArgument;
        /// A [`Code::DeadlineExceeded`] status.
        deadline_exceeded => DeadlineExceeded;
        /// A [`Code::NotFound`] status.
        not_found => NotFound;
        /// A [`Code::AlreadyExists`] status.
        already_exists => AlreadyExists;
        /// A [`Code::PermissionDenied`] status.
        permission_denied => PermissionDenied;
        /// A [`Code::ResourceExhausted`] status.
        resource_exhausted => ResourceExhausted;
        /// A [`Code::FailedPrecondition`] status.
        failed_precondition => FailedPrecondition;
        /// A [`Code::Aborted`] status.
        aborted => Aborted;
        /// A [`Code::OutOfRange`] status.
        out_of_range => OutOfRange;
        /// A [`Code::Unimplemented`] status.
        unimplemented => Unimplemented;
        /// A [`Code::Internal`] status.
        internal => Internal;
        /// A [`Code::Unavailable`] status.
        unavailable => Unavailable;
        /// A [`Code::DataLoss`] status.
        data_loss => DataLoss;
        /// A [`Code::Unauthenticated`] status.
        unauthenticated => Unauthenticated;
    }

    /// A status that also carries binary `details`, sent base64-encoded in
    /// `grpc-status-details-bin` (typically a `google.rpc.Status`).
    pub fn with_details(code: Code, message: impl Into<String>, details: Bytes) -> Status {
        Status::with_details_and_metadata(code, message, details, MetadataMap::new())
    }

    /// A status that also carries custom trailers in `metadata`.
    pub fn with_metadata(code: Code, message: impl Into<String>, metadata: MetadataMap) -> Status {
        Status::with_details_and_metadata(code, message, Bytes::new(), metadata)
    }

    /// A status with binary `details` and custom `metadata`.
    pub fn with_details_and_metadata(
        code: Code,
        message: impl Into<String>,
        details: Bytes,
        metadata: MetadataMap,
    ) -> Status {
        Status(Box::new(Parts {
            code,
            message: message.into(),
            details,
            metadata,
            source: None,
            #[cfg(compio_sim)]
            unsent: false,
        }))
    }

    /// Marks the status of a call that failed before any request left the
    /// client. compio-sim only, for `rt::sim::history`.
    #[cfg(all(compio_sim, feature = "client"))]
    pub(crate) fn unsent(mut self) -> Status {
        self.0.unsent = true;
        self
    }

    /// Whether the call surely never reached a server. compio-sim only.
    #[cfg(compio_sim)]
    pub(crate) fn is_unsent(&self) -> bool {
        self.0.unsent
    }

    /// Records the error that caused this status, returned by
    /// [`Error::source`].
    pub fn set_source(&mut self, source: Arc<dyn Error + Send + Sync + 'static>) -> &mut Status {
        self.0.source = Some(source);
        self
    }

    /// Turns any error into a status, recognising errors this crate knows.
    ///
    /// A `Status`, an `h2::Error`, or an error whose source chain contains a
    /// `Status`, [`TimeoutExpired`] or [`ConnectError`] maps to a matching
    /// code. Anything else becomes [`Code::Unknown`] with the error's text.
    /// The original error is kept as the source.
    pub fn from_error(err: Box<dyn Error + Send + Sync + 'static>) -> Status {
        match Status::try_from_error(err) {
            Ok(status) => status,
            Err(err) => {
                let mut status = Status::unknown(err.to_string());
                status.0.source = Some(Arc::from(err));
                status
            }
        }
    }

    /// Like [`from_error`](Status::from_error), but hands the error back
    /// when nothing in it is recognised.
    ///
    /// Which error types are recognised may change between releases.
    pub fn try_from_error(
        err: Box<dyn Error + Send + Sync + 'static>,
    ) -> Result<Status, Box<dyn Error + Send + Sync + 'static>> {
        let err = match err.downcast::<Status>() {
            Ok(status) => return Ok(*status),
            Err(other) => other,
        };
        let err = match err.downcast::<h2::Error>() {
            Ok(h2) => return Ok(Status::from(*h2)),
            Err(other) => other,
        };
        match recognise_chain(&*err) {
            Some(mut status) => {
                status.0.source = Some(Arc::from(err));
                Ok(status)
            }
            None => Err(err),
        }
    }

    /// Reads the status a peer sent in trailers (or a trailers-only
    /// response). `None` when there is no `grpc-status`.
    ///
    /// `grpc-message` is percent-decoded; escapes that are not valid are
    /// kept as they are. Headers other than the three status headers become
    /// the status's metadata.
    ///
    /// `grpc-status` is read as gRPC C++ reads it: a decimal number, with
    /// an optional sign, leading zeros and spaces or tabs around it. A number
    /// from 0 to 16 is that code, a larger one up to 2147483646 `Unknown`.
    /// Anything else (not a number, negative, or too big) reads as
    /// `Internal`, with a message of its own in place of the peer's
    /// `grpc-message`, and no details.
    ///
    /// `Internal`, not `Unknown`, is what a gRPC C++ client ends with (grpc/grpc
    /// at 9e14164): `GrpcStatusMetadata::ParseMemento`
    /// (src/core/call/metadata_batch.h:477-492) reports such a value as a
    /// parse error, which chttp2's HPACK parser records as a stream error
    /// (src/core/ext/transport/chttp2/transport/hpack_parser.cc:1044-1052),
    /// materialized as `absl::InternalError` (hpack_parse_result.cc:123-128),
    /// and the stream is cancelled with it (parsing.cc:1021-1027). The
    /// `UNKNOWN` that `ParseMemento` returns never reaches the application.
    pub fn from_header_map(header_map: &HeaderMap) -> Option<Status> {
        let raw = header_map.get(Self::GRPC_STATUS)?.as_bytes();
        let Some(number) = status_number(raw) else {
            tracing::debug!(value = ?raw, "grpc-status is not a valid number");
            let message = format!(
                "the response's grpc-status {:?} is not a valid status code",
                String::from_utf8_lossy(raw)
            );
            return Some(Status::with_details_and_metadata(
                Code::Internal,
                message,
                Bytes::new(),
                MetadataMap::from_headers(Self::without_status_headers(header_map)),
            ));
        };
        let mut code = Code::from_i32(number);

        let message = match header_map.get(Self::GRPC_MESSAGE) {
            None => String::new(),
            Some(raw) => match percent_decode(raw.as_bytes()).decode_utf8() {
                Ok(text) => text.into_owned(),
                Err(err) => {
                    code = Code::Unknown;
                    let note = format!("grpc-message is not valid UTF-8 once decoded: {err}");
                    tracing::warn!("{note}");
                    note
                }
            },
        };

        let details = match header_map.get(Self::GRPC_STATUS_DETAILS) {
            None => Bytes::new(),
            Some(raw) => match STANDARD.decode(raw.as_bytes()) {
                Ok(bytes) => bytes.into(),
                Err(err) => {
                    tracing::debug!("ignoring grpc-status-details-bin that is not base64: {err}");
                    Bytes::new()
                }
            },
        };

        Some(Status::with_details_and_metadata(
            code,
            message,
            details,
            MetadataMap::from_headers(Self::without_status_headers(header_map)),
        ))
    }

    /// A status's headers other than the three status headers.
    fn without_status_headers(header_map: &HeaderMap) -> HeaderMap {
        let mut rest = header_map.clone();
        for name in [
            Self::GRPC_STATUS,
            Self::GRPC_MESSAGE,
            Self::GRPC_STATUS_DETAILS,
        ] {
            rest.remove(name);
        }
        rest
    }

    /// The status code.
    pub fn code(&self) -> Code {
        self.0.code
    }

    /// The human-readable message, possibly empty.
    pub fn message(&self) -> &str {
        &self.0.message
    }

    /// The binary details, empty if none were set.
    pub fn details(&self) -> &[u8] {
        &self.0.details
    }

    /// Custom metadata sent alongside the status.
    pub fn metadata(&self) -> &MetadataMap {
        &self.0.metadata
    }

    /// Mutable access to the custom metadata.
    pub fn metadata_mut(&mut self) -> &mut MetadataMap {
        &mut self.0.metadata
    }

    #[cfg(test)]
    pub(crate) fn to_header_map(&self) -> Result<HeaderMap, Status> {
        let mut headers = HeaderMap::with_capacity(self.0.metadata.len() + 3);
        self.add_header(&mut headers)?;
        Ok(headers)
    }

    /// Writes this status into `header_map`: its metadata (minus names the
    /// protocol reserves), then `grpc-status` and `grpc-message`, empty if
    /// the status has no message (the spec makes it optional; grpc-go always
    /// sends it too), and `grpc-status-details-bin` when there are details.
    pub fn add_header(&self, header_map: &mut HeaderMap) -> Result<(), Status> {
        header_map.extend(self.0.metadata.clone().into_sanitized_headers());
        header_map.insert(Self::GRPC_STATUS, self.0.code.to_header_value());

        let escaped = percent_encode(self.0.message.as_bytes(), MESSAGE_ESCAPES).to_string();
        header_map.insert(Self::GRPC_MESSAGE, header_value(escaped)?);
        if !self.0.details.is_empty() {
            let encoded = STANDARD_NO_PAD.encode(&self.0.details);
            header_map.insert(Self::GRPC_STATUS_DETAILS, header_value(encoded)?);
        }
        Ok(())
    }

    /// A trailers-only HTTP response for this status: `content-type:
    /// application/grpc` and the status headers, with an empty body. The
    /// status itself is stored in the response's extensions.
    pub fn into_http<B: Default>(self) -> http::Response<B> {
        let mut response = http::Response::new(B::default());
        let headers = response.headers_mut();
        headers.insert(http::header::CONTENT_TYPE, GRPC_CONTENT_TYPE);
        if self.add_header(headers).is_err() {
            // Only reachable if a header failed to encode; still answer
            // with a well-formed status.
            Status::internal("status could not be encoded")
                .add_header(headers)
                .expect("a fixed ASCII status encodes");
        }
        response.extensions_mut().insert(self);
        response
    }
}

fn header_value(text: String) -> Result<HeaderValue, Status> {
    HeaderValue::try_from(text).map_err(|err| {
        tracing::debug!("status header is not a valid header value: {err}");
        Status::internal("status could not be encoded as headers")
    })
}

/// Looks through `err` and its sources for an error with a known status.
fn recognise_chain(err: &(dyn Error + 'static)) -> Option<Status> {
    let mut current = Some(err);
    while let Some(err) = current {
        if let Some(status) = err.downcast_ref::<Status>() {
            // The source is shared with the original, so it can't move here.
            let mut copy = status.clone();
            copy.0.source = None;
            return Some(copy);
        }
        if let Some(timeout) = err.downcast_ref::<TimeoutExpired>() {
            return Some(Status::cancelled(timeout.to_string()));
        }
        // Failing to connect at all is transient, so it maps to UNAVAILABLE
        // as in other gRPC clients.
        if let Some(connect) = err.downcast_ref::<ConnectError>() {
            return Some(Status::unavailable(connect.to_string()));
        }
        current = err.source();
    }
    None
}

/// The code for an HTTP/2 error. A GOAWAY ends the connection, and calls a
/// connection takes down are `Unavailable`, whatever its error code (gRFC A8:
/// also ENHANCE_YOUR_CALM, "too_many_pings"). A stream reset follows the
/// RST_STREAM table of gRPC's HTTP/2 protocol spec, and every reason the
/// table leaves out (STREAM_CLOSED, HTTP_1_1_REQUIRED, unknown codes) is
/// `Internal`, as gRPC C++ maps them (grpc/grpc at 9e14164,
/// src/core/ext/transport/chttp2/transport/http2_status.h:58-77). Errors
/// without a reason (I/O, library errors) are `Unknown`.
fn code_for_h2(err: &h2::Error) -> Code {
    if err.is_go_away() {
        return Code::Unavailable;
    }
    let Some(reason) = err.reason() else {
        return Code::Unknown;
    };
    match u32::from(reason) {
        // REFUSED_STREAM: the server did no work, so it is safe to retry.
        0x7 => Code::Unavailable,
        // CANCEL
        0x8 => Code::Cancelled,
        // ENHANCE_YOUR_CALM
        0xb => Code::ResourceExhausted,
        // INADEQUATE_SECURITY
        0xc => Code::PermissionDenied,
        // Everything else: NO_ERROR (a reset before a status arrived is
        // still a broken call), PROTOCOL_ERROR, INTERNAL_ERROR,
        // FLOW_CONTROL_ERROR, SETTINGS_TIMEOUT, STREAM_CLOSED,
        // FRAME_SIZE_ERROR, COMPRESSION_ERROR, CONNECT_ERROR,
        // HTTP_1_1_REQUIRED and unknown codes.
        _ => Code::Internal,
    }
}

impl From<h2::Error> for Status {
    fn from(err: h2::Error) -> Status {
        let mut status = Status::new(code_for_h2(&err), format!("HTTP/2 error: {err}"));
        status.0.source = Some(Arc::new(err));
        status
    }
}

impl From<Status> for h2::Error {
    /// The reason to reset a stream with: `CANCEL` for a cancelled call,
    /// otherwise `INTERNAL_ERROR`.
    fn from(status: Status) -> h2::Error {
        let reason = if status.code() == Code::Cancelled {
            h2::Reason::CANCEL
        } else {
            h2::Reason::INTERNAL_ERROR
        };
        h2::Error::from(reason)
    }
}

impl From<io::Error> for Status {
    fn from(err: io::Error) -> Status {
        use io::ErrorKind as K;
        let code = match err.kind() {
            K::ConnectionRefused
            | K::ConnectionReset
            | K::NotConnected
            | K::AddrInUse
            | K::AddrNotAvailable => Code::Unavailable,
            K::BrokenPipe | K::WouldBlock | K::WriteZero | K::Interrupted => Code::Internal,
            K::TimedOut => Code::DeadlineExceeded,
            K::ConnectionAborted => Code::Aborted,
            K::NotFound => Code::NotFound,
            K::AlreadyExists => Code::AlreadyExists,
            K::PermissionDenied => Code::PermissionDenied,
            K::InvalidInput => Code::InvalidArgument,
            K::InvalidData => Code::DataLoss,
            K::UnexpectedEof => Code::OutOfRange,
            _ => Code::Unknown,
        };
        Status::new(code, err.to_string())
    }
}

impl fmt::Debug for Status {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let parts = &*self.0;
        let mut out = f.debug_struct("Status");
        out.field("code", &parts.code);
        if !parts.message.is_empty() {
            out.field("message", &parts.message);
        }
        if !parts.details.is_empty() {
            out.field("details", &parts.details);
        }
        if !parts.metadata.is_empty() {
            out.field("metadata", &parts.metadata);
        }
        out.field("source", &parts.source);
        out.finish()
    }
}

impl fmt::Display for Status {
    /// Prints the code and message, and the source if any. Details and
    /// metadata are left to `Debug`.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "status {:?} ({})", self.code(), self.code())?;
        if !self.message().is_empty() {
            write!(f, ": {}", self.message())?;
        }
        if let Some(source) = &self.0.source {
            write!(f, " [caused by: {source}]")?;
        }
        Ok(())
    }
}

impl Error for Status {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        let source: &DynError = self.0.source.as_deref()?;
        Some(source)
    }
}

/// The error for a call or connection that ran past its configured
/// timeout (`Endpoint::timeout`, `Server::timeout`, or the client's
/// `grpc-timeout`). Converted to a [`Code::Cancelled`] status.
#[derive(Debug)]
pub struct TimeoutExpired(pub ());

impl fmt::Display for TimeoutExpired {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("the timeout expired")
    }
}

impl Error for TimeoutExpired {}

/// Marks an error that happened while connecting, so that it converts to a
/// [`Code::Unavailable`] status.
#[derive(Debug)]
pub struct ConnectError(pub Box<dyn std::error::Error + Send + Sync>);

impl fmt::Display for ConnectError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&*self.0, f)
    }
}

impl Error for ConnectError {
    fn source(&self) -> Option<&(dyn Error + 'static)> {
        Some(&*self.0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[derive(Debug)]
    struct Wrapper(&'static str, Box<DynError>);

    impl fmt::Display for Wrapper {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.write_str(self.0)
        }
    }

    impl Error for Wrapper {
        fn source(&self) -> Option<&(dyn Error + 'static)> {
            Some(&*self.1)
        }
    }

    #[test]
    fn numbers_and_codes_agree() {
        for (n, code) in CODES.iter().enumerate() {
            assert_eq!(*code as usize, n);
            assert_eq!(i32::from(*code), n as i32);
            assert_eq!(Code::from(n as i32), *code);
            assert_eq!(Code::from_bytes(CODE_DIGITS[n].as_bytes()), *code);
            assert_eq!(code.to_header_value(), CODE_DIGITS[n]);
        }
        for bad in [17, 100, -3, i32::MIN, i32::MAX] {
            assert_eq!(Code::from_i32(bad), Code::Unknown);
        }
        for bad in ["", "17", "07", "+1", " 1", "1 ", "x", "123"] {
            assert_eq!(Code::from_bytes(bad.as_bytes()), Code::Unknown, "{bad:?}");
        }
    }

    /// The values gRPC C++ 1.86.1 was seen to take or refuse as a
    /// `grpc-status`.
    #[test]
    fn status_numbers_read_as_grpc_cpp_reads_them() {
        let taken = [
            ("0", 0),
            ("1", 1),
            ("16", 16),
            ("17", 17),
            ("01", 1),
            ("007", 7),
            ("0000000000000000000005", 5),
            ("+1", 1),
            ("-0", 0),
            ("-00", 0),
            (" 1", 1),
            ("1 ", 1),
            ("\t1\t", 1),
            ("2147483646", 2_147_483_646),
        ];
        for (raw, number) in taken {
            assert_eq!(status_number(raw.as_bytes()), Some(number), "{raw:?}");
        }
        let refused = [
            "",
            " ",
            "abc",
            "1a",
            "1 2",
            "+",
            "-",
            "+-1",
            "-1",
            "2147483647",
            "2147483648",
            "4294967297",
        ];
        for raw in refused {
            assert_eq!(status_number(raw.as_bytes()), None, "{raw:?}");
        }
    }

    #[test]
    fn named_constructors_set_their_code() {
        let made = [
            Status::ok("m"),
            Status::cancelled("m"),
            Status::unknown("m"),
            Status::invalid_argument("m"),
            Status::deadline_exceeded("m"),
            Status::not_found("m"),
            Status::already_exists("m"),
            Status::permission_denied("m"),
            Status::resource_exhausted("m"),
            Status::failed_precondition("m"),
            Status::aborted("m"),
            Status::out_of_range("m"),
            Status::unimplemented("m"),
            Status::internal("m"),
            Status::unavailable("m"),
            Status::data_loss("m"),
            Status::unauthenticated("m"),
        ];
        for (status, code) in made.iter().zip(CODES) {
            assert_eq!(status.code(), code);
            assert_eq!(status.message(), "m");
            assert!(status.details().is_empty());
            assert!(status.metadata().is_empty());
        }
    }

    #[test]
    fn errors_are_recognised_through_chains() {
        let direct = Status::from_error(Box::new(Status::aborted("conflict")));
        assert_eq!(
            (direct.code(), direct.message()),
            (Code::Aborted, "conflict")
        );

        let wrapped = Wrapper("outer", Box::new(Status::data_loss("disk")));
        let found = Status::from_error(Box::new(wrapped));
        assert_eq!((found.code(), found.message()), (Code::DataLoss, "disk"));
        assert_eq!(found.source().unwrap().to_string(), "outer");

        let timeout = Wrapper("rpc", Box::new(TimeoutExpired(())));
        assert_eq!(
            Status::from_error(Box::new(timeout)).code(),
            Code::Cancelled
        );

        let refused = ConnectError(Box::new(io::Error::from(io::ErrorKind::ConnectionRefused)));
        assert_eq!(
            Status::from_error(Box::new(refused)).code(),
            Code::Unavailable
        );

        let other: Box<DynError> = "plain failure".into();
        let back = Status::try_from_error(other).unwrap_err();
        assert_eq!(back.to_string(), "plain failure");
        let unknown = Status::from_error(back);
        assert_eq!(
            (unknown.code(), unknown.message()),
            (Code::Unknown, "plain failure")
        );
        assert!(unknown.source().is_some());
    }

    #[test]
    fn h2_reasons_map_to_codes_and_back() {
        let cases = [
            (h2::Reason::NO_ERROR, Code::Internal),
            (h2::Reason::PROTOCOL_ERROR, Code::Internal),
            (h2::Reason::FRAME_SIZE_ERROR, Code::Internal),
            (h2::Reason::STREAM_CLOSED, Code::Internal),
            (h2::Reason::REFUSED_STREAM, Code::Unavailable),
            (h2::Reason::CANCEL, Code::Cancelled),
            (h2::Reason::CONNECT_ERROR, Code::Internal),
            (h2::Reason::ENHANCE_YOUR_CALM, Code::ResourceExhausted),
            (h2::Reason::INADEQUATE_SECURITY, Code::PermissionDenied),
            (h2::Reason::HTTP_1_1_REQUIRED, Code::Internal),
        ];
        for (reason, code) in cases {
            let status = Status::from_error(Box::new(h2::Error::from(reason)));
            assert_eq!(status.code(), code, "{reason:?}");
            let source = status.source().unwrap().downcast_ref::<h2::Error>();
            assert_eq!(source.unwrap().reason(), Some(reason));
        }

        let reset: h2::Error = Status::cancelled("bye").into();
        assert_eq!(reset.reason(), Some(h2::Reason::CANCEL));
        let reset: h2::Error = Status::not_found("x").into();
        assert_eq!(reset.reason(), Some(h2::Reason::INTERNAL_ERROR));
    }

    #[test]
    fn io_errors_get_sensible_codes() {
        use io::ErrorKind as K;
        for (kind, code) in [
            (K::ConnectionReset, Code::Unavailable),
            (K::BrokenPipe, Code::Internal),
            (K::TimedOut, Code::DeadlineExceeded),
            (K::UnexpectedEof, Code::OutOfRange),
            (K::InvalidData, Code::DataLoss),
            (K::Other, Code::Unknown),
        ] {
            assert_eq!(Status::from(io::Error::from(kind)).code(), code, "{kind:?}");
        }
    }

    #[test]
    fn headers_round_trip_with_details_and_metadata() {
        let mut metadata = MetadataMap::new();
        metadata.insert("x-retry-after", "3".parse().unwrap());
        let details = Bytes::from_static(b"\x08\x05\xff");
        let status = Status::with_details_and_metadata(
            Code::ResourceExhausted,
            "slow down, 100% busy",
            details.clone(),
            metadata,
        );

        let headers = status.to_header_map().unwrap();
        assert_eq!(headers[Status::GRPC_STATUS], "8");
        assert_eq!(headers[Status::GRPC_MESSAGE], "slow down, 100%25 busy");
        assert_eq!(
            headers[Status::GRPC_STATUS_DETAILS],
            STANDARD_NO_PAD.encode(&details)
        );

        let back = Status::from_header_map(&headers).unwrap();
        assert_eq!(back.code(), Code::ResourceExhausted);
        assert_eq!(back.message(), "slow down, 100% busy");
        assert_eq!(back.details(), &details[..]);
        assert_eq!(back.metadata().get("x-retry-after").unwrap(), "3");
        assert!(back.metadata().get("grpc-status").is_none());
    }

    #[test]
    fn empty_message_is_sent_empty_and_no_details() {
        let headers = Status::ok("").to_header_map().unwrap();
        assert_eq!(headers.len(), 2);
        assert_eq!(headers[Status::GRPC_STATUS], "0");
        assert_eq!(headers[Status::GRPC_MESSAGE], "");
        let back = Status::from_header_map(&headers).unwrap();
        assert_eq!(back.message(), "");
    }

    #[test]
    fn message_escapes_only_outside_printable_ascii_and_percent() {
        // Every printable byte but `%` goes as it is, space and `~` (0x7E)
        // included; controls, DEL (0x7F) and UTF-8 bytes are escaped.
        let printable: String = (0x20u8..=0x7e).map(char::from).collect();
        let message = format!("{printable}\t\x7f\u{e9}");
        let headers = Status::internal(message.clone()).to_header_map().unwrap();
        let expected = format!("{}%09%7F%C3%A9", printable.replace('%', "%25"));
        assert_eq!(headers[Status::GRPC_MESSAGE], expected.as_str());
        let back = Status::from_header_map(&headers).unwrap();
        assert_eq!(back.message(), message);
    }

    #[test]
    fn hostile_status_headers_do_not_panic() {
        let mut headers = HeaderMap::new();
        headers.insert(Status::GRPC_STATUS, HeaderValue::from_static("5"));
        headers.insert(Status::GRPC_STATUS_DETAILS, HeaderValue::from_static("@@@"));
        headers.insert(Status::GRPC_MESSAGE, HeaderValue::from_static("%ff%fe"));
        let status = Status::from_header_map(&headers).unwrap();
        assert_eq!(status.code(), Code::Unknown);
        assert!(status.details().is_empty());
        assert!(status.message().contains("UTF-8"));

        headers.insert(
            Status::GRPC_STATUS_DETAILS,
            HeaderValue::from_static("AQI="),
        );
        headers.remove(Status::GRPC_MESSAGE);
        let status = Status::from_header_map(&headers).unwrap();
        assert_eq!(status.code(), Code::NotFound);
        assert_eq!(status.details(), [1, 2]);
    }

    #[test]
    fn into_http_is_trailers_only() {
        let response: http::Response<()> = Status::unimplemented("nope").into_http();
        let headers = response.headers();
        assert_eq!(headers[http::header::CONTENT_TYPE], "application/grpc");
        assert_eq!(headers[Status::GRPC_STATUS], "12");
        assert_eq!(headers[Status::GRPC_MESSAGE], "nope");
        let kept = response.extensions().get::<Status>().unwrap();
        assert_eq!(kept.code(), Code::Unimplemented);
    }

    #[test]
    fn display_mentions_code_message_and_cause() {
        let mut status = Status::internal("boom");
        assert_eq!(status.to_string(), "status Internal (internal error): boom");
        status.set_source(Arc::new(io::Error::other("disk full")));
        assert!(status.to_string().ends_with("[caused by: disk full]"));
        let debug = format!("{:?}", Status::ok(""));
        assert!(!debug.contains("message"));
    }
}
