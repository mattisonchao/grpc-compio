//! Status from and to other errors (h2, io, chains of sources) and headers, and its Debug, Display and Error impls.

#[allow(clippy::wildcard_imports)]
use super::*;

pub(super) fn header_value(text: String) -> Result<HeaderValue, Status> {
    // coverage: unreachable (percent-encoded and base64 text is always a valid header value)
    HeaderValue::try_from(text).map_err(|err| {
        tracing::debug!("status header is not a valid header value: {err}");
        Status::internal("status could not be encoded as headers")
    })
}

/// Looks through `err` and its sources for an error with a known status.
pub(super) fn recognise_chain(err: &(dyn Error + 'static)) -> Option<Status> {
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
pub(super) fn code_for_h2(err: &h2::Error) -> Code {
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
