use super::*;

/// Why an open connection ended: gRFC A94's `grpc.disconnect_error`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Disconnect {
    /// The server sent GOAWAY with this error code.
    GoAway(u32),
    /// The subchannel closed it: the channel closed, or dropped the
    /// subchannel.
    Shutdown,
    /// The connection was reset (`ECONNRESET`).
    Reset,
    /// The connection timed out (`ETIMEDOUT`), or keep-alive gave up on it.
    TimedOut,
    /// The connection was aborted (`ECONNABORTED`).
    Aborted,
    /// Another socket error.
    Socket,
    /// Anything else.
    Unknown,
}

impl Disconnect {
    /// The reason for a socket error of `kind`.
    pub(crate) fn of_io(kind: io::ErrorKind) -> Self {
        match kind {
            io::ErrorKind::ConnectionReset => Disconnect::Reset,
            io::ErrorKind::TimedOut => Disconnect::TimedOut,
            io::ErrorKind::ConnectionAborted => Disconnect::Aborted,
            _ => Disconnect::Socket,
        }
    }

    /// Its `grpc.disconnect_error` value, as `GOAWAY NO_ERROR` or
    /// `connection reset`.
    pub(crate) fn label(self) -> Cow<'static, str> {
        match self {
            Disconnect::GoAway(code) => Cow::Owned(format!("GOAWAY {}", goaway_name(code))),
            Disconnect::Shutdown => "subchannel shutdown".into(),
            Disconnect::Reset => "connection reset".into(),
            Disconnect::TimedOut => "connection timed out".into(),
            Disconnect::Aborted => "connection aborted".into(),
            Disconnect::Socket => "socket error".into(),
            Disconnect::Unknown => "unknown".into(),
        }
    }
}

/// The name of HTTP/2 error code `code` (RFC 9113, section 7), or the code
/// in hex for one it doesn't define.
pub(super) fn goaway_name(code: u32) -> Cow<'static, str> {
    const NAMES: [&str; 14] = [
        "NO_ERROR",
        "PROTOCOL_ERROR",
        "INTERNAL_ERROR",
        "FLOW_CONTROL_ERROR",
        "SETTINGS_TIMEOUT",
        "STREAM_CLOSED",
        "FRAME_SIZE_ERROR",
        "REFUSED_STREAM",
        "CANCEL",
        "COMPRESSION_ERROR",
        "CONNECT_ERROR",
        "ENHANCE_YOUR_CALM",
        "INADEQUATE_SECURITY",
        "HTTP_1_1_REQUIRED",
    ];
    match NAMES.get(code as usize) {
        Some(name) => Cow::Borrowed(name),
        None => Cow::Owned(format!("0x{code:x}")),
    }
}

/// The optional labels of a subchannel's metrics (gRFC A94), from its
/// endpoint's attributes; empty when unknown. Endpoints with different
/// labels get different subchannels, as the gRFC asks.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub(crate) struct SubchannelLabels {
    /// `grpc.lb.backend_service`.
    pub(crate) backend_service: Rc<str>,
    /// `grpc.lb.locality`.
    pub(crate) locality: Rc<str>,
}

/// What happened to the subchannel's connections, for its metrics (gRFC
/// A94); the driver takes them with [`Subchannel::take_metrics`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConnMetric {
    /// A dial succeeded: one connection more is open.
    Connected,
    /// A dial failed. A dial given up because the subchannel closed isn't
    /// counted.
    ConnectFailed,
    /// An open connection ended.
    Disconnected(Disconnect),
}
