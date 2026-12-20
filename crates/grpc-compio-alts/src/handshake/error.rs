//! Why an ALTS handshake failed.

use std::io;

/// Why an ALTS handshake failed.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub(crate) enum HandshakeError {
    /// The `DoHandshake` call to the handshaker service failed.
    #[error("handshaker service call failed: {0}")]
    Rpc(grpc_compio::Status),
    /// The handshaker service ended the call before the handshake finished.
    #[error("handshaker service closed the call before the handshake finished")]
    ServiceClosed,
    /// A handshaker service response carried no status.
    #[error("handshaker service response has no status")]
    MissingStatus,
    /// The handshaker service reported a failure.
    #[error("status {code} from handshaker service: {details}")]
    Service {
        /// The gRPC status code the service sent.
        code: u32,
        /// The service's message.
        details: String,
    },
    /// The handshaker service's result is unusable.
    #[error("invalid handshake result: {0}")]
    InvalidResult(&'static str),
    /// The peer supports no RPC protocol version this side supports.
    #[error("peer RPC protocol versions are incompatible with ours")]
    IncompatibleRpcVersions,
    /// The peer's identity is none of the configured target identities.
    #[error("peer identity {peer:?} is not one of the target identities")]
    TargetMismatch {
        /// The identity the peer authenticated as.
        peer: String,
    },
    /// The peer closed the connection before the handshake finished.
    #[error("peer closed the connection during the ALTS handshake")]
    PeerClosed,
    /// Reading from or writing to the peer failed.
    #[error("ALTS handshake I/O failed: {0}")]
    Io(#[from] io::Error),
    /// The state machine got an event it can't take in its current state:
    /// a bug in the driver.
    #[error("ALTS handshake got {0} in the wrong state")]
    WrongState(&'static str),
}
