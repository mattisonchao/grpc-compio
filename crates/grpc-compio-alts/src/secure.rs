//! From a finished handshake to the secured stream HTTP/2 runs on.

use std::io;

use grpc_compio::transport::AsyncRead;
use grpc_compio::transport::AsyncWrite;
use grpc_compio::transport::Handshaken;

use crate::context::AltsContext;
use crate::handshake::HandshakeError;
use crate::handshake::HandshakeResult;
use crate::io::AltsIo;
use crate::record::Protector;
use crate::record::RecordProtocol;
use crate::record::Side;

/// `io`, after the handshake that gave `result`, secured by the record
/// protocol it agreed on, with its [`AltsContext`] for requests.
pub(crate) fn secure<S>(io: S, result: HandshakeResult, side: Side) -> io::Result<Handshaken>
where
    S: AsyncRead + AsyncWrite + Unpin + 'static,
{
    let protocol: RecordProtocol = result.record_protocol.parse().map_err(io::Error::other)?;
    let protector = Protector::new(protocol, &result.key_data, side, result.frame_size())
        .map_err(io::Error::other)?;
    let context = AltsContext::of(&result);
    Ok(Handshaken::new(AltsIo::new(io, protector, result.leftover)).with_extension(context))
}

/// A failed handshake as the I/O error a handshaker returns.
pub(crate) fn failed(error: HandshakeError) -> io::Error {
    io::Error::other(format!("ALTS handshake: {error}"))
}
