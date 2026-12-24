//! Entry points for the fuzz targets in `fuzz/`, into parsers that aren't
//! public. Built only under `--cfg fuzzing` (which `cargo fuzz` sets), so
//! it is never part of the API.

use std::time::Duration;

#[cfg(feature = "server")]
use bytes::Bytes;

/// Reads a `grpc-timeout` value, as a server does.
pub fn decode_timeout(value: &[u8]) -> Option<Duration> {
    crate::timeout::decode_timeout(value)
}

/// Writes a `grpc-timeout` value, as a client does.
#[cfg(feature = "client")]
pub fn encode_timeout(timeout: Duration) -> String {
    crate::timeout::encode_timeout(timeout)
}

/// The longest timeout [`decode_timeout`] returns.
pub const LONGEST_TIMEOUT: Duration = crate::timeout::LONGEST;

/// HTTP/3 steering: the slot in a QUIC connection ID, and the socket a
/// reuseport group picks for a datagram.
#[cfg(feature = "http3")]
pub mod cid {
    use crate::transport::http3::cid;

    /// The length of a steering connection ID.
    pub const CID_LEN: usize = cid::CID_LEN;

    /// The index meaning "no slot named".
    pub const NO_SLOT: u32 = cid::NO_SLOT;

    /// A steering connection ID for `slot`.
    pub fn encode(slot: u16, random: [u8; CID_LEN - 3]) -> [u8; CID_LEN] {
        cid::encode(slot, random)
    }

    /// The slot a connection ID names.
    pub fn decode(id: &[u8]) -> Option<u16> {
        cid::decode(id)
    }

    /// The socket index the reuseport program returns for a UDP payload.
    pub fn select(payload: &[u8]) -> u32 {
        cid::select(payload)
    }

    /// The socket a group of `sockets` gives a UDP payload.
    pub fn socket_for(payload: &[u8], sockets: u32) -> Option<u32> {
        cid::socket_for(payload, sockets)
    }

    /// Whether slot `slot`'s endpoint takes a short-header datagram for
    /// connection ID `id` (at most 20 bytes).
    pub fn validate(slot: u16, id: &[u8]) -> bool {
        use compio::quic::ConnectionId;
        use compio::quic::ConnectionIdGenerator;
        cid::SlotCids::new(slot)
            .validate(&ConnectionId::new(id))
            .is_ok()
    }
}

/// What the CONNECT steering parser decided, with its bytes.
#[cfg(feature = "server")]
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Steered {
    /// Read more.
    NeedMore,
    /// Not a CONNECT: serve `bytes` (what earlier looks took) here.
    Plain {
        /// The bytes earlier looks took.
        bytes: Bytes,
    },
    /// Steer to `slot`; `rest` came after the head.
    Steer {
        /// The slot asked for.
        slot: u32,
        /// What came after the head.
        rest: Bytes,
    },
    /// Refused, with the reply sent.
    Refuse {
        /// The reply.
        reply: &'static [u8],
    },
}

/// The CONNECT steering parser of one TCP connection.
#[cfg(feature = "server")]
#[derive(Debug, Default)]
pub struct Steering(crate::routing::steer::Steering);

#[cfg(feature = "server")]
impl Steering {
    /// The longest head taken.
    pub const MAX_HEAD: usize = crate::routing::steer::MAX_HEAD;

    /// Looks at what the connection has buffered: how many bytes it takes,
    /// and its decision.
    pub fn look(&mut self, buffered: &[u8]) -> (usize, Steered) {
        use crate::routing::steer::Decision;
        let (taken, decision) = self.0.look(buffered);
        let steered = match decision {
            Decision::NeedMore => Steered::NeedMore,
            Decision::Plain { bytes } => Steered::Plain { bytes },
            Decision::Steer { slot, rest } => Steered::Steer { slot, rest },
            Decision::Refuse { reply, .. } => Steered::Refuse { reply },
        };
        (taken, steered)
    }
}

/// The message deframer of one call's stream.
#[derive(Debug)]
pub struct MessageDeframer(crate::codec::MessageDeframer);

impl MessageDeframer {
    /// A deframer that takes messages of at most `max_len` bytes.
    pub fn new(max_len: usize) -> Self {
        MessageDeframer(crate::codec::MessageDeframer::new(max_len))
    }

    /// The encoding of compressed messages; `None` refuses them.
    pub fn set_encoding(&mut self, encoding: Option<crate::codec::CompressionEncoding>) {
        self.0.set_encoding(encoding);
    }

    /// Adds bytes that arrived.
    pub fn push(&mut self, bytes: bytes::Bytes) {
        self.0.push(bytes);
    }

    /// The next message once all of it is here, `None` before.
    pub fn take_message(&mut self) -> Result<Option<bytes::Bytes>, crate::Status> {
        self.0.take_message()
    }

    /// The bytes that arrived and were not taken.
    pub fn buffered(&self) -> usize {
        self.0.buffered()
    }
}
