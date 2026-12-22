//! QUIC connection IDs that name the server slot (HTTP/3 steering).
//!
//! A per-slot HTTP/3 server runs one UDP socket per slot on one port
//! (`SO_REUSEPORT`). The kernel picks a socket per datagram by hashing the
//! 4-tuple unless a reuseport program picks one. When a client's address
//! changes (NAT rebinding, migration), the hash picks another slot's socket,
//! whose endpoint doesn't know the connection, and the connection breaks.
//!
//! So every server-issued connection ID carries its slot, in a fixed
//! 8-byte layout after the QUIC-LB draft's plaintext one:
//!
//! ```text
//! byte 0     0b010_00111: config marker 0b010, then the length of the rest (7)
//! bytes 1-2  the slot, u16 big endian
//! bytes 3-7  random
//! ```
//!
//! A reuseport program reads the destination connection ID of each datagram
//! and returns the slot as the socket index (`select` is the model it
//! follows). Anything else (a generic client's random Initial DCID, a short
//! or odd datagram) returns [`NO_SLOT`], which is out of range, so the kernel
//! falls back to its hash. A grpc-compio client steering to slot K picks an
//! Initial DCID in the same layout ([`initial_dcid`]).

use compio::quic::{ConnectionId, ConnectionIdGenerator};

/// The length of every connection ID a steering server issues.
pub(crate) const CID_LEN: usize = 8;

/// Byte 0 of a steering connection ID: marker `0b010` in the top three bits,
/// then the length of the rest, `CID_LEN - 1`.
pub(crate) const FIRST_BYTE: u8 = (0b010 << 5) | (CID_LEN as u8 - 1);

/// The socket index meaning "no slot named": out of range for any group, so
/// the kernel uses its hash.
#[cfg_attr(not(target_os = "linux"), allow(dead_code))]
pub(crate) const NO_SLOT: u32 = u32::MAX;

/// The QUIC header form bit: set on long headers.
#[cfg(any(test, fuzzing))]
const LONG_HEADER: u8 = 0x80;

/// Where a long header's destination connection ID length byte is: after the
/// first byte and the 4-byte version.
#[cfg(any(test, fuzzing))]
const LONG_DCID_LEN_AT: usize = 5;

/// Where the destination connection ID starts in a short header.
#[cfg(any(test, fuzzing))]
const SHORT_DCID_AT: usize = 1;

/// A steering connection ID for `slot`, with `random` in the rest.
pub(crate) fn encode(slot: u16, random: [u8; CID_LEN - 3]) -> [u8; CID_LEN] {
    let [high, low] = slot.to_be_bytes();
    let mut cid = [0u8; CID_LEN];
    cid[0] = FIRST_BYTE;
    cid[1] = high;
    cid[2] = low;
    cid[3..].copy_from_slice(&random);
    cid
}

/// The slot a steering connection ID names, or `None` for any other ID.
pub(crate) fn decode(cid: &[u8]) -> Option<u16> {
    match cid {
        [FIRST_BYTE, high, low, _, _, _, _, _] => Some(u16::from_be_bytes([*high, *low])),
        _ => None,
    }
}

/// The socket index a reuseport program returns for a datagram with this
/// UDP payload: the slot its destination connection ID names, or
/// [`NO_SLOT`]. The kernel then treats an index at or past the group's size
/// as [`NO_SLOT`]; [`socket_for`] adds that step.
///
/// This is the model the kernel program is tested against (the simulator
/// has no UDP, so nothing else needs it).
#[cfg(any(test, fuzzing))]
pub(crate) fn select(payload: &[u8]) -> u32 {
    let Some(&first) = payload.first() else {
        return NO_SLOT;
    };
    let dcid = if first & LONG_HEADER != 0 {
        match payload.get(LONG_DCID_LEN_AT) {
            Some(&len) if usize::from(len) == CID_LEN => {
                payload.get(LONG_DCID_LEN_AT + 1..LONG_DCID_LEN_AT + 1 + CID_LEN)
            }
            _ => None,
        }
    } else {
        payload.get(SHORT_DCID_AT..SHORT_DCID_AT + CID_LEN)
    };
    dcid.and_then(decode).map_or(NO_SLOT, u32::from)
}

/// The socket a reuseport group of `sockets` gives this datagram: `Some`
/// index when the program names one in range, `None` when the kernel falls
/// back to its hash.
#[cfg(any(test, fuzzing))]
pub(crate) fn socket_for(payload: &[u8], sockets: u32) -> Option<u32> {
    let index = select(payload);
    (index < sockets).then_some(index)
}

/// Fills `out` with cryptographically secure random bytes, from the rustls
/// provider grpc-compio uses for TLS.
fn fill_random(out: &mut [u8]) {
    crate::transport::tls::provider()
        .secure_random
        .fill(out)
        .expect("the system random source works");
}

/// A random steering connection ID for `slot`.
fn random_cid(slot: u16) -> ConnectionId {
    let mut random = [0u8; CID_LEN - 3];
    fill_random(&mut random);
    ConnectionId::new(&encode(slot, random))
}

/// The Initial destination connection ID of a client steering to `slot`.
pub(crate) fn initial_dcid(slot: u16) -> ConnectionId {
    random_cid(slot)
}

/// Issues a slot's connection IDs (quinn's `EndpointConfig::cid_generator`).
#[derive(Debug, Clone, Copy)]
pub(crate) struct SlotCids {
    slot: u16,
}

impl SlotCids {
    pub(crate) fn new(slot: u16) -> Self {
        SlotCids { slot }
    }
}

impl ConnectionIdGenerator for SlotCids {
    fn generate_cid(&mut self) -> ConnectionId {
        random_cid(self.slot)
    }

    fn validate(&self, cid: &ConnectionId) -> Result<(), quinn_proto::InvalidCid> {
        // A short-header datagram for an ID another slot issued reached the
        // wrong socket (no kernel routing): drop it rather than answer it
        // with a stateless reset.
        match decode(cid) {
            Some(slot) if slot == self.slot => Ok(()),
            _ => Err(quinn_proto::InvalidCid),
        }
    }

    fn cid_len(&self) -> usize {
        CID_LEN
    }

    fn cid_lifetime(&self) -> Option<std::time::Duration> {
        None
    }
}

#[cfg(test)]
mod tests;
