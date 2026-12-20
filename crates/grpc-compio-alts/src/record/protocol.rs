//! The record protocols and the two sides of a connection.

use std::str::FromStr;

use super::error::RecordError;

/// A record protocol the handshake can agree on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RecordProtocol {
    /// `ALTSRP_GCM_AES128`: one AES-128-GCM key for the whole connection.
    Aes128Gcm,
    /// `ALTSRP_GCM_AES128_REKEY`: AES-128-GCM under a key derived from the
    /// frame counter, renewed every 2^16 frames, with a masked nonce.
    Aes128GcmRekey,
}

impl RecordProtocol {
    /// The name the handshaker service uses.
    pub(crate) const fn name(self) -> &'static str {
        match self {
            RecordProtocol::Aes128Gcm => "ALTSRP_GCM_AES128",
            RecordProtocol::Aes128GcmRekey => "ALTSRP_GCM_AES128_REKEY",
        }
    }

    /// The bytes of handshake key data it uses: an AES-128 key, or a 32-byte
    /// key-derivation key followed by a 12-byte nonce mask.
    pub(crate) const fn key_len(self) -> usize {
        match self {
            RecordProtocol::Aes128Gcm => 16,
            RecordProtocol::Aes128GcmRekey => 44,
        }
    }

    /// How many low bytes of the 12-byte counter number the frames: a
    /// direction carries at most 2^(8 * n) - 1 frames.
    pub(crate) const fn counter_bytes(self) -> usize {
        match self {
            RecordProtocol::Aes128Gcm => 5,
            RecordProtocol::Aes128GcmRekey => 8,
        }
    }
}

impl FromStr for RecordProtocol {
    type Err = RecordError;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        [RecordProtocol::Aes128Gcm, RecordProtocol::Aes128GcmRekey]
            .into_iter()
            .find(|protocol| protocol.name() == s)
            .ok_or_else(|| RecordError::UnknownProtocol(s.to_owned()))
    }
}

/// Which end of the connection a protector seals for.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Side {
    /// The side that dialed.
    Client,
    /// The side that accepted.
    Server,
}

impl Side {
    /// The other end.
    pub(crate) const fn peer(self) -> Side {
        match self {
            Side::Client => Side::Server,
            Side::Server => Side::Client,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_the_handshaker_names() {
        for protocol in [RecordProtocol::Aes128Gcm, RecordProtocol::Aes128GcmRekey] {
            assert_eq!(protocol.name().parse::<RecordProtocol>(), Ok(protocol));
        }
        let err = "ALTSRP_GCM_AES256".parse::<RecordProtocol>().unwrap_err();
        assert_eq!(
            err,
            RecordError::UnknownProtocol("ALTSRP_GCM_AES256".into())
        );
        assert_eq!(
            err.to_string(),
            "unsupported ALTS record protocol \"ALTSRP_GCM_AES256\""
        );
    }

    #[test]
    fn sides_are_each_others_peer() {
        assert_eq!(Side::Client.peer(), Side::Server);
        assert_eq!(Side::Server.peer(), Side::Client);
    }
}
