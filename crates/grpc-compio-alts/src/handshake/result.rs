//! What a finished handshake hands the record protocol and the connection:
//! the checked result from the handshaker service.

use std::collections::HashMap;
use std::fmt;

use bytes::Bytes;

use super::error::HandshakeError;
use super::options::MIN_FRAME_SIZE;
use super::options::MIN_KEY_DATA_LEN;
use super::options::RPC_VERSION;
use crate::pb;
use crate::pb::identity::IdentityOneof;
use crate::pb::rpc_protocol_versions::Version;

/// A finished ALTS handshake: the negotiated record protocol and its key,
/// both sides' identities, and the bytes the peer sent after its last
/// handshake message.
#[derive(Clone, PartialEq)]
pub(crate) struct HandshakeResult {
    /// The record protocol the service chose, e.g. `ALTSRP_GCM_AES128_REKEY`.
    pub(crate) record_protocol: String,
    /// The key data for the record protocol (at least 44 bytes).
    pub(crate) key_data: Vec<u8>,
    /// Who the peer authenticated as.
    pub(crate) peer_identity: pb::Identity,
    /// Who this side authenticated as.
    pub(crate) local_identity: pb::Identity,
    /// The RPC protocol versions the peer supports.
    pub(crate) peer_rpc_versions: pb::RpcProtocolVersions,
    /// The negotiated application protocol (`grpc`).
    pub(crate) application_protocol: String,
    /// The negotiated record frame size, or `None` when the peer named none
    /// (then frames are [`MIN_FRAME_SIZE`], see [`Self::frame_size`]).
    pub(crate) max_frame_size: Option<usize>,
    /// Bytes from the peer that follow the handshake: the start of the
    /// record protocol stream.
    pub(crate) leftover: Bytes,
    /// The attributes of the peer's identity.
    pub(crate) peer_attributes: HashMap<String, String>,
}

impl HandshakeResult {
    /// Checks the service's `result` and builds the handshake result.
    ///
    /// `local_max_frame_size` is the largest frame this side asked for;
    /// `targets` the service accounts the peer must be one of (empty: any).
    pub(crate) fn from_service(
        result: pb::HandshakerResult,
        leftover: Bytes,
        local_max_frame_size: usize,
        targets: &[String],
    ) -> Result<HandshakeResult, HandshakeError> {
        let peer_identity = result
            .peer_identity
            .ok_or(HandshakeError::InvalidResult("no peer identity"))?;
        let peer_account = service_account(&peer_identity)
            .ok_or(HandshakeError::InvalidResult("no peer service account"))?
            .to_owned();
        if result.key_data.len() < MIN_KEY_DATA_LEN {
            return Err(HandshakeError::InvalidResult("key data too short"));
        }
        let peer_rpc_versions = result
            .peer_rpc_versions
            .ok_or(HandshakeError::InvalidResult("no peer RPC versions"))?;
        if result.application_protocol.is_empty() {
            return Err(HandshakeError::InvalidResult("no application protocol"));
        }
        if result.record_protocol.is_empty() {
            return Err(HandshakeError::InvalidResult("no record protocol"));
        }
        let local_identity = result
            .local_identity
            .ok_or(HandshakeError::InvalidResult("no local identity"))?;
        if !rpc_versions_compatible(&peer_rpc_versions) {
            return Err(HandshakeError::IncompatibleRpcVersions);
        }
        if !targets.is_empty() && !targets.contains(&peer_account) {
            return Err(HandshakeError::TargetMismatch { peer: peer_account });
        }
        // usize is at least 32 bits on every target grpc-compio supports.
        let max_frame_size = match result.max_frame_size as usize {
            0 => None,
            peer => Some(peer.min(local_max_frame_size).max(MIN_FRAME_SIZE)),
        };
        Ok(HandshakeResult {
            peer_attributes: peer_identity.attributes.clone(),
            record_protocol: result.record_protocol,
            key_data: result.key_data,
            peer_identity,
            local_identity,
            peer_rpc_versions,
            application_protocol: result.application_protocol,
            max_frame_size,
            leftover,
        })
    }

    /// The record frame size to use: the negotiated one, or
    /// [`MIN_FRAME_SIZE`] when the peer named none.
    pub(crate) fn frame_size(&self) -> usize {
        self.max_frame_size.unwrap_or(MIN_FRAME_SIZE)
    }
}

impl fmt::Debug for HandshakeResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HandshakeResult")
            .field("record_protocol", &self.record_protocol)
            .field("key_data", &format_args!("<{} bytes>", self.key_data.len()))
            .field("peer_identity", &self.peer_identity)
            .field("local_identity", &self.local_identity)
            .field("peer_rpc_versions", &self.peer_rpc_versions)
            .field("application_protocol", &self.application_protocol)
            .field("max_frame_size", &self.max_frame_size)
            .field("leftover", &self.leftover.len())
            .field("peer_attributes", &self.peer_attributes)
            .finish()
    }
}

/// The identity's service account, if it has a non-empty one.
pub(crate) fn service_account(identity: &pb::Identity) -> Option<&str> {
    match &identity.identity_oneof {
        Some(IdentityOneof::ServiceAccount(account)) if !account.is_empty() => Some(account),
        _ => None,
    }
}

/// Whether the peer's version range overlaps ours: the lower of the two
/// highest versions is at least the higher of the two lowest.
pub(crate) fn rpc_versions_compatible(peer: &pb::RpcProtocolVersions) -> bool {
    let key = |v: Option<&Version>| v.map_or((0, 0), |v| (v.major, v.minor));
    let peer_max = key(peer.max_rpc_version.as_ref());
    let peer_min = key(peer.min_rpc_version.as_ref());
    peer_max.min(RPC_VERSION) >= peer_min.max(RPC_VERSION)
}

/// Our RPC protocol versions, as the start requests carry them.
pub(crate) fn local_rpc_versions() -> pb::RpcProtocolVersions {
    let version = Version {
        major: RPC_VERSION.0,
        minor: RPC_VERSION.1,
    };
    pb::RpcProtocolVersions {
        max_rpc_version: Some(version),
        min_rpc_version: Some(version),
    }
}
