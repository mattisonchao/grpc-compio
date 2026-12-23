//! What an ALTS handshake established about a connection, for handlers.

use std::collections::HashMap;

use grpc_compio::Request;
use grpc_compio::credentials::Protection;

use crate::handshake::HandshakeResult;
use crate::pb;

/// What the ALTS handshake established about a connection: the peer's
/// service account and attributes, the protocols agreed on, and this
/// side's own identity. The fields of `grpc.gcp.AltsContext`.
///
/// An [`AltsServer`](crate::AltsServer) puts it in the extensions of every
/// request on the connection; read it with [`AltsContext::from_request`].
#[derive(Debug, Clone, PartialEq)]
pub struct AltsContext {
    application_protocol: String,
    record_protocol: String,
    peer_service_account: String,
    local_service_account: String,
    peer_rpc_versions: pb::RpcProtocolVersions,
    peer_attributes: HashMap<String, String>,
}

impl AltsContext {
    pub(crate) fn of(result: &HandshakeResult) -> Self {
        let account = |identity| {
            crate::handshake::service_account(identity)
                .unwrap_or_default()
                .to_owned()
        };
        AltsContext {
            application_protocol: result.application_protocol.clone(),
            record_protocol: result.record_protocol.clone(),
            peer_service_account: account(&result.peer_identity),
            local_service_account: account(&result.local_identity),
            peer_rpc_versions: result.peer_rpc_versions,
            peer_attributes: result.peer_attributes.clone(),
        }
    }

    /// The ALTS context of the connection `request` arrived on; `None` if
    /// it didn't arrive over ALTS.
    pub fn from_request<T>(request: &Request<T>) -> Option<&AltsContext> {
        request.extensions().get()
    }

    /// The application protocol agreed on: `grpc`.
    pub fn application_protocol(&self) -> &str {
        &self.application_protocol
    }

    /// The record protocol that protects the connection, such as
    /// `ALTSRP_GCM_AES128_REKEY`.
    pub fn record_protocol(&self) -> &str {
        &self.record_protocol
    }

    /// How well the connection is protected: always privacy and integrity.
    pub fn protection(&self) -> Protection {
        Protection::Privacy
    }

    /// The old name of [`protection`](Self::protection).
    #[deprecated(since = "0.13.0", note = "renamed to `protection`")]
    pub fn security_level(&self) -> Protection {
        Protection::Privacy
    }

    /// The service account the peer authenticated as.
    pub fn peer_service_account(&self) -> &str {
        &self.peer_service_account
    }

    /// The service account this side authenticated as.
    pub fn local_service_account(&self) -> &str {
        &self.local_service_account
    }

    /// The RPC protocol versions the peer supports.
    pub fn peer_rpc_versions(&self) -> &pb::RpcProtocolVersions {
        &self.peer_rpc_versions
    }

    /// The peer's attribute `key`, if it has one.
    pub fn peer_attribute(&self, key: &str) -> Option<&str> {
        self.peer_attributes.get(key).map(String::as_str)
    }

    /// The peer's attributes, in no particular order.
    pub fn peer_attributes(&self) -> impl Iterator<Item = (&str, &str)> {
        self.peer_attributes
            .iter()
            .map(|(key, value)| (key.as_str(), value.as_str()))
    }

    /// The context as the `grpc.gcp.AltsContext` message.
    pub fn to_proto(&self) -> pb::AltsContext {
        pb::AltsContext {
            application_protocol: self.application_protocol.clone(),
            record_protocol: self.record_protocol.clone(),
            security_level: pb::SecurityLevel::IntegrityAndPrivacy.into(),
            peer_service_account: self.peer_service_account.clone(),
            local_service_account: self.local_service_account.clone(),
            peer_rpc_versions: Some(self.peer_rpc_versions),
            peer_attributes: self.peer_attributes.clone(),
        }
    }
}

#[cfg(test)]
mod tests;
