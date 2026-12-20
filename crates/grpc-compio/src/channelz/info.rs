use std::net::SocketAddr;

use super::counters::{CallStats, SocketStats};
use super::trace::ChannelTrace;
use crate::ConnectivityState;

/// The security of a socket: its TLS session.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Security {
    /// The negotiated cipher suite, by its standard name.
    pub cipher_suite: String,
    /// The certificate this end presented (DER), when known.
    pub local_certificate: Option<Vec<u8>>,
    /// The certificate the peer presented (DER), if it did.
    pub remote_certificate: Option<Vec<u8>>,
}

impl Security {
    /// A TLS session with `cipher_suite`.
    pub fn tls(
        cipher_suite: impl Into<String>,
        local_certificate: Option<Vec<u8>>,
        remote_certificate: Option<Vec<u8>>,
    ) -> Self {
        Security {
            cipher_suite: cipher_suite.into(),
            local_certificate,
            remote_certificate,
        }
    }
}

/// An entity's id and name, as other entities refer to it.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub struct EntityRef {
    /// The entity's channelz id.
    pub id: u64,
    /// Its name; may be empty.
    pub name: String,
}

/// A server, as channelz reports it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ServerInfo {
    /// The server.
    pub id: EntityRef,
    /// Its calls.
    pub calls: CallStats,
    /// The sockets it listens on.
    pub listen_sockets: Vec<EntityRef>,
    /// Its recent events.
    pub trace: ChannelTrace,
}

/// A channel or subchannel, as channelz reports it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct ChannelInfo {
    /// The channel.
    pub id: EntityRef,
    /// What it connects to.
    pub target: String,
    /// Its connectivity state.
    pub state: ConnectivityState,
    /// Its calls.
    pub calls: CallStats,
    /// Channels under it.
    pub channels: Vec<EntityRef>,
    /// Subchannels it balances over.
    pub subchannels: Vec<EntityRef>,
    /// Its connections.
    pub sockets: Vec<EntityRef>,
    /// Its recent events.
    pub trace: ChannelTrace,
}

/// A socket, as channelz reports it.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct SocketInfo {
    /// The socket.
    pub id: EntityRef,
    /// The local address, when known.
    pub local: Option<SocketAddr>,
    /// The remote address, when known (never for a listening socket).
    pub remote: Option<SocketAddr>,
    /// Its streams and messages.
    pub stats: SocketStats,
    /// Its TLS session, when it has one.
    pub security: Option<Security>,
}

/// One page of a listing.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct Page<T> {
    /// The items, by ascending id.
    pub items: Vec<T>,
    /// Whether this is the last page.
    pub end: bool,
}
