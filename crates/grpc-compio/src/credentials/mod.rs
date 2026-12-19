//! Credentials: how a connection is secured, and what each call carries.
//!
//! - [`SecurityLevel`] and [`AuthInfo`] say how well a connection is
//!   protected. Servers report them to handlers through
//!   [`Request::auth_info`](crate::Request::auth_info).
//! - Local credentials accept only connections that never leave the
//!   machine: Unix domain sockets, in-process transports and loopback TCP.
//!   See [`Server::local_credentials`](crate::server::Server::local_credentials)
//!   and [`ChannelCredentials::local`].
//! - [`CallCredentials`] add metadata to each call, such as a
//!   [`BearerToken`]; [`ChannelCredentials`] combine how connections are
//!   secured with call credentials.

#[cfg(feature = "client")]
mod call;
#[cfg(feature = "client")]
mod channel;

#[cfg(feature = "client")]
pub use call::{BearerToken, CallCredentials, InvalidToken, RequestInfo};
#[cfg(feature = "client")]
pub(crate) use call::{Binding, CallCredentialsList};
#[cfg(feature = "client")]
pub use channel::ChannelCredentials;
#[cfg(feature = "client")]
pub(crate) use channel::Kind as ChannelKind;

/// How well a connection protects what goes over it, weakest first, as
/// gRPC defines the levels.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub enum SecurityLevel {
    /// Anyone on the path can read and change the traffic: plaintext TCP.
    #[default]
    NoSecurity,
    /// The traffic can be read but not changed.
    IntegrityOnly,
    /// The traffic can be neither read nor changed: TLS, or a transport
    /// that never leaves the machine.
    PrivacyAndIntegrity,
}

/// What secured a connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum AuthType {
    /// Nothing: plaintext.
    #[default]
    Insecure,
    /// TLS.
    Tls,
    /// Local credentials: the peer is on the same machine.
    Local,
}

/// How a connection was secured, and how well.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct AuthInfo {
    auth_type: AuthType,
    security_level: SecurityLevel,
}

impl AuthInfo {
    /// A plaintext connection: no security.
    pub const INSECURE: AuthInfo = AuthInfo {
        auth_type: AuthType::Insecure,
        security_level: SecurityLevel::NoSecurity,
    };

    /// A TLS connection: privacy and integrity.
    pub const TLS: AuthInfo = AuthInfo {
        auth_type: AuthType::Tls,
        security_level: SecurityLevel::PrivacyAndIntegrity,
    };

    /// A local connection. Unix sockets and in-process transports can't be
    /// seen from outside the machine, so they get privacy and integrity;
    /// loopback TCP, which other local users can capture, gets none, as in
    /// gRPC.
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    pub(crate) const fn local(over_tcp: bool) -> AuthInfo {
        AuthInfo {
            auth_type: AuthType::Local,
            security_level: if over_tcp {
                SecurityLevel::NoSecurity
            } else {
                SecurityLevel::PrivacyAndIntegrity
            },
        }
    }

    /// What secured the connection.
    pub fn auth_type(&self) -> AuthType {
        self.auth_type
    }

    /// How well the connection is protected.
    pub fn security_level(&self) -> SecurityLevel {
        self.security_level
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn levels_are_ordered_weakest_first() {
        assert!(SecurityLevel::NoSecurity < SecurityLevel::IntegrityOnly);
        assert!(SecurityLevel::IntegrityOnly < SecurityLevel::PrivacyAndIntegrity);
        assert_eq!(AuthInfo::default(), AuthInfo::INSECURE);
    }

    #[test]
    fn local_tcp_is_not_private() {
        assert_eq!(
            AuthInfo::local(true).security_level(),
            SecurityLevel::NoSecurity
        );
        assert_eq!(
            AuthInfo::local(false).security_level(),
            SecurityLevel::PrivacyAndIntegrity
        );
        assert_eq!(AuthInfo::local(false).auth_type(), AuthType::Local);
        assert_eq!(AuthInfo::TLS.auth_type(), AuthType::Tls);
    }
}
