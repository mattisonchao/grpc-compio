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
#[non_exhaustive]
pub enum AuthType {
    /// Nothing: plaintext.
    #[default]
    Insecure,
    /// TLS.
    Tls,
    /// Local credentials: the peer is on the same machine.
    Local,
    /// ALTS (Application Layer Transport Security), Google Cloud's
    /// transport security between workloads.
    Alts,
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

    /// An ALTS connection: privacy and integrity.
    pub const ALTS: AuthInfo = AuthInfo {
        auth_type: AuthType::Alts,
        security_level: SecurityLevel::PrivacyAndIntegrity,
    };

    /// How a connection secured by `auth_type` is protected: for a
    /// [`ClientHandshaker`](crate::transport::ClientHandshaker) or
    /// [`ServerHandshaker`](crate::transport::ServerHandshaker) to say what
    /// its connections get.
    pub const fn new(auth_type: AuthType, security_level: SecurityLevel) -> AuthInfo {
        AuthInfo {
            auth_type,
            security_level,
        }
    }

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
