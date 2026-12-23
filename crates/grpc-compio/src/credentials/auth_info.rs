/// How well a connection protects what goes over it, weakest first: the
/// security levels gRPC defines (Go `credentials.SecurityLevel`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub enum Protection {
    /// Anyone on the path can read and change the traffic: plaintext TCP
    /// (gRPC `NoSecurity`).
    #[default]
    None,
    /// The traffic can be read but not changed (gRPC `IntegrityOnly`).
    Integrity,
    /// The traffic can be neither read nor changed: TLS, or a transport
    /// that never leaves the machine (gRPC `PrivacyAndIntegrity`).
    Privacy,
}

/// The old name of [`Protection`].
#[deprecated(since = "0.13.0", note = "renamed to `Protection`")]
pub type SecurityLevel = Protection;

/// The old variant names, for code written against `SecurityLevel`.
#[allow(non_upper_case_globals)]
impl Protection {
    /// The old name of [`Protection::None`].
    #[deprecated(since = "0.13.0", note = "renamed to `Protection::None`")]
    pub const NoSecurity: Protection = Protection::None;
    /// The old name of [`Protection::Integrity`].
    #[deprecated(since = "0.13.0", note = "renamed to `Protection::Integrity`")]
    pub const IntegrityOnly: Protection = Protection::Integrity;
    /// The old name of [`Protection::Privacy`].
    #[deprecated(since = "0.13.0", note = "renamed to `Protection::Privacy`")]
    pub const PrivacyAndIntegrity: Protection = Protection::Privacy;
}

/// What secured a connection (gRPC's auth type).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[non_exhaustive]
pub enum AuthKind {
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

/// The old name of [`AuthKind`].
#[deprecated(since = "0.13.0", note = "renamed to `AuthKind`")]
pub type AuthType = AuthKind;

/// How a connection was secured, and how well.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub struct AuthInfo {
    kind: AuthKind,
    protection: Protection,
}

impl AuthInfo {
    /// A plaintext connection: no protection.
    pub const INSECURE: AuthInfo = AuthInfo::new(AuthKind::Insecure, Protection::None);

    /// A TLS connection: privacy and integrity.
    pub const TLS: AuthInfo = AuthInfo::new(AuthKind::Tls, Protection::Privacy);

    /// An ALTS connection: privacy and integrity.
    pub const ALTS: AuthInfo = AuthInfo::new(AuthKind::Alts, Protection::Privacy);

    /// How a connection secured by `kind` is protected: for a
    /// [`ClientHandshaker`](crate::transport::ClientHandshaker) or
    /// [`ServerHandshaker`](crate::transport::ServerHandshaker) to say what
    /// its connections get.
    pub const fn new(kind: AuthKind, protection: Protection) -> AuthInfo {
        AuthInfo { kind, protection }
    }

    /// A local connection. Unix sockets and in-process transports can't be
    /// seen from outside the machine, so they get privacy and integrity;
    /// loopback TCP, which other local users can capture, gets none, as in
    /// gRPC.
    #[cfg_attr(not(feature = "server"), allow(dead_code))]
    pub(crate) const fn local(over_tcp: bool) -> AuthInfo {
        let protection = if over_tcp {
            Protection::None
        } else {
            Protection::Privacy
        };
        AuthInfo::new(AuthKind::Local, protection)
    }

    /// What secured the connection.
    pub fn kind(&self) -> AuthKind {
        self.kind
    }

    /// The old name of [`kind`](Self::kind).
    #[deprecated(since = "0.13.0", note = "renamed to `AuthInfo::kind`")]
    pub fn auth_type(&self) -> AuthKind {
        self.kind
    }

    /// How well the connection is protected.
    pub fn protection(&self) -> Protection {
        self.protection
    }

    /// The old name of [`protection`](Self::protection).
    #[deprecated(since = "0.13.0", note = "renamed to `AuthInfo::protection`")]
    pub fn security_level(&self) -> Protection {
        self.protection
    }
}
