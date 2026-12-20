//! What each side asks the handshaker service for.

/// The application protocol ALTS negotiates for gRPC.
pub(crate) const APPLICATION_PROTOCOL: &str = "grpc";
/// The record protocols offered by default, most preferred first.
pub(crate) const RECORD_PROTOCOLS: [&str; 2] = ["ALTSRP_GCM_AES128_REKEY", "ALTSRP_GCM_AES128"];
/// The RPC protocol version this side supports, as (major, minor); it is
/// both the highest and the lowest.
pub(crate) const RPC_VERSION: (u32, u32) = (2, 1);
/// The smallest record frame; also the frame size when the peer names none.
pub(crate) const MIN_FRAME_SIZE: usize = 16 * 1024;
/// The largest record frame, and the default this side asks for.
pub(crate) const MAX_FRAME_SIZE: usize = 1024 * 1024;
/// The shortest key data accepted: the rekeying AES-128-GCM record
/// protocol's key and nonce mask.
pub(crate) const MIN_KEY_DATA_LEN: usize = 44;
/// The default limit on handshakes in progress at once, per core and side.
pub(crate) const DEFAULT_MAX_CONCURRENT_HANDSHAKES: usize = 100;

/// Settings for the client side of a handshake.
#[derive(Debug, Clone)]
pub(crate) struct ClientOptions {
    /// The name the channel dials, passed to the service as `target_name`.
    pub(crate) target_name: String,
    /// Service accounts the peer must be one of; empty accepts any peer.
    pub(crate) target_service_accounts: Vec<String>,
    /// The service account to authenticate as; `None` lets the service pick.
    pub(crate) local_service_account: Option<String>,
    /// Record protocols offered, most preferred first.
    pub(crate) record_protocols: Vec<String>,
    /// The largest record frame this side accepts.
    pub(crate) max_frame_size: usize,
    /// Handshakes in progress at once on this core; more wait their turn.
    pub(crate) max_concurrent_handshakes: usize,
}

impl Default for ClientOptions {
    fn default() -> Self {
        ClientOptions {
            target_name: String::new(),
            target_service_accounts: Vec::new(),
            local_service_account: None,
            record_protocols: default_record_protocols(),
            max_frame_size: MAX_FRAME_SIZE,
            max_concurrent_handshakes: DEFAULT_MAX_CONCURRENT_HANDSHAKES,
        }
    }
}

/// Settings for the server side of a handshake.
#[derive(Debug, Clone)]
pub(crate) struct ServerOptions {
    /// Service accounts this server may authenticate as; empty lets the
    /// service pick.
    pub(crate) local_service_accounts: Vec<String>,
    /// Record protocols offered, most preferred first.
    pub(crate) record_protocols: Vec<String>,
    /// The largest record frame this side accepts.
    pub(crate) max_frame_size: usize,
    /// Handshakes in progress at once on this core; more wait their turn.
    pub(crate) max_concurrent_handshakes: usize,
}

impl Default for ServerOptions {
    fn default() -> Self {
        ServerOptions {
            local_service_accounts: Vec::new(),
            record_protocols: default_record_protocols(),
            max_frame_size: MAX_FRAME_SIZE,
            max_concurrent_handshakes: DEFAULT_MAX_CONCURRENT_HANDSHAKES,
        }
    }
}

fn default_record_protocols() -> Vec<String> {
    RECORD_PROTOCOLS.iter().map(|p| (*p).to_owned()).collect()
}
