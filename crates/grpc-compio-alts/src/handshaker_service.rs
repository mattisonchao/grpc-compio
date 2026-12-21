//! Where the handshaker service is, and the channel to it on each core.

use std::io;
use std::sync::OnceLock;

use grpc_compio::client::Channel;
use grpc_compio::client::Endpoint;

use crate::error::AltsError;

/// The handshaker service on Google Cloud: the metadata server.
const DEFAULT_ADDRESS: &str = "http://metadata.google.internal.:8080";

/// The file whose contents say what machine this is, on Linux.
const PRODUCT_NAME: &str = "/sys/class/dmi/id/product_name";

/// The handshaker service a client or server asks.
#[derive(Debug, Clone, Default)]
pub(crate) enum HandshakerService {
    /// Google Cloud's, usable only on Google Cloud.
    #[default]
    Default,
    /// One the application named.
    At(Box<Endpoint>),
}

impl HandshakerService {
    /// The service at `address` (`host:port`, or a URI as endpoints take).
    pub(crate) fn at(address: &str) -> Result<Self, AltsError> {
        Endpoint::from_shared(address.to_owned())
            .map(|endpoint| HandshakerService::At(Box::new(endpoint)))
            .map_err(|source| AltsError::InvalidHandshakerAddress {
                address: address.to_owned(),
                source,
            })
    }

    /// A channel to the service for one handshake. It connects on the
    /// handshake's first request and closes with it. (gRPC C++ shares one
    /// channel; a channel lives on the runtime that made it, and a cache
    /// that outlived its runtime would hand out dead channels.)
    ///
    /// # Errors
    ///
    /// For the default service, when this machine isn't on Google Cloud: as
    /// gRPC C++, ALTS works off Google Cloud only with a handshaker service
    /// named explicitly.
    pub(crate) fn channel(&self) -> io::Result<Channel> {
        Ok(self.endpoint(is_running_on_google_cloud)?.connect_lazy())
    }

    /// The endpoint of the service; `on_google_cloud` says whether the
    /// default one may be used.
    fn endpoint(&self, on_google_cloud: impl FnOnce() -> bool) -> io::Result<Endpoint> {
        match self {
            HandshakerService::At(endpoint) => Ok(Endpoint::clone(endpoint)),
            HandshakerService::Default if on_google_cloud() => {
                Ok(Endpoint::from_static(DEFAULT_ADDRESS))
            }
            HandshakerService::Default => Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "ALTS needs Google Cloud, or a handshaker service address set explicitly",
            )),
        }
    }
}

/// `bytes` as a local record frame size: within what ALTS allows.
pub(crate) fn frame_size(bytes: usize) -> usize {
    bytes.clamp(
        crate::handshake::MIN_FRAME_SIZE,
        crate::handshake::MAX_FRAME_SIZE,
    )
}

/// Whether this is a Google Cloud VM, as gRPC C++ decides on Linux: the DMI
/// product name is "Google" or "Google Compute Engine". Read once per process;
/// false on other systems or when the file can't be read.
///
/// Linux only: gRPC C++ also checks the BIOS through the registry on Windows,
/// which this doesn't, so it is false on Windows.
///
/// ```no_run
/// if grpc_compio_alts::is_running_on_google_cloud() {
///     // ALTS with Google Cloud's handshaker service is available.
/// }
/// ```
pub fn is_running_on_google_cloud() -> bool {
    static ON_GOOGLE_CLOUD: OnceLock<bool> = OnceLock::new();
    *ON_GOOGLE_CLOUD.get_or_init(|| {
        grpc_compio::rt::on_the_real_disk(|| std::fs::read_to_string(PRODUCT_NAME))
            .is_ok_and(|name| is_google_product(&name))
    })
}

fn is_google_product(name: &str) -> bool {
    matches!(name.trim(), "Google" | "Google Compute Engine")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn google_machines_are_known_by_their_product_name() {
        assert!(is_google_product("Google Compute Engine\n"));
        assert!(is_google_product("Google"));
        assert!(!is_google_product("Standard PC (Q35 + ICH9, 2009)"));
    }

    #[test]
    fn the_default_service_is_the_metadata_server_on_google_cloud_only() {
        let on = HandshakerService::Default.endpoint(|| true).unwrap();
        assert_eq!(
            on.uri().to_string(),
            "http://metadata.google.internal.:8080/"
        );
        let off = HandshakerService::Default.endpoint(|| false).unwrap_err();
        assert_eq!(off.kind(), io::ErrorKind::Unsupported);
    }

    #[test]
    fn a_bad_address_is_an_error() {
        let error = HandshakerService::at("http://[::1").unwrap_err();
        assert!(error.to_string().contains("http://[::1"), "{error}");
        assert!(matches!(
            HandshakerService::at("127.0.0.1:8080"),
            Ok(HandshakerService::At(_))
        ));
    }
}
