use std::fmt;
use std::net::SocketAddr;
use std::rc::Rc;

use http::Uri;

use super::super::subchannel::SubchannelHandle;

/// A ready connection a [`Picker`](super::Picker) can choose.
#[derive(Clone)]
pub struct Backend {
    uri: Uri,
    address: Option<SocketAddr>,
    pub(crate) subchannel: Rc<SubchannelHandle>,
}

impl Backend {
    pub(crate) fn new(
        uri: Uri,
        address: Option<SocketAddr>,
        subchannel: Rc<SubchannelHandle>,
    ) -> Self {
        Backend {
            uri,
            address,
            subchannel,
        }
    }

    /// The URI of the endpoint the connection was made with. Backends from
    /// one resolver share it.
    pub fn uri(&self) -> &Uri {
        &self.uri
    }

    /// The address the resolver found for this backend, if it came from a
    /// resolver.
    pub fn address(&self) -> Option<SocketAddr> {
        self.address
    }
}

impl fmt::Debug for Backend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Backend")
            .field("uri", &self.uri)
            .field("address", &self.address)
            .finish()
    }
}
