//! `ChildChannelConfig`: settings for the channels gRPC makes on its own
//! (gRFC A110).

use std::fmt;
use std::sync::Arc;

use bytes::Bytes;

use super::Endpoint;
use crate::transport::Error;

/// A configurator: changes an endpoint's settings.
type Configure = Arc<dyn Fn(Endpoint) -> Endpoint + Send + Sync>;

/// Settings for the child channels a channel, a server or an xDS client
/// makes on its own, as gRFC A110 describes: the xDS client's channels to
/// the management servers (ADS and LRS), the RLS lookup channel, and the
/// channels other internal components open. The application never sees
/// those channels, so this is how it gives them observers, metrics, call
/// credentials or limits.
///
/// The settings are opaque to the parent: a channel built from an
/// [`Endpoint`] with a child config doesn't apply it to itself, it only
/// carries it for its children. Every child gets the same settings, and
/// passes them on to its own children (an RLS lookup channel through an
/// `xds:` target, say), at any depth.
///
/// A component that makes a child channel starts it from
/// [`endpoint`](Self::endpoint) (or runs [`apply`](Self::apply) on an
/// endpoint of its own) and then sets what it needs to work (its URI,
/// its transport security) after, so those win over the configurators.
///
/// ```
/// use grpc_compio::client::{ChildChannelConfig, Endpoint};
/// use std::time::Duration;
///
/// let children = ChildChannelConfig::new()
///     .configure(|e| e.timeout(Duration::from_secs(5)));
/// let endpoint = Endpoint::from_static("http://[::1]:50051").child_channel_config(children);
///
/// // What a component does to open a child channel of that endpoint's
/// // channels:
/// let child = endpoint
///     .child_channels()
///     .expect("set above")
///     .endpoint("http://xds.example.com:443")
///     .expect("valid URI");
/// assert!(child.child_channels().is_some(), "carried on to grandchildren");
/// ```
///
/// It is `Send` and `Sync`: one config serves the channels of every core.
#[derive(Clone, Default)]
pub struct ChildChannelConfig {
    configure: Vec<Configure>,
}

impl ChildChannelConfig {
    /// A config that changes nothing: children still carry it on.
    pub fn new() -> Self {
        Self::default()
    }

    /// Adds `f`, which changes the settings of each child channel's
    /// endpoint. Configurators run in the order they were added.
    pub fn configure(mut self, f: impl Fn(Endpoint) -> Endpoint + Send + Sync + 'static) -> Self {
        self.configure.push(Arc::new(f));
        self
    }

    /// `endpoint` with the configurators run on it, carrying this config
    /// on for its own children. The component then sets what it needs.
    pub fn apply(&self, endpoint: Endpoint) -> Endpoint {
        let endpoint = self.configure.iter().fold(endpoint, |e, f| f(e));
        endpoint.child_channel_config(self.clone())
    }

    /// An endpoint for `uri`, with the configurators run on it, carrying
    /// this config on for its own children (see [`apply`](Self::apply)).
    pub fn endpoint(&self, uri: impl Into<Bytes>) -> Result<Endpoint, Error> {
        Endpoint::from_shared(uri).map(|endpoint| self.apply(endpoint))
    }
}

impl fmt::Debug for ChildChannelConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ChildChannelConfig")
            .field("configurators", &self.configure.len())
            .finish()
    }
}
