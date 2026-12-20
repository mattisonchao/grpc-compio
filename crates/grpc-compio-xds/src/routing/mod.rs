//! Routing calls by an xDS configuration ([gRFC A28], timeouts from
//! [gRFC A31], request hashes from [gRFC A42]): the logic of the xDS config
//! selector.
//!
//! A [`RouteTable`] is built from a complete [`XdsConfig`]. For each call it
//! finds the first route of the chosen virtual host that matches the call's
//! path, headers and runtime fraction, picks a cluster (by weight when the
//! route splits traffic), and works out the call's timeout, retry policy and
//! ring hash.
//!
//! [gRFC A28]: https://github.com/grpc/proposal/blob/master/A28-xds-traffic-splitting-and-routing.md
//! [gRFC A31]: https://github.com/grpc/proposal/blob/master/A31-xds-timeout-support-and-config-selector.md
//! [gRFC A42]: https://github.com/grpc/proposal/blob/master/A42-xds-ring-hash-lb-policy.md
//!
//! [`XdsConfig`]: crate::config::XdsConfig

mod xxhash;

use self::headers::visible_header;
pub use self::table::{CLUSTER_PREFIX, ClusterRef, PLUGIN_PREFIX, RouteResult, RouteTable};
pub(crate) use self::table::{ChildToken, Released};

/// A call's request headers, as routing sees them.
pub trait CallHeaders {
    /// The value of `name` (lower case), several values joined with `,`;
    /// `None` when absent.
    fn header(&self, name: &str) -> Option<String>;
}

mod headers;
mod table;
#[cfg(test)]
mod tests;
