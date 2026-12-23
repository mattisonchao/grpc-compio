//! The client side of gRPC: channels to servers, and the helper generated
//! clients call.
//!
//! A [`Channel`] holds one HTTP/2 connection to one server, dialed when the
//! first call needs it and again after it ends, or, when balanced, a
//! connection to each of several servers. It belongs to the slot that made it
//! (it is `!Send`); make one per slot to call from several slots.

// HTTP/3 discovery through alt-svc; sans-IO, so tested on every runtime.
#[cfg_attr(not(feature = "http3"), allow(dead_code))]
mod alt_svc;
mod attempts;
mod balance;
mod balance_channel;
mod balanced;
mod call;
mod channel;
mod config_selector;
mod connector;
mod dial;
mod endpoint;
mod goaway_watch;
mod grpc;
mod handle;
mod health_check;
mod hints;
mod http2;
#[cfg(all(test, feature = "server"))]
mod http2_edge_tests;
#[cfg(all(test, feature = "server"))]
mod http2_tests;
#[cfg(feature = "http3")]
mod http3;
mod idle;
pub mod lb;
mod limit;
mod observe;
mod slot_aware;
pub use self::observe::TelemetryLabel;
mod owner;
mod proxy;
mod redirect;
mod registry;
mod replay;
pub mod resolver;
pub mod service_config;
mod steering;
mod subchannel;
mod tap;
mod transport;

use std::future::Future;

pub use self::balance_channel::{BalanceSender, Change, SendError};
pub use self::balanced::Balanced;
pub(crate) use self::call::ResponseSource;
pub use self::call::{ClientStream, RetryStats};
#[cfg(feature = "server")]
pub(crate) use self::channel::Forwarded;
pub use self::config_selector::{
    CallConfig, ConfigSelector, FilterRequest, FilterStart, RouteFilter, RouteFilterCall,
};
#[allow(deprecated)]
pub use self::connector::{ConnectTarget, Connector, DialTarget, TcpConnector};
pub use self::endpoint::Endpoint;
pub use self::grpc::Grpc;
pub use self::handle::Channel;
pub use self::proxy::{Proxy, ProxyError};
pub use self::slot_aware::SlotAwareChannel;
#[cfg(feature = "server")]
pub(crate) use self::steering::{STEERED_IDLE, SteerTo};
#[cfg(feature = "server")]
pub(crate) use self::transport::Reset as StreamReset;
use crate::{Request, Status};

/// Something calls can be made on: a [`Channel`], or a channel wrapped by
/// an interceptor.
pub trait GrpcService: Clone + 'static {
    /// Opens a call to `path` (`/package.Service/Method`) with the metadata
    /// and options of `request`. Responses larger than `max_response_size`
    /// fail the call.
    ///
    /// A call made through [`Grpc`] (as generated clients make them) carries
    /// its kind in `request.extensions()` as a
    /// [`CallType`](crate::service::CallType): a wrapper recording metrics
    /// can label calls with it.
    fn call(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> impl Future<Output = Result<ClientStream, Status>>;
}
