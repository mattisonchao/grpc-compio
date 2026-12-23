//! The grpclb load-balancing policy (gRFCs A5 and A26) for grpc-compio
//! clients.
//!
//! A grpclb balancer tells clients which backends to use: the client asks
//! it for a server list on a long-lived `BalanceLoad` call, spreads calls
//! over the list's backends (each call carrying its backend's `lb-token`),
//! drops the calls the list says to drop, and reports its calls back.
//!
//! - **Selecting it (gRFC A26):** the service config's
//!   `loadBalancingConfig` names `grpclb`, with an optional `childPolicy`
//!   (`round_robin`, the default, or `pick_first`) and `serviceName`.
//!   Register [`GrpclbPolicy`] in the channel's
//!   [`Registry`](grpc_compio::client::__internal::Registry).
//! - **Finding the balancers (gRFC A5):** the resolver hands them to the
//!   policy as a [`GrpclbBalancers`](grpc_compio::client::__internal::GrpclbBalancers)
//!   attribute, never as backends. grpc-compio's DNS resolver looks up
//!   `_grpclb._tcp.<host>` SRV records when its SRV queries are on.
//! - **Fallback:** until the first server list (10 s by default), when the
//!   balancer call fails before one, when the balancer says so, and when
//!   every backend fails while the balancer gives no list, calls go to the
//!   resolver's own backends.
//!
//! ```
//! use grpc_compio::client::__internal::Registry;
//! use grpc_compio_grpclb::GrpclbPolicy;
//!
//! let mut registry = Registry::default();
//! registry.register(GrpclbPolicy::new("my-service.example.com"));
//! ```

#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod balancer;
mod config;
pub mod pb;
mod picker;
mod policy;
mod stats;

pub use picker::LB_TOKEN_HEADER;
pub use policy::{
    DEFAULT_FALLBACK_TIMEOUT, DEFAULT_SUBCHANNEL_CACHE_INTERVAL, GrpclbPolicy,
    NAME as GRPCLB_POLICY_NAME,
};
