//! The route lookup service (RLS, gRFC A36) for grpc-compio clients.
//!
//! RLS routes each call to a target that a lookup service names for it:
//! the call's keys (from its method, headers and the channel's host, by
//! the configured key builders) are looked up, the answer is cached, and
//! the call goes to a channel to the target.

#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod cache;
mod channel;
mod config;
mod keys;
pub mod pb;
mod policy;
mod throttle;

pub use channel::{RLS_DATA_HEADER, RlsChannel};
pub use config::{
    ConfigError, DEFAULT_LOOKUP_TIMEOUT, MAX_CACHE_SIZE_BYTES, MAX_MAX_AGE, RlsConfig, RouteLookup,
};
pub use keys::{KeyBuilders, KeyMap};
pub use policy::{NAME as RLS_POLICY_NAME, RlsPolicy, TargetSubscriber};
