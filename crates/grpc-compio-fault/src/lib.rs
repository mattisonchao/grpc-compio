//! Fault injection for grpc-compio clients (gRFC A33): delay calls, or
//! fail them before they reach the server, for a share of calls, with
//! the semantics of xDS's `HTTPFault` filter.
//!
//! The pieces are separate so a call filter can host them:
//!
//! - [`FaultConfig`]: the filter's configuration, built in code (an xDS
//!   client builds it from the `HTTPFault` proto).
//! - [`FaultConfig::decide`]: the fault for one call, from its metadata
//!   and a random source. Plain logic.
//! - [`FaultInjector`]: decides for each call and counts the faults
//!   active, for `max_active_faults`.
//! - [`FaultInterceptor`]: a client interceptor applying an injector to every
//!   call a channel makes
//!   (`channel.interceptor(FaultInterceptor::new(injector))`): it waits out the
//!   delay (within the call's deadline), then fails the call or opens it.

#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

mod config;
mod injector;
mod interceptor;

pub use self::injector::{ActiveFault, FaultInjector};
#[allow(deprecated)]
pub use self::interceptor::{FaultInterceptor, FaultLayer};
pub use config::{
    ABORT_GRPC_HEADER, ABORT_HTTP_HEADER, ABORT_PERCENTAGE_HEADER, AbortSource, DELAY_HEADER,
    DELAY_PERCENTAGE_HEADER, DelaySource, Denominator, Fault, FaultAbort, FaultConfig, FaultDelay,
    FractionalPercent,
};
