//! Fault injection for grpc-compio clients (gRFC A33): delay calls, or
//! fail them before they reach the server, for a share of calls, with
//! the semantics of xDS's `HTTPFault` filter.
//!
//! [`FaultConfig`] is the filter's configuration, built in code, and
//! [`FaultConfig::decide`] the fault for one call: plain logic that a
//! call filter can host.

mod config;

pub use config::{
    ABORT_GRPC_HEADER, ABORT_HTTP_HEADER, ABORT_PERCENTAGE_HEADER, AbortSource, DELAY_HEADER,
    DELAY_PERCENTAGE_HEADER, DelaySource, Denominator, Fault, FaultAbort, FaultConfig, FaultDelay,
    FractionalPercent,
};
