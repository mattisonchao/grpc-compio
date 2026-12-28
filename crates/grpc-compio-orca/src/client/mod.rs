//! The client side: reading the load report a call ends with, and
//! listening to a server's out-of-band reports.
//!
//! A call's report is in its trailers: read it with [`load_report`] from
//! [`Response::trailers`](grpc_compio::Response::trailers) or
//! [`Streaming::trailers`](grpc_compio::codec::Streaming::trailers). Code
//! that only sees the [`ClientStream`](grpc_compio::client::ClientStream)
//! (a load balancer, say) attaches a [`LoadReportHook`] to it, and
//! [`LoadReportInterceptor`] does that for every call a channel makes
//! (`channel.interceptor(LoadReportInterceptor::new(listener))`).
//!
//! [`OobWatcher`] keeps a `StreamCoreMetrics` stream open to one server
//! for any number of listeners.

mod oob;
mod per_call;

pub use self::oob::{OobListener, OobWatcher};
pub use crate::report::{LOAD_REPORT_TRAILER, LoadReportError, load_report};

#[allow(deprecated)]
pub use self::per_call::{LoadReportHook, LoadReportInterceptor, LoadReportLayer};
