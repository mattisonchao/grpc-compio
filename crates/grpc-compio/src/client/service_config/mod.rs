//! gRPC [service config]: per-method call settings a client applies, given
//! as JSON by the service owner (for example in DNS) or by the application.
//!
//! [`str::parse`] into a [`ServiceConfig`] reads and validates the JSON as gRPC C++ and
//! grpc-go do, and [`ServiceConfig::method_config`] finds the settings for a
//! call by its path.
//!
//! ```
//! use std::time::Duration;
//! use grpc_compio::client::service_config::ServiceConfig;
//!
//! let config = r#"{
//!     "methodConfig": [
//!         { "name": [{ "service": "echo.Echo" }], "timeout": "1.5s" },
//!         { "name": [{}], "waitForReady": true }
//!     ]
//! }"#.parse::<ServiceConfig>()?;
//!
//! let echo = config.method_config("/echo.Echo/Say").unwrap();
//! assert_eq!(echo.timeout(), Some(Duration::from_millis(1500)));
//! // Other services get the default entry.
//! let other = config.method_config("/other.Service/Call").unwrap();
//! assert_eq!(other.wait_for_ready(), Some(true));
//! # Ok::<(), grpc_compio::client::service_config::ServiceConfigError>(())
//! ```
//!
//! [service config]: https://github.com/grpc/grpc/blob/master/doc/service_config.md

mod duration;
pub(crate) mod json;
mod policy;
mod retry;
mod throttle;

pub use self::config::ServiceConfig;
pub use self::json::{FieldErrors, ServiceConfigError};
pub use self::method_config::MethodConfig;
pub use self::policy::{
    HedgingPolicy, MAX_ATTEMPTS_LIMIT, RetryPolicy, RetryPolicyError, RetryThrottling,
};
pub use self::retry::{HedgingDecision, Pushback, RetryDecision, RetryState};
pub use self::throttle::RetryThrottler;

mod config;
mod method_config;
#[cfg(test)]
mod tests;
