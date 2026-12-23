//! Nothing but the dependencies: the tests are in `tests/`.
//!
//! grpc-compio-otel (with `prometheus`) and the SDK are normal dependencies,
//! not dev ones, so that their features apply when `just otel-histograms-api`
//! documents grpc-compio-otel alone; naming them here keeps them used.

use grpc_compio_otel as _;
use opentelemetry_sdk as _;
