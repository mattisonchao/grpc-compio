//! gRPC C++'s end-to-end scenarios, rewritten for grpc-compio.
//!
//! One test binary per area: fewer binaries build and link faster. Each
//! module was a test file of its own; they run on compio and under the
//! deterministic runtime unless they say otherwise.

mod cancel;
mod client;
#[path = "../common/mod.rs"]
mod common;
mod connection;
mod connectivity;
mod deadline;
mod flow;
mod max_message_length;
mod metadata;
mod shutdown;
mod streaming;
mod unary;
