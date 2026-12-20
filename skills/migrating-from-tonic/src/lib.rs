//! The complete examples of the [migrating-from-tonic skill]: each one is a
//! tonic program ported to grpc-compio, with its server and its client in
//! one `run` function that checks what the client gets.
//!
//! | Example | Shows |
//! |---|---|
//! | [`streaming`] | the four kinds of call; `futures` channels in place of tokio's `mpsc` and `ReceiverStream` |
//! | [`tls`] | mutual TLS: `ServerTlsConfig`, `ClientTlsConfig`, `Request::peer_certs` |
//! | [`layers`] | a server `Layer` and a client interceptor in place of a tower stack |
//! | [`health`] | `HealthReporter` in place of `tonic_health::server::health_reporter()` |
//! | [`reflection`] | the reflection service, from the descriptor set `build.rs` writes |
//! | [`per_core`] | serving on every core: a factory instead of one `serve` on a multi-threaded runtime |
//!
//! Run them all with `cargo run -p skill-migrating-from-tonic`, or one by
//! name (`cargo run -p skill-migrating-from-tonic -- tls`). The tests run
//! them on compio and on compio-sim.
//!
//! [migrating-from-tonic skill]: https://github.com/mattisonchao/grpc-compio/blob/main/skills/migrating-from-tonic/SKILL.md

pub mod echo;
pub mod health;
pub mod layers;
pub mod pb;
pub mod per_core;
pub mod reflection;
pub mod serve;
pub mod streaming;
pub mod tls;

/// What every example returns: `Box<dyn Error>` needs no `Send` here, as
/// nothing leaves the core.
pub type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
