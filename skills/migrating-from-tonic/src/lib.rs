//! The complete examples of the [migrating-from-tonic skill]: each one is a
//! tonic program ported to grpc-compio, with its server and its client in
//! one `run` function that checks what the client gets.
//!
//! | Example | Shows |
//! |---|---|
//! | [`streaming`] | the four kinds of call; `futures` channels in place of tokio's `mpsc` and `ReceiverStream` |
//! | [`tls`] | mutual TLS: `ServerTlsConfig`, `ClientTlsConfig`, `Request::peer_certs` |
//! | [`interceptors`] | a server's and a client's interceptor in place of a tower stack |
//! | [`health`] | `HealthReporter` in place of `tonic_health::server::health_reporter()` |
//! | [`reflection`] | the reflection service, from the descriptor set `build.rs` writes |
//! | [`per_slot`] | serving on every slot: a closure run on each instead of one `serve` on a multi-threaded runtime |
//!
//! Run them all with `cargo run -p skill-migrating-from-tonic`, or one by
//! name (`cargo run -p skill-migrating-from-tonic -- tls`). The tests run
//! them on compio.
//!
//! [migrating-from-tonic skill]: https://github.com/mattisonchao/grpc-compio/blob/main/skills/migrating-from-tonic/SKILL.md

pub mod echo;
pub mod health;
pub mod interceptors;
pub mod pb;
pub mod per_slot;
pub mod reflection;
pub mod serve;
pub mod streaming;
pub mod tls;

/// What every example returns: `Box<dyn Error>` needs no `Send` here, as
/// nothing leaves the slot.
pub type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error>>;
