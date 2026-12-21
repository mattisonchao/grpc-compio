//! Streaming stress workloads for simulated tests: many long streams,
//! client-streaming, server-streaming or both ways, with slow readers that
//! stall flow control, checked for lost, duplicated and reordered messages
//! and for streams that never end.
//!
//! Serve [`service()`] on the nodes, run a [`Stress`] against them under
//! faults, and [`check`](Report::check) its [`Report`]:
//!
//! ```
//! use std::time::Duration;
//!
//! use grpc_compio::rt::sim::Cluster;
//! use grpc_compio::rt::sim::stress::{self, Kind, Stress};
//! use grpc_compio::rt;
//! use grpc_compio::server::Server;
//!
//! # fn main() {
//! rt::test(|| async {
//!     let cluster = Cluster::builder()
//!         .nodes(1)
//!         .start(|_| async { Server::builder().add_service(stress::service()) })
//!         .await
//!         .unwrap();
//!     let report = Stress::new(Kind::Bidi)
//!         .streams(4)
//!         .messages(50)
//!         .size(1024)
//!         .slow_reader(Duration::from_millis(5))
//!         .run(&cluster[0].channel())
//!         .await;
//!     report.check().unwrap();
//!     assert_eq!(report.ok(), 4);
//! });
//! # }
//! ```
//!
//! Each message carries its stream and sequence number, padded to the
//! asked size. Bidirectional streams are echoed back; client streams are
//! checked by the server, which answers with what it saw; server streams
//! are checked by the client.

mod codec;
mod driver;
mod message;
mod service;

pub use self::driver::{Kind, Report, StreamReport, Stress, StressError};
pub use self::service::{StressService, service};
