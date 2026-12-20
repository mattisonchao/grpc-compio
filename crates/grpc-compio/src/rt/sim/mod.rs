//! The gRPC simulation layer over
//! [compio-sim](https://github.com/mattisonchao/compio-sim): gRPC clusters,
//! RPC-level faults and checks for tests that run under
//! `RUSTFLAGS="--cfg compio_sim"`.
//!
//! compio-sim simulates machines, processes, disks and the network, and
//! knows nothing about gRPC. This module adds what a gRPC test needs on top
//! of it, so projects keep only their domain glue:
//!
//! - [`Cluster`]: a group of gRPC server nodes, each a simulated process on a
//!   machine of its own, named and reachable by DNS, that the test can
//!   crash, restart, power off, wipe, partition and shut down gracefully;
//!   with channels to one node or to all of them.
//! - [`serve`] and [`channel_to`]: the same building blocks for a
//!   `compio_sim::workload::ClusterSpec`, where compio-sim draws the cluster
//!   from the seed.
//!
//! The module exists only under `--cfg compio_sim` with the `client` and
//! `server` features, and is hidden, as [`rt`](super) is: it is for tests.
//! Nothing here is covered by the semver promise yet.
//!
//! # Example
//!
//! ```
//! use grpc_compio::rt::{self, sim::Cluster};
//! use grpc_compio::server::Server;
//!
//! # use grpc_compio::server::{Call, NamedService, Service};
//! # use grpc_compio::Status;
//! # struct Kv;
//! # impl NamedService for Kv { const NAME: &'static str = "kv.Kv"; }
//! # impl Service for Kv { async fn call(&self, _: Call) -> Status { Status::ok("") } }
//! # fn main() {
//! rt::test(|| async {
//!     let cluster = Cluster::builder()
//!         .nodes(3)
//!         .name("kv")
//!         .start(|_node| async { Server::builder().add_service(Kv) })
//!         .await
//!         .unwrap();
//!     let _channel = cluster[0].channel();
//!     // A crash: the process dies, its machine and disk stay.
//!     cluster[0].kill();
//!     cluster[0].restart();
//!     cluster[0].serving().await;
//! });
//! # }
//! ```

mod client;
mod cluster;
mod node;
mod serving;
mod signal;
mod spec;

pub use self::client::Client;
pub use self::cluster::{Cluster, ClusterBuilder, ClusterError};
pub use self::node::{Node, NodeCx};
pub use self::spec::{channel_to, serve};
