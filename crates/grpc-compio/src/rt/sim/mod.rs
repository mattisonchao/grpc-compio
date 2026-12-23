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
//! - [`fault`]: RPC-level faults at named sites in the client and the server
//!   (a status, a delay, a reset stream, a GOAWAY, a stall), by rule, for
//!   one simulation.
//! - [`history`]: RPC histories for compio-sim's linearizability checker.
//! - [`timing`]: virtual-time records of attempts, arrivals and keep-alive
//!   PINGs, and checks of retry backoff, hedging and deadline propagation.
//!
//! The module exists only under `--cfg compio_sim` (the cluster harness also
//! needs the `client` and `server` features), and is hidden, as [`rt`](super) is: it is for tests.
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

// The cluster harness needs both a client and a server.
#[cfg(all(feature = "client", feature = "server"))]
mod client;
#[cfg(all(feature = "client", feature = "server"))]
mod cluster;
#[cfg(all(feature = "client", feature = "server"))]
mod endpoints;
#[cfg(all(feature = "client", feature = "server"))]
mod node;
#[cfg(all(feature = "client", feature = "server"))]
mod serving;
#[cfg(all(feature = "client", feature = "server"))]
mod signal;
#[cfg(all(feature = "client", feature = "server"))]
mod spec;

// RPC faults hook into the client and the server alike, so they build with
// either feature.
pub mod fault;
pub mod history;
pub(crate) mod report;
// The stress workloads need both a client and a server.
#[cfg(all(feature = "client", feature = "server"))]
pub mod stress;
pub mod timing;

#[cfg(all(feature = "client", feature = "server"))]
pub use self::client::Client;
#[cfg(all(feature = "client", feature = "server"))]
pub use self::cluster::{Cluster, ClusterBuilder, ClusterError};
#[cfg(all(feature = "client", feature = "server"))]
pub use self::endpoints::{Endpoints, EndpointsResolver};
#[cfg(all(feature = "client", feature = "server"))]
pub use self::node::{Node, NodeCx};
#[cfg(all(feature = "client", feature = "server"))]
pub use self::spec::{channel_to, serve};
/// How many of hyper's timer tasks (HTTP/1.1's timers) are alive in this
/// simulation: one per sleep hyper holds, none once its connections end.
#[cfg(feature = "http1")]
pub use crate::server::hyper_rt::live_timers as hyper_timers;
