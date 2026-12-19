//! The gRPC [channelz] service (`grpc.channelz.v1.Channelz`) for
//! grpc-compio, and the [`admin`] services.
//!
//! Channelz reports the servers, channels, subchannels and sockets of a
//! process, with their call, stream and message counts, so tools like
//! `grpcdebug` can inspect a running server. The data comes from a
//! [`Channelz`] registry, which servers and channels report to:
//!
//! ```no_run
//! use grpc_compio::channelz::Channelz;
//! use grpc_compio::transport::Server;
//! use grpc_compio_channelz::{ChannelzServer, ChannelzService};
//!
//! # async fn serve_one_core(channelz: Channelz) -> Result<(), grpc_compio::transport::Error> {
//! // `channelz` is Send + Sync: make one, and share it with every core.
//! Server::builder()
//!     .channelz(&channelz)
//!     .add_service(ChannelzServer::new(ChannelzService::new(channelz)))
//!     .serve("[::1]:50051".parse().unwrap())
//!     .await
//! # }
//! ```
//!
//! or, in one call, with [`admin::add_admin_services`].
//!
//! Every method answers for the whole registry, whichever core it runs on.
//! The lists (`GetTopChannels`, `GetServers`, `GetServerSockets`) are paged
//! by id: a page holds at most `max_results` entities (100 when 0) from the
//! start id on, by ascending id, and `end` is set on the last one. An id
//! that names nothing, or an entity of another kind, is `NOT_FOUND`.
//!
//! Socket options and flow-control windows are not reported; `summary` in
//! `GetSocket` changes nothing, since nothing costly is reported.
//!
//! [channelz]: https://github.com/grpc/proposal/blob/master/A14-channelz.md

#![deny(missing_docs)]
#![cfg_attr(docsrs, feature(doc_cfg))]

pub mod admin;
pub mod pb;
mod service;

pub use grpc_compio::channelz::Channelz;
pub use pb::channelz_client::ChannelzClient;
pub use pb::channelz_server::ChannelzServer;
pub use service::ChannelzService;
