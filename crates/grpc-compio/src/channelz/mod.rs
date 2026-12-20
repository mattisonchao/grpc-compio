//! Channelz data: what servers, channels, subchannels and sockets exist,
//! and their call, stream and message counts, for the channelz service
//! (`grpc-compio-channelz`) to report.
//!
//! A [`Channelz`] is the registry. It gives every entity a stable id, never
//! reused, and is `Send + Sync`, so one registry covers every core. Turn it
//! on for a server with [`Server::channelz`], and for a client channel with
//! [`Endpoint::channelz`]:
//!
//! ```no_run
//! use grpc_compio::channelz::Channelz;
//! use grpc_compio::client::Endpoint;
//! use grpc_compio::server::Server;
//!
//! let channelz = Channelz::new();
//! let server = Server::builder().channelz(&channelz);
//! let channel = Endpoint::from_static("http://[::1]:50051")
//!     .channelz(&channelz)
//!     .connect_lazy();
//! ```
//!
//! A server reports, on each core it serves on, its calls, its listening
//! socket and each connection (HTTP/2 or HTTP/3). A channel reports its
//! calls, state and trace from its first call on, a subchannel per address,
//! and each connection: addresses, TLS session, streams, messages,
//! keep-alives, the server's stream limit and its GOAWAY. Any other
//! [`GrpcService`](crate::client::GrpcService) can count its calls through
//! [`Channelz::track`] or [`TrackedChannel`]; custom transports and
//! balancers register with [`Channelz::server`] and [`Channelz::channel`].
//! Socket options and flow-control windows are not reported.
//!
//! Counting costs next to nothing, and nothing at all without channelz.
//! Each core keeps the counters of its own entities in plain `Cell`s, with
//! no atomics or locks on the call path. A reader on any thread asks the
//! owning core for a snapshot: each server or top channel has a small task
//! on its core that answers. Only registering and removing an entity (a
//! server, a channel, a connection) takes the registry's lock.
//!
//! [`Server::channelz`]: crate::server::Server::channelz
//! [`Endpoint::channelz`]: crate::client::Endpoint::channelz

mod counters;
mod node;
mod trace;
#[cfg(feature = "client")]
mod tracked;

pub use self::counters::{CallCounters, CallStats, SocketCounters, SocketStats};
pub use self::info::{ChannelInfo, EntityRef, Page, Security, ServerInfo, SocketInfo};
pub use self::node::{ChannelNode, ServerNode, SocketNode};
pub use self::registry::{Channelz, DEFAULT_PAGE_SIZE};
use self::registry::{Kind, NewEntry};
#[allow(deprecated)]
pub use self::trace::TRACE_EVENTS;
pub use self::trace::{
    ChannelTrace, DEFAULT_MAX_TRACE_EVENT_MEMORY_PER_NODE, Severity, TraceChild, TraceEvent,
};
#[cfg(feature = "client")]
pub use self::tracked::TrackedChannel;

mod info;
mod registry;
#[cfg(test)]
mod tests;
