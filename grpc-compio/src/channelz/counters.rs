//! The counters a core keeps for its channelz entities, and the snapshots
//! read from them.

use std::cell::Cell;
use std::time::{Instant, SystemTime};

use crate::rt;

/// The connectivity state of a channel or subchannel, as gRPC defines it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
#[non_exhaustive]
pub enum ConnectivityState {
    /// Not known.
    #[default]
    Unknown,
    /// Not connected and not trying to.
    Idle,
    /// Connecting.
    Connecting,
    /// Connected and taking calls.
    Ready,
    /// The last attempt to connect failed.
    TransientFailure,
    /// Shut down for good.
    Shutdown,
}

/// The calls of a server, channel or subchannel, as a snapshot.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct CallStats {
    /// Calls started.
    pub started: u64,
    /// Calls that ended with `OK`.
    pub succeeded: u64,
    /// Calls that ended with any other status.
    pub failed: u64,
    /// When the last call started.
    pub last_started: Option<SystemTime>,
}

/// The streams and messages of one socket, as a snapshot.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct SocketStats {
    /// Streams started, by either end.
    pub streams_started: u64,
    /// Streams that ended with `OK`.
    pub streams_succeeded: u64,
    /// Streams that ended any other way.
    pub streams_failed: u64,
    /// gRPC messages sent.
    pub messages_sent: u64,
    /// gRPC messages received.
    pub messages_received: u64,
    /// Keep-alive pings sent.
    pub keepalives_sent: u64,
    /// When this end last started a stream.
    pub last_local_stream_created: Option<SystemTime>,
    /// When the other end last started a stream.
    pub last_remote_stream_created: Option<SystemTime>,
    /// When a message was last sent.
    pub last_message_sent: Option<SystemTime>,
    /// When a message was last received.
    pub last_message_received: Option<SystemTime>,
    /// The most concurrent streams the peer allows, once it has said.
    pub peer_max_concurrent_streams: Option<u32>,
    /// The HTTP/2 error code of the GOAWAY the peer sent, if it sent one.
    pub received_goaway: Option<u32>,
}

/// The call counters of one server, channel or subchannel.
///
/// Only the core that owns the entity writes them, with plain `Cell`s: no
/// atomics or locks. Channelz reads them by asking that core for a
/// snapshot.
#[derive(Debug, Default)]
pub struct CallCounters {
    started: Cell<u64>,
    succeeded: Cell<u64>,
    failed: Cell<u64>,
    last_started: Cell<Option<Instant>>,
}

impl CallCounters {
    /// A call started now.
    pub fn call_started(&self) {
        self.call_started_at(rt::now());
    }

    pub(crate) fn call_started_at(&self, now: Instant) {
        bump(&self.started);
        self.last_started.set(Some(now));
    }

    /// A call ended, with `OK` (`ok`) or another status.
    pub fn call_ended(&self, ok: bool) {
        bump(if ok { &self.succeeded } else { &self.failed });
    }

    /// The counters as they are now.
    pub fn stats(&self) -> CallStats {
        let clock = Clock::now();
        CallStats {
            started: self.started.get(),
            succeeded: self.succeeded.get(),
            failed: self.failed.get(),
            last_started: clock.wall(self.last_started.get()),
        }
    }
}

/// The stream and message counters of one socket (connection).
///
/// Written only by the core that owns the connection, as
/// [`CallCounters`].
#[derive(Debug, Default)]
pub struct SocketCounters {
    streams_started: Cell<u64>,
    streams_succeeded: Cell<u64>,
    streams_failed: Cell<u64>,
    messages_sent: Cell<u64>,
    messages_received: Cell<u64>,
    keepalives_sent: Cell<u64>,
    last_local_stream: Cell<Option<Instant>>,
    last_remote_stream: Cell<Option<Instant>>,
    last_sent: Cell<Option<Instant>>,
    last_received: Cell<Option<Instant>>,
    peer_max_streams: Cell<Option<u32>>,
    goaway: Cell<Option<u32>>,
}

impl SocketCounters {
    /// This end started a stream (a client's call).
    pub fn local_stream_started(&self) {
        bump(&self.streams_started);
        self.last_local_stream.set(Some(rt::now()));
    }

    /// The other end started a stream (a call to a server).
    pub fn remote_stream_started(&self) {
        self.remote_stream_started_at(rt::now());
    }

    pub(crate) fn remote_stream_started_at(&self, now: Instant) {
        bump(&self.streams_started);
        self.last_remote_stream.set(Some(now));
    }

    /// A stream ended, with `OK` (`ok`) or another way.
    pub fn stream_ended(&self, ok: bool) {
        bump(if ok {
            &self.streams_succeeded
        } else {
            &self.streams_failed
        });
    }

    /// A gRPC message went out.
    pub fn message_sent(&self) {
        bump(&self.messages_sent);
        self.last_sent.set(Some(rt::now()));
    }

    /// A gRPC message came in.
    pub fn message_received(&self) {
        bump(&self.messages_received);
        self.last_received.set(Some(rt::now()));
    }

    /// A keep-alive ping went out.
    pub fn keepalive_sent(&self) {
        bump(&self.keepalives_sent);
    }

    /// The peer allows at most `max` concurrent streams.
    pub fn set_peer_max_concurrent_streams(&self, max: Option<u32>) {
        self.peer_max_streams.set(max);
    }

    /// The peer sent a GOAWAY with this HTTP/2 error code.
    pub fn goaway_received(&self, code: u32) {
        self.goaway.set(Some(code));
    }

    /// The counters as they are now.
    pub fn stats(&self) -> SocketStats {
        let clock = Clock::now();
        SocketStats {
            streams_started: self.streams_started.get(),
            streams_succeeded: self.streams_succeeded.get(),
            streams_failed: self.streams_failed.get(),
            messages_sent: self.messages_sent.get(),
            messages_received: self.messages_received.get(),
            keepalives_sent: self.keepalives_sent.get(),
            last_local_stream_created: clock.wall(self.last_local_stream.get()),
            last_remote_stream_created: clock.wall(self.last_remote_stream.get()),
            last_message_sent: clock.wall(self.last_sent.get()),
            last_message_received: clock.wall(self.last_received.get()),
            peer_max_concurrent_streams: self.peer_max_streams.get(),
            received_goaway: self.goaway.get(),
        }
    }
}

fn bump(counter: &Cell<u64>) {
    counter.set(counter.get().wrapping_add(1));
}

/// The runtime's clock and the wall clock read together, to turn runtime
/// instants into wall-clock times.
pub(crate) struct Clock {
    now: Instant,
    wall: SystemTime,
}

impl Clock {
    pub(crate) fn now() -> Self {
        Clock {
            now: rt::now(),
            wall: SystemTime::now(),
        }
    }

    pub(crate) fn wall(&self, at: Option<Instant>) -> Option<SystemTime> {
        let ago = self.now.saturating_duration_since(at?);
        Some(self.wall.checked_sub(ago).unwrap_or(SystemTime::UNIX_EPOCH))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn call_counters_count() {
        rt::test(|| async {
            let calls = CallCounters::default();
            assert_eq!(calls.stats(), CallStats::default());
            calls.call_started();
            calls.call_started();
            calls.call_ended(true);
            calls.call_ended(false);
            let stats = calls.stats();
            assert_eq!((stats.started, stats.succeeded, stats.failed), (2, 1, 1));
            assert!(stats.last_started.is_some());
        });
    }

    #[test]
    fn socket_counters_count() {
        rt::test(|| async {
            let socket = SocketCounters::default();
            socket.remote_stream_started();
            socket.local_stream_started();
            socket.message_received();
            socket.message_sent();
            socket.message_sent();
            socket.stream_ended(true);
            socket.stream_ended(false);
            socket.keepalive_sent();
            let stats = socket.stats();
            assert_eq!(stats.streams_started, 2);
            assert_eq!((stats.streams_succeeded, stats.streams_failed), (1, 1));
            assert_eq!((stats.messages_sent, stats.messages_received), (2, 1));
            assert_eq!(stats.keepalives_sent, 1);
            assert!(stats.last_local_stream_created.is_some());
            assert!(stats.last_remote_stream_created.is_some());
            assert!(stats.last_message_sent.is_some());
            assert!(stats.last_message_received.is_some());
        });
    }

    #[test]
    fn wall_times_follow_the_runtime_clock() {
        rt::test(|| async {
            let calls = CallCounters::default();
            calls.call_started();
            rt::sleep(std::time::Duration::from_millis(100)).await;
            let before = SystemTime::now();
            let started = calls.stats().last_started.unwrap();
            let ago = before.duration_since(started).unwrap_or_default();
            assert!(ago >= std::time::Duration::from_millis(90), "{ago:?}");
        });
    }
}
