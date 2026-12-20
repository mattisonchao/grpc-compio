//! The owner of one subchannel: the HTTP/2 connections a channel keeps to
//! one address, as a sans-IO state machine.
//!
//! It dials when asked, backs off after a failed dial, keeps connections
//! alive with PINGs, drains a connection the server sent GOAWAY on, and
//! opens extra connections when every one is at the server's
//! `SETTINGS_MAX_CONCURRENT_STREAMS` (gRFC A105), up to
//! `Endpoint::max_connections`.
//!
//! A core-aware channel's subchannels run as a connection group
//! ([`GroupConfig`]): calls go on the least loaded connection, another opens
//! once every one is busy (3/4 of its stream limit), and extra ones close
//! after a while with no streams.
//!
//! Its driver feeds it [`Event`]s with the current time and carries out the
//! [`Action`]s it returns, and wakes it with [`Event::Tick`] at
//! [`Subchannel::poll_timeout`]. It never reads the clock or does I/O, so
//! the tests below drive every case with fake time.

use std::borrow::Cow;
use std::io;
use std::rc::Rc;
use std::time::{Duration, Instant};

use super::backoff::{Backoff, BackoffConfig, MIN_CONNECT_TIMEOUT};
use crate::Status;
use crate::client::balance::SubchannelState;
use crate::util::later;

/// Names a connection of one subchannel. Never reused.
pub(crate) type ConnId = u64;

/// HTTP/2 keep-alive (gRFC A8).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct KeepAliveConfig {
    /// A PING goes out this long after the last one was answered.
    pub(crate) interval: Duration,
    /// How long an answer may take before the connection is closed.
    pub(crate) timeout: Duration,
    /// Also ping while no call is open.
    pub(crate) while_idle: bool,
    /// PINGs sent with nothing sent in between, before pinging stops until
    /// a call sends something; 0 for no limit.
    pub(crate) max_pings_without_data: u32,
}

/// How a subchannel connects.
#[derive(Debug, Clone)]
pub(crate) struct SubchannelConfig {
    /// What the subchannel dials, for error messages.
    pub(crate) target: std::rc::Rc<str>,
    /// How long one dial may take; `None` for gRPC's connection backoff:
    /// the longer of [`MIN_CONNECT_TIMEOUT`] and the wait the next failure
    /// would back off for.
    pub(crate) connect_timeout: Option<Duration>,
    pub(crate) keep_alive: Option<KeepAliveConfig>,
    /// The most connections open at once (at least 1).
    pub(crate) max_connections: usize,
    pub(crate) backoff: BackoffConfig,
    /// Run the connections as a group.
    pub(crate) group: Option<GroupConfig>,
    /// Close every connection but the oldest after this long with no
    /// streams, as a group does, while growing only when every connection is
    /// full: for connections steered to one server core.
    pub(crate) idle_extras: Option<Duration>,
}

/// A connection group: calls take the least loaded connection
/// ([`choose_least`]), another is dialed once every one is
/// [busy](busy_at) rather than full, and every connection but the oldest
/// closes after `idle_timeout` with no streams.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct GroupConfig {
    pub(crate) idle_timeout: Duration,
}

impl Default for GroupConfig {
    fn default() -> Self {
        GroupConfig {
            idle_timeout: Duration::from_secs(30),
        }
    }
}

/// The stream limit a group assumes of a server that sets none.
const UNSET_STREAM_LIMIT: u32 = 100;

/// How many open streams make a connection of a group busy: 3/4 of its
/// stream `limit` (of 100 when the server sets none), at least 1.
pub(crate) fn busy_at(limit: u32) -> u32 {
    let limit = if limit == u32::MAX {
        UNSET_STREAM_LIMIT
    } else {
        limit
    };
    let busy = (u64::from(limit) * 3).div_ceil(4).max(1);
    u32::try_from(busy).unwrap_or(u32::MAX)
}

/// What happened, as the driver saw it.
#[derive(Debug, Clone)]
pub(crate) enum Event {
    /// Leave idle: dial if nothing is up or being dialed.
    Connect,
    /// A call found every connection at its stream limit.
    StreamWanted,
    /// A dial ended: the connection is up (HTTP/2 handshake done), or failed.
    DialDone {
        conn: ConnId,
        result: Result<(), Status>,
    },
    /// The server's `SETTINGS_MAX_CONCURRENT_STREAMS` on `conn`; `None` for
    /// no limit.
    StreamLimit { conn: ConnId, limit: Option<u32> },
    /// A call opened a stream on `conn`.
    #[cfg(test)]
    StreamOpened { conn: ConnId },
    /// A stream on `conn` ended.
    #[cfg(test)]
    StreamClosed { conn: ConnId },
    /// `conn` has `streams` open now: for a driver that reads the count
    /// from its transport instead of seeing each stream.
    Load { conn: ConnId, streams: u32 },
    /// Something was last read on `conn` at `at`: the next keep-alive PING
    /// waits a full interval from then.
    Activity { conn: ConnId, at: Instant },
    /// A call sent request headers or data on `conn`: the count of PINGs
    /// without data starts over.
    DataSent { conn: ConnId },
    /// The answer to the last PING on `conn` came.
    PingAcked { conn: ConnId },
    /// The server sent GOAWAY on `conn`: no new streams there. With
    /// `too_many_pings` (ENHANCE_YOUR_CALM, "too_many_pings"), the
    /// keep-alive interval doubles, as gRFC A8 asks.
    GoAway { conn: ConnId, too_many_pings: bool },
    /// Why `conn` is ending, as the driver saw it (a GOAWAY, a socket
    /// error), before its `GoAway` or `Closed`: the first reason a
    /// connection gets is the one its disconnection is counted with.
    Reason { conn: ConnId, reason: Disconnect },
    /// `conn` ended on its own (the peer closed it, or it failed).
    Closed { conn: ConnId, status: Status },
    /// Close every connection now: the channel was closed. Calls on them
    /// fail with `status`. The subchannel can connect again afterwards.
    CloseAll { status: Status },
    /// The channel dropped this subchannel: give up dials, close idle
    /// connections, and let the others finish their calls. It never dials
    /// again.
    Drain,
    /// Time passed: deadlines up to `now` fire.
    Tick,
}

/// Why an open connection ended: gRFC A94's `grpc.disconnect_error`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Disconnect {
    /// The server sent GOAWAY with this error code.
    GoAway(u32),
    /// The subchannel closed it: the channel closed, or dropped the
    /// subchannel.
    Shutdown,
    /// The connection was reset (`ECONNRESET`).
    Reset,
    /// The connection timed out (`ETIMEDOUT`), or keep-alive gave up on it.
    TimedOut,
    /// The connection was aborted (`ECONNABORTED`).
    Aborted,
    /// Another socket error.
    Socket,
    /// Anything else.
    Unknown,
}

impl Disconnect {
    /// The reason for a socket error of `kind`.
    pub(crate) fn of_io(kind: io::ErrorKind) -> Self {
        match kind {
            io::ErrorKind::ConnectionReset => Disconnect::Reset,
            io::ErrorKind::TimedOut => Disconnect::TimedOut,
            io::ErrorKind::ConnectionAborted => Disconnect::Aborted,
            _ => Disconnect::Socket,
        }
    }

    /// Its `grpc.disconnect_error` value, as `GOAWAY NO_ERROR` or
    /// `connection reset`.
    pub(crate) fn label(self) -> Cow<'static, str> {
        match self {
            Disconnect::GoAway(code) => Cow::Owned(format!("GOAWAY {}", goaway_name(code))),
            Disconnect::Shutdown => "subchannel shutdown".into(),
            Disconnect::Reset => "connection reset".into(),
            Disconnect::TimedOut => "connection timed out".into(),
            Disconnect::Aborted => "connection aborted".into(),
            Disconnect::Socket => "socket error".into(),
            Disconnect::Unknown => "unknown".into(),
        }
    }
}

/// The name of HTTP/2 error code `code` (RFC 9113, section 7), or the code
/// in hex for one it doesn't define.
fn goaway_name(code: u32) -> Cow<'static, str> {
    const NAMES: [&str; 14] = [
        "NO_ERROR",
        "PROTOCOL_ERROR",
        "INTERNAL_ERROR",
        "FLOW_CONTROL_ERROR",
        "SETTINGS_TIMEOUT",
        "STREAM_CLOSED",
        "FRAME_SIZE_ERROR",
        "REFUSED_STREAM",
        "CANCEL",
        "COMPRESSION_ERROR",
        "CONNECT_ERROR",
        "ENHANCE_YOUR_CALM",
        "INADEQUATE_SECURITY",
        "HTTP_1_1_REQUIRED",
    ];
    match NAMES.get(code as usize) {
        Some(name) => Cow::Borrowed(name),
        None => Cow::Owned(format!("0x{code:x}")),
    }
}

/// The optional labels of a subchannel's metrics (gRFC A94), from its
/// endpoint's attributes; empty when unknown. Endpoints with different
/// labels get different subchannels, as the gRFC asks.
#[derive(Clone, Debug, Default, PartialEq, Eq, Hash)]
pub(crate) struct SubchannelLabels {
    /// `grpc.lb.backend_service`.
    pub(crate) backend_service: Rc<str>,
    /// `grpc.lb.locality`.
    pub(crate) locality: Rc<str>,
}

/// What happened to the subchannel's connections, for its metrics (gRFC
/// A94); the driver takes them with [`Subchannel::take_metrics`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConnMetric {
    /// A dial succeeded: one connection more is open.
    Connected,
    /// A dial failed. A dial given up because the subchannel closed isn't
    /// counted.
    ConnectFailed,
    /// An open connection ended.
    Disconnected(Disconnect),
}

/// What the driver must do.
#[derive(Debug, Clone)]
pub(crate) enum Action {
    /// Dial a new connection.
    Dial { conn: ConnId },
    /// Give up a dial in progress.
    CancelDial { conn: ConnId },
    /// Send a PING on `conn`.
    SendPing { conn: ConnId },
    /// Close `conn`, failing the calls still on it with `status`.
    Close { conn: ConnId, status: Status },
    /// The set of connections that take new calls changed: publish a new
    /// snapshot of them ([`Subchannel::usable`]).
    Publish,
    /// The subchannel's connectivity changed.
    State(SubchannelState),
}

/// Where a call should go, from [`choose`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Choice {
    /// The index of the connection.
    pub(crate) index: usize,
    /// Whether it has a stream to spare. If not, every connection is full:
    /// the call waits there for a stream, and should send
    /// [`Event::StreamWanted`].
    pub(crate) spare: bool,
    /// Whether the subchannel should grow: every connection is full, or in
    /// a group, busy. The call still goes there if it has a stream to spare.
    pub(crate) busy: bool,
}

/// Chooses a connection for a call from the `(open streams, limit)` of each
/// usable one: the first with a stream to spare, or else the least busy.
/// `None` when there is none.
pub(crate) fn choose(loads: impl IntoIterator<Item = (u32, u32)>) -> Option<Choice> {
    let mut least: Option<(usize, u32)> = None;
    for (index, (open, limit)) in loads.into_iter().enumerate() {
        if open < limit {
            return Some(Choice {
                index,
                spare: true,
                busy: false,
            });
        }
        if least.is_none_or(|(_, fewest)| open < fewest) {
            least = Some((index, open));
        }
    }
    least.map(|(index, _)| Choice {
        index,
        spare: false,
        busy: true,
    })
}

/// Chooses a connection of a group for a call from the `(open streams,
/// limit)` of each usable one: the one with the fewest open streams among
/// those with a stream to spare, or else among all. Ties go in turn: `turn`
/// counts the calls so far. `None` when there is none.
pub(crate) fn choose_least(
    loads: impl IntoIterator<Item = (u32, u32)>,
    turn: usize,
) -> Option<Choice> {
    let loads: Vec<(u32, u32)> = loads.into_iter().collect();
    let spare = loads.iter().any(|(open, limit)| open < limit);
    let candidates = || {
        loads
            .iter()
            .enumerate()
            .filter(move |(_, (open, limit))| !spare || open < limit)
    };
    let fewest = candidates().map(|(_, (open, _))| *open).min()?;
    let least = || candidates().filter(move |(_, (open, _))| *open == fewest);
    let (index, (open, limit)) = least().nth(turn % least().count())?;
    Some(Choice {
        index,
        spare,
        busy: *open >= busy_at(*limit),
    })
}

#[derive(Debug)]
struct Conn {
    id: ConnId,
    phase: Phase,
}

#[derive(Debug)]
enum Phase {
    /// Being dialed; gives up at `deadline`, `timeout` after it started.
    Dialing {
        deadline: Instant,
        timeout: Duration,
    },
    Up(Up),
}

#[derive(Debug)]
struct Up {
    streams: u32,
    /// The server's stream limit; `u32::MAX` until it sets one.
    limit: u32,
    /// GOAWAY came: takes no new calls, and closes when its last stream
    /// ends.
    draining: bool,
    ping: Ping,
    /// Keep-alive PINGs sent since a call last sent something.
    pings_without_data: u32,
    /// Since when no stream has been open (when `streams` is 0).
    idle_since: Instant,
    /// The first reason it got for ending.
    disconnect: Option<Disconnect>,
}

impl Up {
    fn set_streams(&mut self, streams: u32, now: Instant) {
        if streams == 0 && self.streams != 0 {
            self.idle_since = now;
        }
        self.streams = streams;
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ping {
    /// No keep-alive.
    Off,
    /// The next PING goes out at this time.
    Due(Instant),
    /// A PING is out; its answer must come by this time.
    Awaiting(Instant),
}

/// The state machine of one subchannel.
#[derive(Debug)]
pub(crate) struct Subchannel {
    config: SubchannelConfig,
    /// The keep-alive interval now: the configured one, doubled for every
    /// "too many pings" GOAWAY.
    keep_alive_interval: Option<Duration>,
    conns: Vec<Conn>,
    next_id: ConnId,
    backoff: Backoff,
    /// After a failed dial with nothing up: the subchannel is in transient
    /// failure until this time, with this status.
    failure: Option<(Instant, Status)>,
    /// After a failed extra dial: no other extra dial before this time.
    scale_after: Option<Instant>,
    state: SubchannelState,
    /// The usable set changed since the last `Publish`.
    changed: bool,
    /// Drained: never dials again.
    drained: bool,
    /// Not yet taken by the driver.
    metrics: Vec<ConnMetric>,
}

impl Subchannel {
    /// An idle subchannel. `seed` drives the backoff jitter.
    pub(crate) fn new(mut config: SubchannelConfig, seed: u64) -> Self {
        config.max_connections = config.max_connections.max(1);
        Subchannel {
            keep_alive_interval: config.keep_alive.map(|k| k.interval),
            backoff: Backoff::new(config.backoff, seed),
            config,
            conns: Vec::new(),
            next_id: 1,
            failure: None,
            scale_after: None,
            state: SubchannelState::Idle,
            changed: false,
            drained: false,
            metrics: Vec::new(),
        }
    }

    /// The connectivity state.
    #[cfg(test)]
    pub(crate) fn state(&self) -> &SubchannelState {
        &self.state
    }

    /// Whether a call that finds every connection full should wait for
    /// another: one is being dialed, or one may be. When not, it waits on
    /// the least busy connection for a stream.
    pub(crate) fn may_grow(&self, now: Instant) -> bool {
        if self.drained {
            return false;
        }
        let dialing = self
            .conns
            .iter()
            .any(|c| matches!(c.phase, Phase::Dialing { .. }));
        dialing
            || (self.conns.len() < self.config.max_connections
                && self.scale_after.is_none_or(|after| now >= after))
    }

    /// The connections that take new calls, oldest first.
    pub(crate) fn usable(&self) -> impl Iterator<Item = ConnId> + '_ {
        self.conns
            .iter()
            .filter(|c| matches!(&c.phase, Phase::Up(up) if !up.draining))
            .map(|c| c.id)
    }

    /// The open streams and the stream limit of an open connection.
    #[cfg(test)]
    pub(crate) fn load(&self, conn: ConnId) -> Option<(u32, u32)> {
        match &self.find(conn)?.phase {
            Phase::Up(up) => Some((up.streams, up.limit)),
            Phase::Dialing { .. } => None,
        }
    }

    /// The keep-alive interval now: doubled for each "too many pings".
    pub(crate) fn keep_alive_interval(&self) -> Option<Duration> {
        self.keep_alive_interval
    }

    /// Moves what happened to its connections since the last call into
    /// `into`, for the subchannel metrics (gRFC A94).
    pub(crate) fn take_metrics(&mut self, into: &mut Vec<ConnMetric>) {
        into.append(&mut self.metrics);
    }

    /// When the driver must send [`Event::Tick`] next, if ever.
    pub(crate) fn poll_timeout(&self) -> Option<Instant> {
        let conns = self.conns.iter().filter_map(|c| match &c.phase {
            Phase::Dialing { deadline, .. } => Some(*deadline),
            Phase::Up(up) => match up.ping {
                Ping::Due(at) | Ping::Awaiting(at) => Some(at),
                Ping::Off => None,
            },
        });
        conns
            .chain(self.failure.as_ref().map(|(until, _)| *until))
            .chain(self.idle_extras().map(|(_, at)| at))
            .min()
    }

    /// The extra connections of a group (or with `idle_extras`) with no
    /// stream open, and when each closes for idling. The oldest usable
    /// connection always stays.
    fn idle_extras(&self) -> impl Iterator<Item = (ConnId, Instant)> + '_ {
        let timeout = self
            .config
            .group
            .map(|g| g.idle_timeout)
            .or(self.config.idle_extras);
        self.conns
            .iter()
            .filter_map(|c| match &c.phase {
                Phase::Up(up) if !up.draining => Some((c.id, up)),
                _ => None,
            })
            .skip(1)
            .filter_map(move |(id, up)| {
                let timeout = timeout?;
                (up.streams == 0).then_some((id, later(up.idle_since, timeout)))
            })
    }

    /// The open streams at which a connection counts as full, for growing.
    fn full_at(&self, limit: u32) -> u32 {
        if self.config.group.is_some() {
            busy_at(limit)
        } else {
            limit
        }
    }

    /// Handles `event` at `now`, pushing what to do onto `out`.
    pub(crate) fn handle(&mut self, event: Event, now: Instant, out: &mut Vec<Action>) {
        match event {
            Event::Connect => self.connect(now, out),
            Event::StreamWanted => self.stream_wanted(now, out),
            Event::DialDone { conn, result } => match result {
                Ok(()) => self.dial_succeeded(conn, now, out),
                Err(status) => {
                    if self.remove_dialing(conn) {
                        self.dial_failed(status, now);
                    }
                }
            },
            Event::StreamLimit { conn, limit } => {
                if let Some(up) = self.up_mut(conn) {
                    up.limit = limit.unwrap_or(u32::MAX);
                }
            }
            #[cfg(test)]
            Event::StreamOpened { conn } => {
                if let Some(up) = self.up_mut(conn) {
                    up.set_streams(up.streams.saturating_add(1), now);
                }
            }
            #[cfg(test)]
            Event::StreamClosed { conn } => {
                if let Some(up) = self.up_mut(conn) {
                    up.set_streams(up.streams.saturating_sub(1), now);
                }
                self.close_if_drained(conn, out);
            }
            Event::Load { conn, streams } => {
                if let Some(up) = self.up_mut(conn) {
                    up.set_streams(streams, now);
                }
                self.close_if_drained(conn, out);
            }
            Event::Activity { conn, at } => {
                let interval = self.keep_alive_interval;
                if let (Some(up), Some(interval)) = (self.up_mut(conn), interval)
                    && let Ping::Due(due) = up.ping
                {
                    up.ping = Ping::Due(due.max(later(at, interval)));
                }
            }
            Event::DataSent { conn } => {
                if let Some(up) = self.up_mut(conn) {
                    up.pings_without_data = 0;
                }
            }
            Event::PingAcked { conn } => {
                let interval = self.keep_alive_interval;
                if let (Some(up), Some(interval)) = (self.up_mut(conn), interval)
                    && let Ping::Awaiting(_) = up.ping
                {
                    up.ping = Ping::Due(later(now, interval));
                }
            }
            Event::GoAway {
                conn,
                too_many_pings,
            } => self.go_away(conn, too_many_pings, out),
            Event::Closed { conn, status } => {
                if self.remove_dialing(conn) {
                    self.dial_failed(status, now);
                } else {
                    // A connection that was up ends: back to idle, with no
                    // backoff, as gRPC does.
                    self.remove(conn);
                }
            }
            Event::Reason { conn, reason } => {
                if let Some(up) = self.up_mut(conn) {
                    up.disconnect.get_or_insert(reason);
                }
            }
            Event::CloseAll { status } => self.close_all(status, out),
            Event::Drain => self.drain(out),
            Event::Tick => self.tick(now, out),
        }
        self.settle(now, out);
    }

    /// Closes `conn` if it is draining and its last stream has ended.
    fn close_if_drained(&mut self, conn: ConnId, out: &mut Vec<Action>) {
        if self
            .up_mut(conn)
            .is_some_and(|up| up.draining && up.streams == 0)
        {
            self.remove(conn);
            out.push(Action::Close {
                conn,
                status: drained_status(),
            });
        }
    }

    fn connect(&mut self, now: Instant, out: &mut Vec<Action>) {
        if !self.live() && !self.in_backoff(now) {
            self.dial(now, out);
        }
    }

    /// A connection is up and takes calls, or one is being dialed. A
    /// draining connection doesn't count: it only finishes its calls.
    fn live(&self) -> bool {
        self.conns.iter().any(|c| match &c.phase {
            Phase::Dialing { .. } => true,
            Phase::Up(up) => !up.draining,
        })
    }

    fn stream_wanted(&mut self, now: Instant, out: &mut Vec<Action>) {
        if self.conns.is_empty() {
            return self.connect(now, out);
        }
        let mut usable = 0;
        for conn in &self.conns {
            match &conn.phase {
                // One dial at a time.
                Phase::Dialing { .. } => return,
                Phase::Up(up) if !up.draining => {
                    if up.streams < self.full_at(up.limit) {
                        return;
                    }
                    usable += 1;
                }
                Phase::Up(_) => {}
            }
        }
        let open = self.conns.len();
        let waited = self.scale_after.is_none_or(|after| now >= after);
        if usable > 0 && open < self.config.max_connections && waited {
            self.dial(now, out);
        } else if usable == 0 && !self.in_backoff(now) {
            // Only draining connections are left.
            self.dial(now, out);
        }
    }

    fn dial(&mut self, now: Instant, out: &mut Vec<Action>) {
        if self.drained {
            return;
        }
        let conn = self.next_id;
        self.next_id += 1;
        let timeout = self.dial_timeout();
        self.conns.push(Conn {
            id: conn,
            phase: Phase::Dialing {
                deadline: later(now, timeout),
                timeout,
            },
        });
        out.push(Action::Dial { conn });
    }

    /// How long the next dial may take: the connect timeout set, else as
    /// gRPC's connection backoff, the longer of [`MIN_CONNECT_TIMEOUT`] and
    /// the wait a failure of this dial would back off for.
    fn dial_timeout(&self) -> Duration {
        self.config
            .connect_timeout
            .unwrap_or_else(|| MIN_CONNECT_TIMEOUT.max(self.backoff.peek_delay()))
    }

    fn dial_succeeded(&mut self, conn: ConnId, now: Instant, out: &mut Vec<Action>) {
        let ping = match self.keep_alive_interval {
            Some(interval) => Ping::Due(later(now, interval)),
            None => Ping::Off,
        };
        let Some(c) = self.conns.iter_mut().find(|c| c.id == conn) else {
            // Dialed after it was given up (closed, or timed out).
            out.push(Action::Close {
                conn,
                status: Status::cancelled("the subchannel was closed"),
            });
            return;
        };
        if !matches!(c.phase, Phase::Dialing { .. }) {
            return;
        }
        c.phase = Phase::Up(Up {
            streams: 0,
            limit: u32::MAX,
            draining: false,
            ping,
            pings_without_data: 0,
            idle_since: now,
            disconnect: None,
        });
        self.backoff.reset();
        self.failure = None;
        self.scale_after = None;
        self.changed = true;
        self.metrics.push(ConnMetric::Connected);
    }

    fn dial_failed(&mut self, status: Status, now: Instant) {
        self.metrics.push(ConnMetric::ConnectFailed);
        let delay = self.backoff.next_delay();
        if self.usable().next().is_some() {
            // An extra connection: keep using the ones that are up, and
            // wait before trying another.
            self.scale_after = Some(later(now, delay));
        } else if !self.live() {
            // Nothing takes calls (draining connections only finish
            // theirs): the subchannel is in transient failure.
            self.failure = Some((later(now, delay), status));
        }
    }

    fn go_away(&mut self, conn: ConnId, too_many_pings: bool, out: &mut Vec<Action>) {
        if too_many_pings && let Some(interval) = &mut self.keep_alive_interval {
            *interval = interval.saturating_mul(2);
        }
        let Some(up) = self.up_mut(conn) else { return };
        if up.draining {
            return;
        }
        up.draining = true;
        up.ping = Ping::Off;
        let idle = up.streams == 0;
        self.changed = true;
        if idle {
            self.remove(conn);
            out.push(Action::Close {
                conn,
                status: drained_status(),
            });
        }
    }

    fn close_all(&mut self, status: Status, out: &mut Vec<Action>) {
        for conn in self.conns.drain(..) {
            match conn.phase {
                Phase::Dialing { .. } => out.push(Action::CancelDial { conn: conn.id }),
                Phase::Up(up) => {
                    if !up.draining {
                        self.changed = true;
                    }
                    let reason = up.disconnect.unwrap_or(Disconnect::Shutdown);
                    self.metrics.push(ConnMetric::Disconnected(reason));
                    out.push(Action::Close {
                        conn: conn.id,
                        status: status.clone(),
                    });
                }
            }
        }
        self.failure = None;
        self.scale_after = None;
        self.backoff.reset();
    }

    fn drain(&mut self, out: &mut Vec<Action>) {
        self.drained = true;
        self.failure = None;
        let mut changed = false;
        self.conns.retain_mut(|conn| match &mut conn.phase {
            Phase::Dialing { .. } => {
                out.push(Action::CancelDial { conn: conn.id });
                false
            }
            Phase::Up(up) => {
                if !up.draining {
                    up.draining = true;
                    up.ping = Ping::Off;
                    changed = true;
                }
                let reason = *up.disconnect.get_or_insert(Disconnect::Shutdown);
                if up.streams > 0 {
                    return true;
                }
                self.metrics.push(ConnMetric::Disconnected(reason));
                out.push(Action::Close {
                    conn: conn.id,
                    status: drained_status(),
                });
                false
            }
        });
        self.changed |= changed;
    }

    fn tick(&mut self, now: Instant, out: &mut Vec<Action>) {
        let mut i = 0;
        while i < self.conns.len() {
            let conn = &mut self.conns[i];
            let id = conn.id;
            match &mut conn.phase {
                Phase::Dialing { deadline, timeout } if *deadline <= now => {
                    let timeout = *timeout;
                    self.conns.remove(i);
                    out.push(Action::CancelDial { conn: id });
                    let status = Status::unavailable(format!(
                        "timed out connecting to {} after {} ms",
                        self.config.target,
                        timeout.as_millis()
                    ));
                    self.dial_failed(status, now);
                    continue;
                }
                Phase::Up(up) => match up.ping {
                    Ping::Due(at) if at <= now => {
                        let keep_alive = self.config.keep_alive;
                        let wanted = up.streams > 0 || keep_alive.is_some_and(|k| k.while_idle);
                        let max = keep_alive.map_or(0, |k| k.max_pings_without_data);
                        if wanted && (max == 0 || up.pings_without_data < max) {
                            let wait = keep_alive.map_or(Duration::ZERO, |k| k.timeout);
                            up.ping = Ping::Awaiting(later(now, wait));
                            up.pings_without_data += 1;
                            out.push(Action::SendPing { conn: id });
                        } else {
                            // Nothing to keep alive, or too many PINGs
                            // without data (C++'s limit): look again an
                            // interval later. (A driver can't cheaply see
                            // each stream open or write, so there is no
                            // waking on one.)
                            let interval = self.keep_alive_interval.unwrap_or_default();
                            up.ping = Ping::Due(later(now, interval));
                        }
                    }
                    Ping::Awaiting(at) if at <= now => {
                        if !up.draining {
                            self.changed = true;
                        }
                        let reason = up.disconnect.unwrap_or(Disconnect::TimedOut);
                        self.metrics.push(ConnMetric::Disconnected(reason));
                        self.conns.remove(i);
                        let wait = self.config.keep_alive.map_or(Duration::ZERO, |k| k.timeout);
                        out.push(Action::Close {
                            conn: id,
                            status: keep_alive_failed(wait),
                        });
                        continue;
                    }
                    _ => {}
                },
                Phase::Dialing { .. } => {}
            }
            i += 1;
        }
        let idle: Vec<ConnId> = self
            .idle_extras()
            .filter(|(_, at)| *at <= now)
            .map(|(conn, _)| conn)
            .collect();
        for conn in idle {
            self.remove(conn);
            out.push(Action::Close {
                conn,
                status: Status::unavailable("the connection was idle"),
            });
        }
    }

    /// Emits `Publish` and `State` for what changed.
    fn settle(&mut self, now: Instant, out: &mut Vec<Action>) {
        if self
            .failure
            .as_ref()
            .is_some_and(|(until, _)| *until <= now)
        {
            self.failure = None;
        }
        if std::mem::take(&mut self.changed) {
            out.push(Action::Publish);
        }
        let state = if self.usable().next().is_some() {
            SubchannelState::Ready
        } else if self
            .conns
            .iter()
            .any(|c| matches!(c.phase, Phase::Dialing { .. }))
        {
            SubchannelState::Connecting
        } else if let Some((_, status)) = &self.failure {
            SubchannelState::TransientFailure(status.clone())
        } else {
            SubchannelState::Idle
        };
        if std::mem::discriminant(&state) != std::mem::discriminant(&self.state) {
            self.state = state.clone();
            out.push(Action::State(state));
        }
    }

    fn in_backoff(&self, now: Instant) -> bool {
        self.failure.as_ref().is_some_and(|(until, _)| now < *until)
    }

    #[cfg(test)]
    fn find(&self, conn: ConnId) -> Option<&Conn> {
        self.conns.iter().find(|c| c.id == conn)
    }

    fn up_mut(&mut self, conn: ConnId) -> Option<&mut Up> {
        match &mut self.conns.iter_mut().find(|c| c.id == conn)?.phase {
            Phase::Up(up) => Some(up),
            Phase::Dialing { .. } => None,
        }
    }

    /// Removes `conn` if it is being dialed.
    fn remove_dialing(&mut self, conn: ConnId) -> bool {
        match self.conns.iter().position(|c| c.id == conn) {
            Some(i) if matches!(self.conns[i].phase, Phase::Dialing { .. }) => {
                self.conns.remove(i);
                true
            }
            _ => false,
        }
    }

    /// Removes an open `conn`, counting its disconnection with the first
    /// reason it got (`unknown` without one).
    fn remove(&mut self, conn: ConnId) -> bool {
        let Some(i) = self.conns.iter().position(|c| c.id == conn) else {
            return false;
        };
        if let Phase::Up(up) = &self.conns[i].phase {
            if !up.draining {
                self.changed = true;
            }
            let reason = up.disconnect.unwrap_or(Disconnect::Unknown);
            self.metrics.push(ConnMetric::Disconnected(reason));
        }
        self.conns.remove(i);
        true
    }
}

/// The status a drained connection closes with; no call is left to see it.
fn drained_status() -> Status {
    Status::unavailable("the connection drained")
}

/// The status of calls on a connection keep-alive closed.
pub(crate) fn keep_alive_failed(timeout: Duration) -> Status {
    Status::unavailable(format!(
        "keepalive ping not acknowledged within {} ms",
        timeout.as_millis()
    ))
}

#[cfg(test)]
mod tests;
