//! The state of one server connection, without any I/O.
//!
//! The driver tells [`ConnState`] what happened (an event) and when (`now`),
//! and carries out the [`Action`]s it answers with. Between events it sleeps
//! until [`ConnState::poll_timeout`] at the latest, then reports
//! [`Event::Timer`].
//!
//! The life of a connection:
//!
//! 1. **Handshaking**: the client has until the handshake timeout to start
//!    HTTP/2.
//! 2. **Serving**: calls come and go. Keep-alive pings a quiet client, and
//!    `max_connection_idle` and `max_connection_age` end this phase.
//! 3. **Draining**: GOAWAY was sent (HTTP/2 stops taking new streams after
//!    it); the calls in flight finish. When the connection was too old, the
//!    age grace limits how long they get. The client has
//!    [`GOAWAY_ACK_WAIT`] to acknowledge the GOAWAY; past it, the
//!    connection closes as soon as it has no streams, whether the client
//!    answers or not.
//! 4. **Closed**: nothing more happens; the driver drops the connection.

use crate::util::later;
use std::time::{Duration, Instant};

/// When keep-alive pings a quiet client, and how long the answer may take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct KeepAlive {
    /// Ping once nothing was read for this long.
    pub(crate) interval: Duration,
    /// Close once nothing was read for this long after a ping.
    pub(crate) timeout: Duration,
}

/// How often a client may ping before the server sends GOAWAY
/// ENHANCE_YOUR_CALM ("too_many_pings"), as gRFC A8 enforces it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PingPolicy {
    /// The least time between two pings.
    pub(crate) min_time: Duration,
    /// Whether pings are allowed (every `min_time`) with no call open.
    /// When not, a ping with no call open may come once every
    /// [`IDLE_MIN_TIME`].
    pub(crate) permit_without_stream: bool,
}

/// The least time between pings with no call open, when pings without
/// calls aren't permitted (as grpc-go and gRPC C++).
pub(crate) const IDLE_MIN_TIME: Duration = Duration::from_secs(2 * 60 * 60);

/// Pings too soon allowed before GOAWAY: the next one sends it (as grpc-go
/// and gRPC C++).
const MAX_PING_STRIKES: u32 = 2;

/// How long a connection sent GOAWAY for too many pings has to close.
const CALM_GRACE: Duration = Duration::from_secs(1);

/// How long a graceful GOAWAY waits for the client to acknowledge it (the
/// PING that follows it), after which no new stream can still be on its
/// way. Past it the server stops waiting: once the connection has no
/// streams, it sends the final GOAWAY and closes. It also bounds sending
/// that final GOAWAY to a client that doesn't read.
pub(crate) const GOAWAY_ACK_WAIT: Duration = Duration::from_secs(1);

/// The limits one connection runs under.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Limits {
    pub(crate) handshake_timeout: Duration,
    pub(crate) keepalive: Option<KeepAlive>,
    /// Drain after this long without open calls.
    pub(crate) max_idle: Option<Duration>,
    /// Drain once the connection is this old. The driver applies any jitter
    /// before handing it over.
    pub(crate) max_age: Option<Duration>,
    /// After draining for age, close once this has passed.
    pub(crate) age_grace: Option<Duration>,
    /// How often the client may ping; `None` lets it ping at will.
    pub(crate) ping_policy: Option<PingPolicy>,
}

/// Something that happened on the connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Event {
    /// HTTP/2 is up: serving starts.
    Handshaken,
    /// A call started on the connection.
    CallOpened,
    /// A call that started on the connection ended.
    CallEnded,
    /// Bytes were read from the client at this time (it may be earlier than
    /// `now`: the driver learns of reads late).
    Read(Instant),
    /// The client answered our keep-alive ping.
    PongReceived,
    /// HTTP/2 would not send our ping: keep-alive stops.
    PingRefused,
    /// The client sent a PING. `calls_open` says whether any call was open
    /// on the connection.
    PingReceived { calls_open: bool },
    /// The server sent HEADERS or DATA: the client's pings start afresh.
    ResponseSent,
    /// The server is shutting down. With a limit, the connection closes
    /// once that has passed, whatever its calls are doing: past the
    /// shutdown's grace, they are cancelled, and this bounds their resets.
    ShutdownRequested(Option<Duration>),
    /// The connection must drain (its configuration was replaced), its
    /// calls getting at most this long when limited.
    DrainRequested(Option<Duration>),
    /// The driver sent the final GOAWAY, the connection having no streams
    /// left: it closes once that is out.
    FinalGoAwaySent,
    /// The deadline from [`ConnState::poll_timeout`] may have passed.
    Timer,
    /// The connection ended on its own (the client closed it, it failed, or
    /// HTTP/2 finished draining).
    Ended,
}

/// What the driver has to do.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Action {
    /// Send a keep-alive PING.
    SendPing,
    /// Start the graceful close: GOAWAY, then wait for the calls in flight.
    GoAway(DrainReason),
    /// The client pings too often: GOAWAY ENHANCE_YOUR_CALM
    /// ("too_many_pings"), and close.
    TooManyPings,
    /// The client hasn't acknowledged the GOAWAY in time: once the
    /// connection has no streams, send the final GOAWAY and close.
    CloseWhenIdle,
    /// Close the connection now.
    Close(CloseReason),
}

/// Why a connection started draining.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DrainReason {
    Shutdown,
    Idle,
    Age,
    Requested,
    TooManyPings,
}

/// Why a connection was closed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub(crate) enum CloseReason {
    #[error("no HTTP/2 handshake in time")]
    HandshakeTimeout,
    #[error("server shut down before the handshake")]
    ShutdownBeforeHandshake,
    #[error("keepalive ping not acknowledged")]
    KeepAliveTimeout,
    #[error("max connection age grace passed")]
    AgeGraceExpired,
    #[error("drain grace passed")]
    DrainGraceExpired,
    #[error("drained before the handshake")]
    DrainedBeforeHandshake,
    #[error("the client pinged too often")]
    TooManyPings,
    #[error("the final GOAWAY could not be sent in time")]
    GoAwayNotSent,
    #[error("the shutdown's grace passed")]
    ShutdownGraceExpired,
}

/// Where the connection is in its life.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Phase {
    Handshaking,
    Serving,
    Draining,
    Closed,
}

/// The keep-alive state while serving.
#[derive(Debug, Clone, Copy)]
struct Pinger {
    config: KeepAlive,
    /// The last time anything was read.
    last_read: Instant,
    /// When our unanswered ping went out.
    ping_sent: Option<Instant>,
}

impl Pinger {
    fn deadline(&self) -> Instant {
        match self.ping_sent {
            None => later(self.last_read, self.config.interval),
            // A busy client may be slow to answer; anything read counts.
            Some(sent) => later(self.last_read.max(sent), self.config.timeout),
        }
    }
}

/// One server connection's control state.
#[derive(Debug)]
pub(crate) struct ConnState {
    limits: Limits,
    phase: Phase,
    handshake_deadline: Instant,
    pinger: Option<Pinger>,
    open_calls: usize,
    /// When the open-call count last dropped to zero (or serving started).
    idle_since: Instant,
    /// Whether idleness may still drain the connection.
    idle_armed: bool,
    /// When the connection becomes too old; `None` once that has happened.
    age_deadline: Option<Instant>,
    /// When the age grace ends, once it has started.
    grace_deadline: Option<Instant>,
    /// When a requested drain's grace ends.
    drain_deadline: Option<Instant>,
    drain_reason: Option<DrainReason>,
    /// When the client last pinged, since the server last sent HEADERS or
    /// DATA.
    last_ping: Option<Instant>,
    /// Pings that came too soon, since the server last sent HEADERS or
    /// DATA.
    ping_strikes: u32,
    /// After GOAWAY for too many pings, when to close regardless.
    calm_deadline: Option<Instant>,
    /// After a graceful GOAWAY, when to stop waiting for the client's
    /// acknowledgement.
    goaway_ack_deadline: Option<Instant>,
    /// After the final GOAWAY, when to close if it isn't out yet.
    final_deadline: Option<Instant>,
    /// When a shutdown with a grace closes the connection regardless.
    shutdown_deadline: Option<Instant>,
}

impl ConnState {
    /// A connection accepted at `now`, waiting for its handshake.
    pub(crate) fn new(limits: Limits, now: Instant) -> Self {
        ConnState {
            limits,
            phase: Phase::Handshaking,
            handshake_deadline: later(now, limits.handshake_timeout),
            pinger: None,
            open_calls: 0,
            idle_since: now,
            idle_armed: false,
            age_deadline: None,
            grace_deadline: None,
            drain_deadline: None,
            drain_reason: None,
            last_ping: None,
            ping_strikes: 0,
            calm_deadline: None,
            goaway_ack_deadline: None,
            final_deadline: None,
            shutdown_deadline: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn phase(&self) -> Phase {
        self.phase
    }

    #[cfg(test)]
    pub(crate) fn open_calls(&self) -> usize {
        self.open_calls
    }

    /// Whether a keep-alive ping is waiting for its answer.
    pub(crate) fn ping_outstanding(&self) -> bool {
        self.pinger.is_some_and(|p| p.ping_sent.is_some())
    }

    /// Why the connection is draining, if it is (or was, before it closed).
    #[cfg(test)]
    pub(crate) fn drain_reason(&self) -> Option<DrainReason> {
        self.drain_reason
    }

    /// Feeds one event in, pushing what to do onto `out`.
    pub(crate) fn handle(&mut self, event: Event, now: Instant, out: &mut Vec<Action>) {
        if self.phase == Phase::Closed {
            return;
        }
        match event {
            Event::Handshaken => self.start_serving(now),
            Event::CallOpened => self.open_calls += 1,
            Event::CallEnded => {
                debug_assert!(self.open_calls > 0, "a call ended that never opened");
                self.open_calls = self.open_calls.saturating_sub(1);
                if self.open_calls == 0 {
                    self.idle_since = now;
                }
            }
            Event::Read(at) => {
                if let Some(pinger) = &mut self.pinger {
                    pinger.last_read = pinger.last_read.max(at);
                }
            }
            Event::PongReceived => {
                if let Some(pinger) = &mut self.pinger {
                    pinger.ping_sent = None;
                    // The pong itself was read.
                    pinger.last_read = pinger.last_read.max(now);
                }
            }
            Event::PingRefused => self.pinger = None,
            Event::PingReceived { calls_open } => {
                if self.ping_too_soon(calls_open, now) {
                    return self.too_many_pings(now, out);
                }
            }
            Event::ResponseSent => {
                self.last_ping = None;
                self.ping_strikes = 0;
            }
            Event::ShutdownRequested(limit) => match self.phase {
                Phase::Handshaking => {
                    return self.close(CloseReason::ShutdownBeforeHandshake, out);
                }
                Phase::Serving | Phase::Draining => {
                    if let Some(limit) = limit {
                        let end = now + limit;
                        self.shutdown_deadline =
                            Some(self.shutdown_deadline.map_or(end, |d| d.min(end)));
                    }
                    self.drain(DrainReason::Shutdown, now, out);
                }
                Phase::Closed => {} // coverage: unreachable (`handle` returns early once the connection is closed)
            },
            Event::DrainRequested(grace) => match self.phase {
                Phase::Handshaking => {
                    return self.close(CloseReason::DrainedBeforeHandshake, out);
                }
                Phase::Serving | Phase::Draining => {
                    if let Some(grace) = grace {
                        let end = later(now, grace);
                        self.drain_deadline = Some(self.drain_deadline.map_or(end, |d| d.min(end)));
                    }
                    self.drain(DrainReason::Requested, now, out);
                }
                Phase::Closed => {} // coverage: unreachable (`handle` returns early once the connection is closed)
            },
            Event::FinalGoAwaySent => {
                if self.phase == Phase::Draining && self.final_deadline.is_none() {
                    self.final_deadline = Some(now + GOAWAY_ACK_WAIT);
                }
            }
            Event::Timer => {}
            Event::Ended => {
                self.phase = Phase::Closed;
                return;
            }
        }
        self.expire(now, out);
    }

    /// The earliest time something is due, if anything is.
    pub(crate) fn poll_timeout(&self) -> Option<Instant> {
        match self.phase {
            Phase::Closed => None,
            Phase::Handshaking => Some(self.handshake_deadline),
            Phase::Serving | Phase::Draining => [
                self.pinger.as_ref().map(Pinger::deadline),
                self.idle_deadline(),
                self.age_deadline,
                self.grace_deadline,
                self.drain_deadline,
                self.calm_deadline,
                self.goaway_ack_deadline,
                self.final_deadline,
                self.shutdown_deadline,
            ]
            .into_iter()
            .flatten()
            .min(),
        }
    }

    fn idle_deadline(&self) -> Option<Instant> {
        let idle = self.limits.max_idle?;
        (self.idle_armed && self.open_calls == 0).then(|| later(self.idle_since, idle))
    }

    fn start_serving(&mut self, now: Instant) {
        if self.phase != Phase::Handshaking {
            return;
        }
        self.phase = Phase::Serving;
        self.pinger = self.limits.keepalive.map(|config| Pinger {
            config,
            last_read: now,
            ping_sent: None,
        });
        self.idle_since = now;
        self.idle_armed = self.limits.max_idle.is_some();
        self.age_deadline = self.limits.max_age.map(|age| later(now, age));
    }

    /// Acts on every deadline that has passed by `now`.
    fn expire(&mut self, now: Instant, out: &mut Vec<Action>) {
        if self.phase == Phase::Handshaking {
            if now >= self.handshake_deadline {
                self.close(CloseReason::HandshakeTimeout, out);
            }
            return;
        }
        if let Some(pinger) = &mut self.pinger
            && now >= pinger.deadline()
        {
            if pinger.ping_sent.is_some() {
                return self.close(CloseReason::KeepAliveTimeout, out);
            }
            pinger.ping_sent = Some(now);
            out.push(Action::SendPing);
        }
        if let Some(end) = self.drain_deadline
            && now >= end
        {
            return self.close(CloseReason::DrainGraceExpired, out);
        }
        if let Some(end) = self.shutdown_deadline
            && now >= end
        {
            return self.close(CloseReason::ShutdownGraceExpired, out);
        }
        if let Some(end) = self.final_deadline
            && now >= end
        {
            return self.close(CloseReason::GoAwayNotSent, out);
        }
        if let Some(ack) = self.goaway_ack_deadline
            && now >= ack
        {
            self.goaway_ack_deadline = None;
            out.push(Action::CloseWhenIdle);
        }
        if let Some(calm) = self.calm_deadline
            && now >= calm
        {
            return self.close(CloseReason::TooManyPings, out);
        }
        if let Some(grace) = self.grace_deadline
            && now >= grace
        {
            return self.close(CloseReason::AgeGraceExpired, out);
        }
        if let Some(age) = self.age_deadline
            && now >= age
        {
            self.age_deadline = None;
            // The grace runs even when something else started the drain.
            self.grace_deadline = self.limits.age_grace.map(|grace| later(now, grace));
            self.drain(DrainReason::Age, now, out);
        }
        if let Some(idle) = self.idle_deadline()
            && now >= idle
        {
            self.drain(DrainReason::Idle, now, out);
        }
    }

    /// Notes a ping from the client at `now`; whether it makes too many.
    fn ping_too_soon(&mut self, calls_open: bool, now: Instant) -> bool {
        let Some(policy) = self.limits.ping_policy else {
            return false;
        };
        if !matches!(self.phase, Phase::Serving | Phase::Draining) || self.calm_deadline.is_some() {
            return false;
        }
        let least = if calls_open || policy.permit_without_stream {
            policy.min_time
        } else {
            IDLE_MIN_TIME
        };
        if let Some(last) = self.last_ping
            && now.saturating_duration_since(last) < least
        {
            self.ping_strikes += 1;
        }
        self.last_ping = Some(now);
        self.ping_strikes > MAX_PING_STRIKES
    }

    /// Sends GOAWAY ENHANCE_YOUR_CALM, and closes soon after.
    fn too_many_pings(&mut self, now: Instant, out: &mut Vec<Action>) {
        self.idle_armed = false;
        self.phase = Phase::Draining;
        self.drain_reason = Some(DrainReason::TooManyPings);
        self.calm_deadline = Some(now + CALM_GRACE);
        out.push(Action::TooManyPings);
    }

    fn drain(&mut self, reason: DrainReason, now: Instant, out: &mut Vec<Action>) {
        self.idle_armed = false;
        if self.phase != Phase::Serving {
            return;
        }
        self.phase = Phase::Draining;
        self.drain_reason = Some(reason);
        self.goaway_ack_deadline = Some(now + GOAWAY_ACK_WAIT);
        out.push(Action::GoAway(reason));
    }

    fn close(&mut self, reason: CloseReason, out: &mut Vec<Action>) {
        self.phase = Phase::Closed;
        out.push(Action::Close(reason));
    }
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod closed_tests;
