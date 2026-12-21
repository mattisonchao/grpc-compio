//! The driver of a subchannel: a task that runs its state machine
//! (`owner::subchannel`), dials, watches its connections, and publishes the
//! ones calls may use.

use std::cell::Cell;
use std::future::{Future, poll_fn};
use std::net::SocketAddr;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use super::balance::{SubchannelId, SubchannelState};
use super::dial::{Dialed, Handshakes, dial};
use super::endpoint::Endpoint;
use super::health_check::{self, HealthCheck};
use super::owner::channel::Watch;
use super::owner::queue::Queue;
use super::owner::subchannel::{
    Action, ConnId, ConnMetric, Disconnect, Event, KeepAliveConfig, Subchannel, SubchannelConfig,
    SubchannelLabels, choose,
};
use super::transport::ClientTransport;
use crate::ConnectivityState;
use crate::channelz::{ChannelNode, Severity, SocketCounters, SocketNode};
use crate::metrics::{
    CLIENT_TLS_HANDSHAKES, MetricsScope, SUBCHANNEL_CONNECTION_ATTEMPTS_FAILED,
    SUBCHANNEL_CONNECTION_ATTEMPTS_SUCCEEDED, SUBCHANNEL_DISCONNECTIONS,
    SUBCHANNEL_OPEN_CONNECTIONS,
};
use crate::{Status, rt};

/// What others ask a subchannel to do.
pub(crate) enum Command {
    Connect,
    /// Give up the dial in progress, if any: the policy no longer needs
    /// this subchannel to connect (#157).
    StopConnecting,
    /// A call found every connection at its stream limit.
    StreamWanted,
    /// Close every connection now, failing their calls with this status.
    CloseAll(Status),
    /// The channel dropped this subchannel: finish the calls on it, then
    /// stop.
    Drain,
    /// The endpoint's addresses in a new order, for later dials.
    Reorder(Rc<[SocketAddr]>),
}

/// What a subchannel tells its channel.
pub(crate) enum Report {
    State(SubchannelId, SubchannelState),
    /// The connections calls may use changed.
    Conns(SubchannelId),
}

/// The connections of a subchannel, as calls see them.
pub(crate) struct Conns {
    pub(crate) open: Box<[Rc<dyn ClientTransport>]>,
    /// The channelz counters of each of `open`, when reporting.
    pub(crate) sockets: Box<[Option<Rc<SocketCounters>>]>,
    /// Another connection is being dialed, or may be: a call that finds
    /// every one full waits for it rather than for a stream.
    pub(crate) growing: bool,
}

/// Where a new call goes on a subchannel.
pub(crate) enum PickConn {
    Go(Rc<dyn ClientTransport>, Option<Rc<SocketCounters>>),
    /// Every connection is full and another is coming: wait for the
    /// subchannel's next connections.
    Wait(u64),
    /// No connection is up.
    None(u64),
}

/// Where a subchannel records its metrics (gRFC A94): the channel's scope,
/// and the optional labels its endpoint brings.
#[derive(Clone, Debug, Default)]
pub(crate) struct SubchannelMetrics {
    pub(crate) scope: MetricsScope,
    pub(crate) labels: SubchannelLabels,
    /// The `grpc.security_level` of its connections: `none`,
    /// `integrity_only` or `privacy_and_integrity`.
    pub(crate) security_level: &'static str,
}

impl SubchannelMetrics {
    /// Counts a TLS handshake of one of its connections (gRFC A118).
    fn handshake(&self, result: &str, resumed: &str) {
        let labels = &self.labels;
        let optional = [resumed, &*labels.locality, &*labels.backend_service];
        self.scope
            .add_counter(&CLIENT_TLS_HANDSHAKES, 1, &[result], &optional);
    }

    /// Adds `by` to its open connections.
    fn open(&self, by: i64) {
        let labels = &self.labels;
        let optional = [
            self.security_level,
            &*labels.backend_service,
            &*labels.locality,
        ];
        self.scope
            .add_up_down_counter(&SUBCHANNEL_OPEN_CONNECTIONS, by, &[], &optional);
    }

    fn record(&self, metric: ConnMetric) {
        if !self.scope.is_enabled() {
            return;
        }
        let labels = &self.labels;
        let optional = [&*labels.backend_service, &*labels.locality];
        match metric {
            ConnMetric::Connected => {
                self.scope.add_counter(
                    &SUBCHANNEL_CONNECTION_ATTEMPTS_SUCCEEDED,
                    1,
                    &[],
                    &optional,
                );
                self.open(1);
            }
            ConnMetric::ConnectFailed => {
                self.scope
                    .add_counter(&SUBCHANNEL_CONNECTION_ATTEMPTS_FAILED, 1, &[], &optional);
            }
            ConnMetric::Disconnected(reason) => {
                let reason = reason.label();
                self.scope.add_counter(
                    &SUBCHANNEL_DISCONNECTIONS,
                    1,
                    &[],
                    &[optional[0], optional[1], &reason],
                );
                self.open(-1);
            }
        }
    }
}

/// The `grpc.security_level` label of `level` (gRFC A94).
pub(crate) fn security_label(level: crate::credentials::SecurityLevel) -> &'static str {
    use crate::credentials::SecurityLevel;
    match level {
        SecurityLevel::NoSecurity => "none",
        SecurityLevel::IntegrityOnly => "integrity_only",
        SecurityLevel::PrivacyAndIntegrity => "privacy_and_integrity",
    }
}

/// A subchannel as the channel and calls see it: where it connects, its
/// published connections, and its command queue.
pub(crate) struct SubchannelHandle {
    pub(crate) endpoint: Endpoint,
    /// The addresses a resolver found when the subchannel was made (later
    /// updates may reorder them, [`Command::Reorder`]); empty to dial the
    /// endpoint's own host.
    pub(crate) addresses: Rc<[SocketAddr]>,
    pub(crate) conns: Watch<Conns>,
    pub(crate) commands: Queue<Command>,
    /// The subchannel in channelz, when the channel reports to it.
    pub(crate) channelz: Option<ChannelNode>,
    /// The channel's keep-alive interval after a server's "too many
    /// pings": at least what new connections use.
    pub(crate) keep_alive: Rc<Cell<Option<Duration>>>,
    /// Where it records its metrics.
    pub(crate) metrics: SubchannelMetrics,
}

impl SubchannelHandle {
    pub(crate) fn new(
        endpoint: Endpoint,
        addresses: Rc<[SocketAddr]>,
        channelz: Option<ChannelNode>,
        keep_alive: Rc<Cell<Option<Duration>>>,
        metrics: SubchannelMetrics,
    ) -> Rc<Self> {
        Rc::new(SubchannelHandle {
            endpoint,
            addresses,
            channelz,
            keep_alive,
            metrics,
            conns: Watch::new(Conns {
                open: Box::new([]),
                sockets: Box::new([]),
                growing: false,
            }),
            commands: Queue::default(),
        })
    }

    /// A connection for a new call: the first with a stream to spare (in a
    /// connection group, the least loaded, asking for another connection
    /// when it is busy). When every one is full, the call waits for another
    /// connection if one may come, and otherwise goes on the least busy.
    pub(crate) fn pick(&self) -> PickConn {
        let (conns, version) = self.conns.current();
        // A connection that takes no new calls (GOAWAY, or making way for
        // HTTP/3) is never picked, even before the driver has seen it: with
        // no other, the call waits for the next connection.
        if conns.open.iter().all(|conn| conn.is_ended()) {
            return PickConn::None(version);
        }
        let loads = conns.open.iter().map(|conn| {
            let open = u32::try_from(conn.load()).unwrap_or(u32::MAX);
            let limit = if conn.is_ended() {
                0 // coverage: unreachable (race: the chosen connection ends in the same turn)
            } else {
                conn.stream_limit().unwrap_or(u32::MAX)
            };
            (open, limit)
        });
        let Some(choice) = choose(loads) else {
            return PickConn::None(version); // coverage: unreachable (race: the chosen connection ends in the same turn)
        };
        if choice.busy && conns.growing {
            self.commands.push(Command::StreamWanted);
            if !choice.spare {
                return PickConn::Wait(version);
            } // coverage: unreachable (race: the chosen connection ends in the same turn)
        }
        PickConn::Go(
            conns.open[choice.index].clone(),
            conns.sockets.get(choice.index).cloned().flatten(),
        )
    }
}

/// The subchannel's settings, from its endpoint.
/// The subchannel's settings, from its endpoint; the keep-alive interval no
/// shorter than `floor`, the channel's after a "too many pings".
fn config(endpoint: &Endpoint, floor: Option<Duration>) -> SubchannelConfig {
    SubchannelConfig {
        target: endpoint.uri().to_string().into(),
        connect_timeout: endpoint.connect_timeout_setting(),
        keep_alive: endpoint.keep_alive().map(|k| KeepAliveConfig {
            interval: floor.map_or(k.interval, |floor| floor.max(k.interval)),
            timeout: k.timeout,
            while_idle: k.while_idle,
            max_pings_without_data: k.max_pings_without_data,
        }),
        max_connections: endpoint.max_connections_value(),
        backoff: endpoint.backoff_value(),
        idle_extras: endpoint.steering().map(super::steering::SteerTo::idle),
    }
}

type Timer = Pin<Box<dyn Future<Output = ()>>>;

/// The health Watch stream in flight.
type Watching = Pin<Box<dyn Future<Output = ()>>>;

/// A dial in progress: its connection, and the TLS handshakes it made.
type Dialing = Pin<Box<dyn Future<Output = (Result<Dialed, Status>, Vec<Handshake>)>>>;

/// A TLS handshake's result and resumption (gRFC A118).
type Handshake = (&'static str, &'static str);

/// An open connection, as the driver tracks it.
struct Open {
    id: ConnId,
    transport: Rc<dyn ClientTransport>,
    /// Told the state machine about the server's GOAWAY.
    going_away: bool,
    /// Told the state machine that the GOAWAY was for too many pings. Apart
    /// from `going_away`: a call can see the GOAWAY (making the connection
    /// ended) before the connection's task learns its reason.
    calmed: bool,
    pinging: bool,
    /// The transport's count of frames with request headers or data, as
    /// last told to the state machine.
    sent: u64,
    load: u32,
    limit: Option<u32>,
    /// The connection in channelz, when reporting.
    socket: Option<SocketNode>,
}

mod actions;
mod driver;

use self::actions::*;
pub(crate) use self::driver::*;

#[cfg(test)]
mod tests;
