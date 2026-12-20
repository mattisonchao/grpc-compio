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
    Action, ConnId, ConnMetric, Disconnect, Event, GroupConfig, KeepAliveConfig, Subchannel,
    SubchannelConfig, SubchannelLabels, choose, choose_least,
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
    /// Calls picked so far, for ties in a connection group.
    turn: Cell<usize>,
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
            turn: Cell::new(0),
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
                0
            } else {
                conn.stream_limit().unwrap_or(u32::MAX)
            };
            (open, limit)
        });
        let choice = if self.endpoint.connection_group_value() {
            let turn = self.turn.get();
            self.turn.set(turn.wrapping_add(1));
            choose_least(loads, turn)
        } else {
            choose(loads)
        };
        let Some(choice) = choice else {
            return PickConn::None(version);
        };
        if choice.busy && conns.growing {
            self.commands.push(Command::StreamWanted);
            if !choice.spare {
                return PickConn::Wait(version);
            }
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
        group: endpoint.connection_group_value().then(GroupConfig::default),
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

/// Runs the subchannel `id` until it is drained and its connections are
/// gone, reporting to its channel.
pub(crate) async fn run(id: SubchannelId, handle: Rc<SubchannelHandle>, report: Rc<Queue<Report>>) {
    let mut sm = Subchannel::new(
        config(&handle.endpoint, handle.keep_alive.get()),
        rt::random_u64(),
    );
    let mut open: Vec<Open> = Vec::new();
    let mut dials: Vec<(ConnId, Dialing)> = Vec::new();
    let mut commands = Vec::new();
    let mut events = Vec::new();
    let mut actions = Vec::new();
    let mut metrics = Vec::new();
    let mut timer: Option<(Instant, Timer)> = None;
    let mut drained = false;
    let mut growing = false;
    let mut publish = false;
    // The order later dials try the addresses in.
    let mut addresses = handle.addresses.clone();
    // Client-side health checking (gRFC A17), when the endpoint asks: it
    // sees the subchannel's states first and reports its own.
    let mut health = handle.endpoint.health_check_service_value().map(|service| {
        HealthCheck::new(service, handle.endpoint.backoff_value(), rt::random_u64())
    });
    let health_events: Rc<Queue<health_check::Event>> = Rc::default();
    let mut health_in = Vec::new();
    let mut health_actions = Vec::new();
    let mut watching: Option<Watching> = None;

    poll_fn(|cx| {
        loop {
            // What changed on the connections first, so commands see their
            // current load.
            open.retain_mut(|conn| watch(conn, cx, &mut events));
            dials.retain_mut(|(conn, dialing)| {
                let Poll::Ready((result, handshakes)) = dialing.as_mut().poll(cx) else {
                    return true;
                };
                for (outcome, resumed) in handshakes {
                    handle.metrics.handshake(outcome, resumed);
                }
                let conn = *conn;
                match result {
                    Ok(dialed) => {
                        let socket = register(&handle, &dialed);
                        let transport = dialed.transport;
                        events.push(Event::DialDone {
                            conn,
                            result: Ok(()),
                        });
                        open.push(Open {
                            id: conn,
                            transport,
                            going_away: false,
                            calmed: false,
                            pinging: false,
                            sent: 0,
                            load: 0,
                            limit: None,
                            socket,
                        });
                    }
                    Err(status) => events.push(Event::DialDone {
                        conn,
                        result: Err(status),
                    }),
                }
                false
            });
            let _ = handle.commands.poll_drain(cx, &mut commands);
            for command in commands.drain(..) {
                events.push(match command {
                    Command::Reorder(list) => {
                        addresses = list;
                        continue;
                    }
                    Command::Connect => Event::Connect,
                    Command::StreamWanted => Event::StreamWanted,
                    Command::CloseAll(status) => Event::CloseAll { status },
                    Command::Drain => {
                        drained = true;
                        // The watch is a stream too: let the connections
                        // drain.
                        health = None;
                        watching = None;
                        Event::Drain
                    }
                });
            }
            let now = rt::now();
            if timer.as_ref().is_some_and(|(at, _)| *at <= now) {
                timer = None;
                for conn in &mut open {
                    if let Some(at) = conn.transport.last_read() {
                        events.push(Event::Activity { conn: conn.id, at });
                    }
                    let sent = conn.transport.frames_sent();
                    if sent != conn.sent {
                        conn.sent = sent;
                        events.push(Event::DataSent { conn: conn.id });
                    }
                }
                events.push(Event::Tick);
                health_in.push(health_check::Event::Timer);
            }
            if let Some(stream) = &mut watching
                && stream.as_mut().poll(cx).is_ready()
            {
                watching = None;
            }
            let _ = health_events.poll_drain(cx, &mut health_in);
            if health.is_none() {
                health_in.clear();
            }
            if events.is_empty() && health_in.is_empty() {
                break;
            }
            for event in events.drain(..) {
                sm.handle(event, now, &mut actions);
            }
            sm.take_metrics(&mut metrics);
            for metric in metrics.drain(..) {
                handle.metrics.record(metric);
            }
            // A doubled interval holds for the channel's later connections.
            if let Some(interval) = sm.keep_alive_interval()
                && handle.keep_alive.get().is_none_or(|known| interval > known)
            {
                handle.keep_alive.set(Some(interval));
            }
            for action in actions.drain(..) {
                if let (Some(_), Action::State(state)) = (&health, &action) {
                    health_in.push(health_check::Event::Connectivity(state.clone()));
                    continue;
                }
                if let Action::Dial { conn } = action {
                    let handle = handle.clone();
                    let addresses = addresses.clone();
                    dials.push((
                        conn,
                        Box::pin(async move {
                            let log = Handshakes::new(handle.metrics.scope.untargeted());
                            let dialed = dial(&handle.endpoint, &addresses, &log).await;
                            (dialed, log.take())
                        }),
                    ));
                    continue;
                }
                act(
                    action,
                    id,
                    &handle,
                    &report,
                    &mut open,
                    &mut dials,
                    &mut publish,
                );
            }
            if let Some(check) = &mut health {
                for event in health_in.drain(..) {
                    check.handle(event, now, &mut health_actions);
                }
                for action in health_actions.drain(..) {
                    match action {
                        health_check::Action::StartWatch => {
                            let conn = sm
                                .usable()
                                .filter_map(|c| open.iter().find(|o| o.id == c))
                                .map(|o| o.transport.clone())
                                .next();
                            watching = Some(match conn {
                                Some(transport) => Box::pin(health_check::watch(
                                    transport,
                                    handle.endpoint.clone(),
                                    check.service().to_owned(),
                                    health_events.clone(),
                                )),
                                None => {
                                    let events = health_events.clone();
                                    Box::pin(async move {
                                        let gone = Status::unavailable("no connection to check");
                                        events.push(health_check::Event::Ended(gone));
                                    })
                                }
                            });
                            // Polled on the next turn.
                            cx.waker().wake_by_ref();
                        }
                        health_check::Action::StopWatch => watching = None,
                        health_check::Action::Report(state) => {
                            report.push(Report::State(id, state));
                        }
                    }
                }
            }
            // Calls see the usable connections, and whether more may come.
            let may_grow = sm.may_grow(now);
            if publish || may_grow != growing {
                growing = may_grow;
                let usable: Vec<&Open> = sm
                    .usable()
                    .filter_map(|c| open.iter().find(|o| o.id == c))
                    .collect();
                handle.conns.publish(Conns {
                    open: usable.iter().map(|o| o.transport.clone()).collect(),
                    sockets: usable
                        .iter()
                        .map(|o| o.socket.as_ref().map(|s| s.counters_rc().clone()))
                        .collect(),
                    growing,
                });
                if std::mem::take(&mut publish) {
                    report.push(Report::Conns(id));
                }
            }
        }
        // One timer, at the state machine's next deadline.
        let health_at = health.as_ref().and_then(HealthCheck::poll_timeout);
        match [sm.poll_timeout(), health_at].into_iter().flatten().min() {
            Some(at) => {
                if timer.as_ref().is_none_or(|(when, _)| *when != at) {
                    timer = Some((at, Box::pin(rt::sleep_until(at))));
                }
                if let Some((_, sleep)) = &mut timer
                    && sleep.as_mut().poll(cx).is_ready()
                {
                    cx.waker().wake_by_ref();
                }
            }
            None => timer = None,
        }
        if drained && open.is_empty() && dials.is_empty() {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    })
    .await
}

/// Why `transport` is ending, as far as it knows: the server's GOAWAY
/// first, then a socket error.
fn disconnect_reason(transport: &dyn ClientTransport) -> Option<Disconnect> {
    transport
        .goaway_code()
        .map(Disconnect::GoAway)
        .or_else(|| transport.disconnect_error())
}

/// Turns what changed on `conn` into events. `false` once it has ended.
fn watch(conn: &mut Open, cx: &mut Context<'_>, events: &mut Vec<Event>) -> bool {
    let id = conn.id;
    if conn.transport.is_ended()
        && let Some(socket) = &conn.socket
        && let Some(code) = conn.transport.goaway_code()
    {
        socket.counters().goaway_received(code);
    }
    if conn.transport.poll_ended(cx).is_ready() {
        if let Some(reason) = disconnect_reason(&*conn.transport) {
            events.push(Event::Reason { conn: id, reason });
        }
        if conn.transport.too_many_pings() && !conn.calmed {
            conn.calmed = true;
            conn.going_away = true;
            events.push(Event::GoAway {
                conn: id,
                too_many_pings: true,
            });
        }
        events.push(Event::Closed {
            conn: id,
            status: Status::unavailable("the connection ended"),
        });
        return false;
    }
    // The load first: the state machine closes a connection that goes away
    // with no stream open, so it must count the streams opened since this
    // task last looked (it is not woken for each one). Reported after the
    // GOAWAY, a stale 0 closed a draining connection under its calls
    // (#146).
    let load = u32::try_from(conn.transport.load()).unwrap_or(u32::MAX);
    if load != conn.load {
        conn.load = load;
        events.push(Event::Load {
            conn: id,
            streams: load,
        });
    }
    if conn.transport.is_ended() && !conn.going_away {
        conn.going_away = true;
        if let Some(reason) = disconnect_reason(&*conn.transport) {
            events.push(Event::Reason { conn: id, reason });
        }
        let too_many_pings = conn.transport.too_many_pings();
        conn.calmed |= too_many_pings;
        events.push(Event::GoAway {
            conn: id,
            too_many_pings,
        });
    }
    if conn.pinging && conn.transport.poll_pong(cx).is_ready() {
        conn.pinging = false;
        events.push(Event::PingAcked { conn: id });
    }
    let limit = conn.transport.stream_limit();
    if limit != conn.limit {
        conn.limit = limit;
        if let Some(socket) = &conn.socket {
            socket.counters().set_peer_max_concurrent_streams(limit);
        }
        events.push(Event::StreamLimit { conn: id, limit });
    }
    true
}

fn act(
    action: Action,
    id: SubchannelId,
    handle: &Rc<SubchannelHandle>,
    report: &Queue<Report>,
    open: &mut Vec<Open>,
    dials: &mut Vec<(ConnId, Dialing)>,
    publish: &mut bool,
) {
    match action {
        // Dials need the current address order: the run loop starts them.
        Action::Dial { .. } => {}
        Action::CancelDial { conn } => dials.retain(|(c, _)| *c != conn),
        Action::SendPing { conn } => {
            if let Some(o) = open.iter_mut().find(|o| o.id == conn) {
                let sent = o.transport.send_ping();
                o.pinging |= sent;
                if sent && let Some(socket) = &o.socket {
                    socket.counters().keepalive_sent();
                }
            }
        }
        Action::Close { conn, status } => {
            if let Some(i) = open.iter().position(|o| o.id == conn) {
                open.remove(i).transport.close_with(status);
            }
        }
        Action::Publish => *publish = true,
        Action::State(state) => {
            if let Some(node) = &handle.channelz {
                node.set_state(connectivity(&state));
                if let SubchannelState::TransientFailure(status) = &state {
                    let message = format!("Connection failed: {}", status.message());
                    node.trace(Severity::Warning, message);
                }
            }
            report.push(Report::State(id, state));
        }
    }
}

/// Registers a new connection with channelz, when the subchannel reports to
/// it.
fn register(handle: &SubchannelHandle, dialed: &Dialed) -> Option<SocketNode> {
    let socket = handle
        .channelz
        .as_ref()?
        .socket(dialed.local, dialed.remote);
    if let Some(security) = &dialed.security {
        socket.set_security(security.clone());
    }
    Some(socket)
}

/// A subchannel's state, as channelz reports it.
fn connectivity(state: &SubchannelState) -> ConnectivityState {
    match state {
        SubchannelState::Idle => ConnectivityState::Idle,
        SubchannelState::Connecting => ConnectivityState::Connecting,
        SubchannelState::Ready => ConnectivityState::Ready,
        SubchannelState::TransientFailure(_) => ConnectivityState::TransientFailure,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::credentials::SecurityLevel;
    use crate::metrics::TestRecorder;

    #[test]
    fn security_levels() {
        assert_eq!(security_label(SecurityLevel::NoSecurity), "none");
        assert_eq!(
            security_label(SecurityLevel::IntegrityOnly),
            "integrity_only"
        );
        assert_eq!(
            security_label(SecurityLevel::PrivacyAndIntegrity),
            "privacy_and_integrity"
        );
    }

    #[test]
    fn records_each_metric_with_its_labels() {
        let recorder = Arc::new(TestRecorder::default());
        let metrics = SubchannelMetrics {
            scope: MetricsScope::new(recorder.clone(), "xds:///svc"),
            labels: SubchannelLabels {
                backend_service: "c1".into(),
                locality: "l1".into(),
            },
            security_level: "privacy_and_integrity",
        };
        metrics.record(ConnMetric::ConnectFailed);
        metrics.record(ConnMetric::Connected);
        metrics.record(ConnMetric::Disconnected(Disconnect::Reset));
        let records: Vec<_> = recorder
            .take()
            .into_iter()
            .map(|r| (r.name, r.value, r.optional_labels))
            .collect();
        let s = |v: &[&str]| v.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();
        assert_eq!(
            records,
            [
                (
                    "grpc.subchannel.connection_attempts_failed",
                    1.0,
                    s(&["c1", "l1"])
                ),
                (
                    "grpc.subchannel.connection_attempts_succeeded",
                    1.0,
                    s(&["c1", "l1"])
                ),
                (
                    "grpc.subchannel.open_connections",
                    1.0,
                    s(&["privacy_and_integrity", "c1", "l1"])
                ),
                (
                    "grpc.subchannel.disconnections",
                    1.0,
                    s(&["c1", "l1", "connection reset"])
                ),
                (
                    "grpc.subchannel.open_connections",
                    -1.0,
                    s(&["privacy_and_integrity", "c1", "l1"])
                ),
            ]
        );
        // Without a recorder: nothing.
        SubchannelMetrics::default().record(ConnMetric::Connected);
    }
}
