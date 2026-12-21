use super::*;

/// Why `transport` is ending, as far as it knows: the server's GOAWAY
/// first, then a socket error.
pub(super) fn disconnect_reason(transport: &dyn ClientTransport) -> Option<Disconnect> {
    transport
        .goaway_code()
        .map(Disconnect::GoAway)
        .or_else(|| transport.disconnect_error())
}

/// Turns what changed on `conn` into events. `false` once it has ended.
pub(super) fn watch(conn: &mut Open, cx: &mut Context<'_>, events: &mut Vec<Event>) -> bool {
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
        // coverage: unreachable (race: taken only when the GOAWAY and the end are seen in one pass; otherwise the going-away path below notes it)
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

pub(super) fn act(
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
        Action::Dial { .. } => {} // coverage: unreachable (the run loop takes `Dial` actions out before applying the rest)
        Action::CancelDial { conn } => dials.retain(|(c, _)| *c != conn),
        Action::SendPing { conn } => {
            if let Some(o) = open.iter_mut().find(|o| o.id == conn) {
                let sent = o.transport.send_ping();
                o.pinging |= sent;
                if sent && let Some(socket) = &o.socket {
                    socket.counters().keepalive_sent();
                }
            } // coverage: unreachable (race: the chosen connection ends in the same turn)
        }
        Action::Close { conn, status } => {
            // coverage: unreachable (race: the connection may already have left `open` when its Close is applied)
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
pub(super) fn register(handle: &SubchannelHandle, dialed: &Dialed) -> Option<SocketNode> {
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
pub(super) fn connectivity(state: &SubchannelState) -> ConnectivityState {
    match state {
        SubchannelState::Idle => ConnectivityState::Idle,
        SubchannelState::Connecting => ConnectivityState::Connecting,
        SubchannelState::Ready => ConnectivityState::Ready,
        SubchannelState::TransientFailure(_) => ConnectivityState::TransientFailure,
    }
}
