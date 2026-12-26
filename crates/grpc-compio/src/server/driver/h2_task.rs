use super::*;

/// Runs one connection's owner: the HTTP/2 handshake, then its calls,
/// until the client closes it, it fails, or its state machine closes it.
/// False when it was closed before the client's first SETTINGS (its
/// handshake, #155 and #173): such a connection is closed at once rather than
/// lingered on, as gRPC C++ shuts down a connection still handshaking.
#[allow(clippy::too_many_arguments)]
pub(super) async fn run_h2<I>(
    io: I,
    info: ConnectInfo,
    secured: Secured,
    security: Option<Security>,
    conn: PerConnection,
    routes: Rc<SlotRoutes>,
    config: Rc<Config>,
    goaway: Watch,
) -> bool
where
    I: AsyncRead + AsyncWrite + Unpin + 'static,
{
    let limits = limits(&config);
    let mut state = ConnState::new(limits, rt::now());
    let mut actions = Vec::new();

    let mut builder = h2::server::Builder::new();
    // Adaptive windows start at the configured sizes and only grow.
    let (stream_window, connection_window) = (
        config.initial_stream_window_size,
        config.initial_connection_window_size,
    );
    builder
        .initial_window_size(stream_window)
        .initial_connection_window_size(connection_window)
        // A burst of small messages within the window is no attack.
        .data_frame_budget(crate::transport::small_data_frame_budget(connection_window));
    if let Some(max) = config.max_concurrent_streams {
        builder.max_concurrent_streams(max);
    }
    if let Some(size) = config.max_frame_size {
        builder.max_frame_size(size);
    }
    if let Some(max) = config.max_pending_accept_reset_streams {
        builder.max_pending_accept_reset_streams(max);
    }
    if let Some(max) = config.max_local_error_reset_streams {
        builder.max_local_error_reset_streams(Some(max));
    }
    let header_limits = &config.header_limits;
    builder.max_header_list_size(header_limits.h2_limit());
    if let Some(size) = config.header_table_size {
        builder.header_table_size(size);
    }
    let theirs = PeerSettings::new(Direction::ToServer, config.encoder_header_table_size);
    let ours = PeerSettings::new(Direction::ToClient, None)
        .announcing(header_limits.h2_limit(), header_limits.hard());
    // PingWatch reads the raw frames; TrackedIo (and its settings) sits on
    // top, as h2 sees it.
    let (io, seen) = PingWatch::new(io);
    // As many reset streams as h2 lets the client reset before accept, each
    // with at most the widest stream window this connection may grant.
    let widest = if config.adaptive_window {
        stream_window.max(crate::transport::bdp::MAX_WINDOW)
    } else {
        stream_window
    };
    let io = io.late_data_limits(config.max_pending_accept_reset_streams.unwrap_or(0), widest);
    let (io, last_read) = TrackedIo::new(io, theirs, ours);
    let client_header_limit = io.max_header_list_size();
    let bytes_read = io.bytes_read();
    let client_settings = io.peer_settings_known();
    let handshake = {
        let mut handshake = pin!(builder.handshake::<_, Chunk>(io));
        let mut timer = pin!(timer_at(state.poll_timeout()));
        poll_fn(|cx| {
            if let Poll::Ready(done) = handshake.as_mut().poll(cx) {
                return Poll::Ready(Some(done));
            }
            let now = rt::now();
            if goaway.poll_fired(cx).is_ready() {
                state.handle(
                    conn::Event::ShutdownRequested(close_limit(&routes)),
                    now,
                    &mut actions,
                );
            } else if let Some(drain) = &conn.drain
                && let Poll::Ready(grace) = drain.poll_fired(cx)
            {
                state.handle(conn::Event::DrainRequested(grace), now, &mut actions);
            } else if let Some(sleeping) = timer.as_mut().as_pin_mut()
                && sleeping.poll(cx).is_ready()
            {
                state.handle(conn::Event::Timer, now, &mut actions);
            }
            match actions.drain(..).next() {
                Some(conn::Action::Close(reason)) => {
                    tracing::debug!(%reason, "connection closed");
                    Poll::Ready(None)
                }
                _ => Poll::Pending,
            }
        })
        .await
    };
    let mut connection = match handshake {
        // Closed before the client's preface (the shutdown, a drain, the
        // handshake timeout): nothing was exchanged worth lingering for.
        None => return false,
        Some(Ok(connection)) => connection,
        Some(Err(error)) => {
            tracing::debug!(%error, "HTTP/2 handshake failed");
            // h2 may have answered with a GOAWAY: linger so it arrives.
            return true;
        }
    };
    tracing::debug!("HTTP/2 handshake done");
    // h2's handshake ends with the client's preface; the connection's ends
    // with its first SETTINGS, as gRPC C++'s HTTP/2 settings handshaker has
    // it (#173). Until then a shutdown or the handshake timeout closes it
    // at once, without a GOAWAY to wait on or a linger.
    let mut handshaken = client_settings.get();
    if handshaken {
        state.handle(conn::Event::Handshaken, rt::now(), &mut actions); // coverage: unreachable (h2's server handshake reads exactly the 24-byte preface, so the client's SETTINGS is not read yet (line 1085 handles it))
    }
    let socket = routes.observer.open_socket(info.local, info.remote);
    if let (Some(socket), Some(security)) = (&socket, security) {
        socket.set_security(security);
    }
    let peer = Peer {
        info,
        certs: secured.certs.as_ref(),
        extensions: secured.extensions.as_ref(),
        socket: socket.as_ref().map(SocketNode::counters_rc),
        filter: conn.filter.as_deref(),
        header_limit: &client_header_limit,
        steered: conn.steered,
    };

    let keepalive = limits.keepalive.is_some();
    // Keep-alive and the BDP estimator share the connection's one ping.
    let mut bdp = config.adaptive_window.then(|| Bdp::new(stream_window));
    let mut ping_pong = if keepalive || bdp.is_some() {
        connection.ping_pong()
    } else {
        None
    };
    if keepalive && ping_pong.is_none() {
        state.handle(conn::Event::PingRefused, rt::now(), &mut actions); // coverage: unreachable (h2 refuses a keep-alive ping only once the connection is gone)
    }
    // Calls past the connection's concurrency limit wait here.
    let mut queue = config.concurrency_limit().map(CallQueue::<Checked>::new);
    let mut expired = Vec::new();
    let mut cancelled = Vec::new();
    // Calls are counted only when idleness or the limit matters.
    let call_ends = (limits.max_idle.is_some() || queue.is_some()).then(Commands::new);
    // ...or when pings need a call open to be allowed. A call waiting in the
    // queue isn't open yet: it counts once it starts.
    let calls_open: Option<Rc<Cell<usize>>> = limits
        .ping_policy
        .filter(|p| !p.permit_without_stream)
        .map(|_| Rc::default());
    let (mut pings_seen, mut sent_seen) = (seen.pings(), seen.sent());
    // Starts a checked call; true when it runs, open on the connection.
    let start = |call: Checked, state: &mut ConnState, now, actions: &mut Vec<conn::Action>| {
        let mut opened = false;
        serve_request(call, peer, &routes, || {
            opened = true;
            if let Some(open) = &calls_open {
                open.set(open.get() + 1);
            }
            OpenCall {
                ended: call_ends.as_ref().map(Commands::sender),
                open: calls_open.clone(),
            }
        });
        if opened && call_ends.is_some() {
            state.handle(conn::Event::CallOpened, now, actions);
        }
        opened
    };
    let mut ended = Vec::new();
    let mut goaway_seen = false;
    let mut drain_seen = false;
    // The GOAWAY wasn't acknowledged in time: close once no streams are left.
    let mut close_when_idle = false;
    let mut timer = pin!(timer_at(None));
    let mut armed = None;
    // h2 keeps the waker it is polled with, and a call handed to another
    // slot wakes it from there: on a server that hands calls off, give it
    // one for other threads.
    let hands_off = routes.slot.hands_off();
    let mut remote = None;

    let mut step = |cx: &mut std::task::Context<'_>| {
        loop {
            let mut progressed = false;
            let now = rt::now();
            if keepalive {
                state.handle(conn::Event::Read(last_read.get()), now, &mut actions);
            }
            if !goaway_seen && goaway.poll_fired(cx).is_ready() {
                goaway_seen = true;
                progressed = true;
                state.handle(
                    conn::Event::ShutdownRequested(close_limit(&routes)),
                    now,
                    &mut actions,
                );
            }
            if !drain_seen
                && let Some(drain) = &conn.drain
                && let Poll::Ready(grace) = drain.poll_fired(cx)
            {
                drain_seen = true;
                progressed = true;
                state.handle(conn::Event::DrainRequested(grace), now, &mut actions);
            }
            if let Some(call_ends) = &call_ends
                && call_ends.poll_drain(cx, &mut ended).is_ready()
            {
                progressed = true;
                for CallEnded in ended.drain(..) {
                    state.handle(conn::Event::CallEnded, now, &mut actions);
                    if let Some(queue) = &mut queue {
                        queue.ended();
                    }
                }
            }
            let bdp_pinging = bdp.as_ref().is_some_and(Bdp::pinging);
            if (state.ping_outstanding() || bdp_pinging)
                && let Some(ping_pong) = &mut ping_pong
                && ping_pong.poll_pong(cx).is_ready()
            {
                progressed = true;
                if state.ping_outstanding() {
                    state.handle(conn::Event::PongReceived, now, &mut actions);
                    #[cfg(compio_sim)]
                    {
                        use crate::rt::sim::timing::{PingKind, Side, ping};
                        ping(Side::Server, PingKind::Acked);
                    }
                }
                if let Some(window) = bdp.as_mut().and_then(|b| b.on_pong(now)) {
                    tracing::trace!(window, "growing the HTTP/2 windows");
                    if window > config.initial_connection_window_size {
                        connection.set_target_window_size(window); // coverage: unreachable (race: BDP window growth past the setting needs real load)
                    }
                }
            }
            if let Some(sleeping) = timer.as_mut().as_pin_mut()
                && sleeping.poll(cx).is_ready()
            {
                timer.set(None);
                armed = None;
                progressed = true;
                state.handle(conn::Event::Timer, now, &mut actions);
            }
            if let Some(queue) = &mut queue {
                // A waiting call the client reset leaves at once, giving
                // back its place on the connection and on the slot. It never
                // started, so it ends unanswered and unobserved but for the
                // event. Polling registers this task for each reset.
                if !queue.is_empty() {
                    queue
                        .remove_where(|call| call.stream.poll_reset(cx).is_ready(), &mut cancelled);
                    for call in cancelled.drain(..) {
                        tracing::trace!("a waiting call was cancelled");
                        let peer = peer.info.remote;
                        let event = OverloadEvent::QueuedCallCancelled { peer };
                        routes.observer.overload(event);
                        // Releases its `Waiting` mark and its h2 stream.
                        drop(call);
                    }
                }
                queue.expire(now, &mut expired);
                for call in expired.drain(..) {
                    call.refuse(Status::deadline_exceeded("deadline exceeded"), &routes);
                }
                // Calls that waited, as far as there is room for them now.
                while let Some(call) = queue.next() {
                    if start(call, &mut state, now, &mut actions) {
                        queue.opened();
                    }
                }
            }
            match connection.poll_accept(cx) {
                Poll::Ready(Some(Ok((request, respond)))) => {
                    progressed = true;
                    if let Some(call) = check_request(request, respond, peer, &routes, &config) {
                        match &mut queue {
                            None => {
                                start(call, &mut state, now, &mut actions);
                            }
                            Some(queue) => {
                                let mut call = call;
                                call.waiting = routes.load.wait();
                                let room = call.waiting.is_some();
                                let deadline = call.deadline;
                                match queue.offer(call, deadline, room) {
                                    Offer::Start(call) => {
                                        if start(call, &mut state, now, &mut actions) {
                                            queue.opened();
                                        }
                                    }
                                    Offer::Queued => {
                                        tracing::trace!("call queued");
                                        let peer = peer.info.remote;
                                        let event = OverloadEvent::CallQueued { peer };
                                        routes.observer.overload(event);
                                    }
                                    Offer::Full(call) => {
                                        let why = if room {
                                            "too many calls waiting on this connection"
                                        } else {
                                            "too many calls waiting on this server slot"
                                        };
                                        tracing::debug!(why, "call shed");
                                        let peer = peer.info.remote;
                                        routes.observer.overload(OverloadEvent::CallShed { peer });
                                        call.refuse(routes.load.shed(why), &routes);
                                    }
                                }
                            }
                        }
                    }
                }
                Poll::Ready(Some(Err(error))) => {
                    crate::server::ended::h2(peer.info.remote, &error);
                    state.handle(conn::Event::Ended, now, &mut actions);
                    return Poll::Ready(());
                }
                Poll::Ready(None) => {
                    tracing::debug!(reason = "the client closed it", "connection closed");
                    state.handle(conn::Event::Ended, now, &mut actions);
                    return Poll::Ready(());
                }
                Poll::Pending => {}
            }
            // The client's SETTINGS came in as h2 read: the handshake is done,
            // before any of its pings count (they come after the SETTINGS).
            if !handshaken && client_settings.get() {
                handshaken = true;
                progressed = true;
                state.handle(conn::Event::Handshaken, now, &mut actions);
            }
            // What h2 read and wrote that it doesn't report.
            if seen.sent() != sent_seen {
                sent_seen = seen.sent();
                state.handle(conn::Event::ResponseSent, now, &mut actions);
            }
            while pings_seen < seen.pings() {
                pings_seen += 1;
                progressed = true;
                let calls_open = calls_open.as_ref().is_none_or(|n| n.get() > 0);
                state.handle(conn::Event::PingReceived { calls_open }, now, &mut actions);
            }
            if let Some(b) = &mut bdp {
                settle_windows(&mut connection, b);
                let free = !state.ping_outstanding() && !b.pinging();
                if b.on_read(bytes_read.get(), now, free && ping_pong.is_some()) {
                    let sent = ping_pong
                        .as_mut()
                        .is_some_and(|p| p.send_ping(h2::Ping::opaque()).is_ok());
                    if sent {
                        // Poll for its ACK.
                        progressed = true;
                    } else {
                        b.cancel(); // coverage: unreachable (race: the PING send fails only once the connection is gone)
                    }
                }
            }
            for action in actions.drain(..) {
                match action {
                    conn::Action::SendPing => {
                        // A BDP ping out answers for keep-alive too.
                        let bdp_ping = bdp.as_ref().is_some_and(Bdp::pinging);
                        let sent = bdp_ping
                            || ping_pong
                                .as_mut()
                                .is_some_and(|p| p.send_ping(h2::Ping::opaque()).is_ok());
                        // Only a ping sent for keep-alive counts as one.
                        if sent
                            && !bdp_ping
                            && let Some(socket) = &socket
                        {
                            socket.counters().keepalive_sent();
                        }
                        if !sent {
                            state.handle(conn::Event::PingRefused, now, &mut Vec::new()); // coverage: unreachable (h2 refuses a keep-alive ping only once the connection is gone)
                        }
                        #[cfg(compio_sim)]
                        if sent && !bdp_ping {
                            use crate::rt::sim::timing::{PingKind, Side, ping};
                            ping(Side::Server, PingKind::Sent);
                        }
                    }
                    conn::Action::GoAway(reason) => {
                        // `grpc.server.shutdown`: under compio-sim a fault rule
                        // can close the connection at once instead.
                        #[cfg(compio_sim)]
                        if let Some(crate::rt::sim::fault::Fault::Reset(code)) =
                            crate::rt::sim::fault::hit(
                                crate::rt::sim::fault::Site::ServerShutdown,
                                None,
                            )
                        {
                            tracing::debug!(?reason, code, "closing at once (injected)");
                            connection.abrupt_shutdown(h2::Reason::from(code));
                            progressed = true;
                            continue;
                        }
                        tracing::debug!(?reason, "sending GOAWAY");
                        connection.graceful_shutdown();
                        // h2 sends the GOAWAY when polled.
                        progressed = true;
                    }
                    conn::Action::TooManyPings => {
                        tracing::debug!("the client pings too often: sending GOAWAY");
                        // h2 sends the GOAWAY when polled, and closes once
                        // it is out; PingWatch has it say why.
                        seen.calm();
                        connection.abrupt_shutdown(h2::Reason::ENHANCE_YOUR_CALM);
                        progressed = true;
                    }
                    conn::Action::CloseWhenIdle => {
                        close_when_idle = true;
                        progressed = true;
                    }
                    conn::Action::Close(reason) => {
                        tracing::debug!(%reason, "connection closed");
                        return Poll::Ready(());
                    }
                }
            }
            // h2's graceful GOAWAY waits for the client's PING ACK before it
            // sends the final GOAWAY; a client that never answers would keep
            // the connection, and a graceful stop, waiting forever. Past
            // that wait, the connection ends once its last stream has: h2
            // wakes this task as streams end.
            if close_when_idle && !connection.has_streams() {
                close_when_idle = false;
                tracing::debug!("GOAWAY not acknowledged: closing the idle connection");
                // The final GOAWAY; h2 closes once it is out.
                connection.abrupt_shutdown(h2::Reason::NO_ERROR);
                state.handle(conn::Event::FinalGoAwaySent, now, &mut actions);
                progressed = true;
            }
            let waiting = queue.as_ref().and_then(CallQueue::poll_timeout);
            let deadline = [state.poll_timeout(), waiting].into_iter().flatten().min();
            if deadline != armed {
                timer.set(timer_at(deadline));
                armed = deadline;
                progressed = true;
            }
            if !progressed {
                return Poll::Pending;
            }
        }
    };
    poll_fn(|cx| {
        if !hands_off {
            return step(cx);
        }
        rt::RemoteWaker::store(&mut remote, cx.waker());
        let waker = remote.as_ref().expect("stored just above").waker();
        step(&mut std::task::Context::from_waker(waker))
    })
    .await;
    // A connection closed before the client's SETTINGS exchanged nothing worth
    // lingering for.
    handshaken
}
