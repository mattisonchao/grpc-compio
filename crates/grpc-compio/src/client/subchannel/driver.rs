use super::*;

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
                    Command::StopConnecting => Event::StopConnecting,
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
                                // coverage: unreachable (race: the connection ends between StartWatch and the run loop acting on it)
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
                    cx.waker().wake_by_ref(); // coverage: unreachable (race: the timer fires during the poll that set it)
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
