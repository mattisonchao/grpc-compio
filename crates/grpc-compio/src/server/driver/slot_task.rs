use super::*;

/// Serves the connections `listener` accepts, and the calls handed to the
/// slot (only those, without a listener), until `signal` completes and they
/// have all ended. The listener closes as the shutdown starts. The
/// signal may give the shutdown a grace, overriding the server's.
pub(in crate::server) async fn run_slot(
    listener: Option<Listener>,
    signal: impl Future<Output = Option<Duration>>,
    routes: Rc<SlotRoutes>,
    config: Rc<Config>,
    gate: Gate,
) -> Result<(), Error> {
    let commands = Commands::new();
    // Takes calls other slots hand to this one, until serving ends.
    let _handed = {
        let sender = commands.sender();
        routes
            .slot
            .serve(move |parcel| sender.send(SlotCommand::Handed(parcel)))?
    };
    // Takes the connections other slots steer to this one.
    let _steered = routes.slot.steering().map(|slot| {
        let sender = commands.sender();
        steering::serve(slot, routes.slot.lane(), move |accepted| {
            sender.send(SlotCommand::Steered(accepted));
        })
    });
    // Hand-offs wait in `commands` until the other slots can take theirs.
    gate.pass().await;
    let mut state = SlotState::new().with_max_connections(config.max_connections);
    // Tells every connection to GOAWAY.
    let goaway = Shutdown::default();
    let mut signal = pin!(signal);
    let mut signalled = false;
    let mut listener = listener.map(Rc::new);
    let mut accept = pin!(accept_on(listener.as_ref()));
    let mut timer = pin!(timer_at(None));
    let mut armed = None;
    let mut actions = Vec::new();
    let mut received = Vec::new();
    let mut failure: Option<io::Error> = None;
    // The listener's cleanup that has to wait, once it is closed.
    let mut closed = None;
    // The listener was stopped and its pending accept is left to end.
    let mut accept_ending = false;
    // Whether handlers of shielded services run, as the state machine last
    // heard: they may outlive their connections.
    let mut shielded = false;
    // Serves a connection the slot state machine registered as `id`.
    let spawn = |accepted: Accepted, steered: Option<SlotId>, id: ConnId| {
        let span = tracing::debug_span!(
            "grpc.server.connection",
            peer = accepted.info.remote.map(display),
            local = accepted.info.local.map(display),
        );
        let task = connection_task(
            accepted,
            steered,
            routes.clone(),
            config.clone(),
            goaway.watch(),
            EndedGuard(id, commands.sender()),
        );
        // Counted on the slot while the connection is served.
        let counted = routes.slot.open(Gauge::Connections);
        let task = async move {
            let _counted = counted;
            task.await
        };
        rt::spawn(task.instrument(span)).detach();
    };
    let refuse = |accepted: &Accepted| {
        tracing::debug!(
            peer = accepted.info.remote.map(display),
            "connection refused: the slot serves its most connections",
        );
        let peer = accepted.info.remote;
        routes
            .observer
            .overload(OverloadEvent::ConnectionRefused { peer });
    };

    poll_fn(|cx| {
        // A handler's panic, with HandlerPanics::Propagate, ends serving here.
        routes.panicked.resume(cx);
        loop {
            let mut progressed = false;
            let now = rt::now();
            // Read on every turn: a shielded call starts on its connection's
            // task, before that connection can end, and only the last one
            // to end wakes this task.
            let running = routes.stop.poll_shielded(cx).is_pending();
            if running != shielded {
                shielded = running;
                progressed = true;
                state.handle(slot::Event::Shielded(running), now, &mut actions);
            }
            if !signalled && let Poll::Ready(grace) = signal.as_mut().poll(cx) {
                signalled = true;
                progressed = true;
                // Noted before the connections hear of the shutdown.
                let grace = grace.or(config.shutdown_grace);
                routes.stop.start(grace);
                state.handle(slot::Event::ShutdownRequested, now, &mut actions);
                if let Some(grace) = grace {
                    state.handle(slot::Event::ShutdownGrace(grace), now, &mut actions);
                }
            }
            if commands.poll_drain(cx, &mut received).is_ready() {
                progressed = true;
                for command in received.drain(..) {
                    match command {
                        SlotCommand::Ended(id) => {
                            state.handle(slot::Event::ConnectionEnded(id), now, &mut actions);
                        }
                        SlotCommand::Handed(parcel) => {
                            state.handle(slot::Event::Handed, now, &mut actions);
                            // The action is this parcel's; a `CancelCalls`
                            // due now may follow it, and stays to be done.
                            let start = actions
                                .iter()
                                .position(|action| *action == slot::Action::StartHanded);
                            if let Some(at) = start {
                                actions.remove(at);
                                start_handed(parcel, &routes, HandedGuard(commands.sender()));
                            } // coverage: unreachable (race: a handed call meets a slot that has already finished)
                        }
                        SlotCommand::HandedEnded => {
                            state.handle(slot::Event::HandedEnded, now, &mut actions);
                        }
                        SlotCommand::Steered(accepted) => {
                            // Counted and served as if this slot accepted it.
                            let steered = routes.slot.steering().map(Slot::id);
                            state.handle(slot::Event::Accepted, now, &mut actions);
                            serve_accepted(accepted, steered, &mut actions, &spawn, &refuse);
                        }
                    }
                }
            }
            if let Some(accepting) = accept.as_mut().as_pin_mut()
                && let Poll::Ready(accepted) = accepting.poll(cx)
            {
                accept.set(None);
                progressed = true;
                match accepted {
                    Ok(None) => {
                        // No more connections; those open are served on.
                        listener = None;
                        state.handle(slot::Event::IncomingEnded, now, &mut actions);
                    }
                    Ok(Some(accepted)) => {
                        state.handle(slot::Event::Accepted, now, &mut actions);
                        serve_accepted(accepted, None, &mut actions, &spawn, &refuse);
                    }
                    Err(error) => {
                        let temporary = is_temporary(&error);
                        if temporary {
                            tracing::debug!(%error, "accept failed, retrying");
                        } else {
                            failure = Some(error);
                        }
                        state.handle(slot::Event::AcceptFailed { temporary }, now, &mut actions);
                    }
                }
            }
            if let Some(sleeping) = timer.as_mut().as_pin_mut()
                && sleeping.poll(cx).is_ready()
            {
                timer.set(None);
                armed = None;
                progressed = true;
                state.handle(slot::Event::Timer, now, &mut actions);
            }
            for action in actions.drain(..) {
                match action {
                    slot::Action::GoAwayAll => {
                        // A TCP listener stops taking connections, and its
                        // pending accept ends by itself (handled above: a
                        // connection it brings is rejected, so closed).
                        // Cancelling that accept instead could lose a
                        // connection the kernel had just accepted for it,
                        // which nothing would ever close. Other listeners
                        // can only cancel. If ACCEPT_END ever runs out below,
                        // dropping the accept is that old cancel, with its
                        // possible leak.
                        let ends_by_itself = accept.is_some()
                            && listener
                                .as_ref()
                                .is_some_and(|l| l.stop_accepting().is_ok());
                        if !ends_by_itself {
                            accept.set(None);
                        }
                        accept_ending = ends_by_itself;
                        // New clients are refused from now on.
                        if let Some(open) = listener.take() {
                            // The accept above held the only other handle.
                            match Rc::try_unwrap(open) {
                                Ok(open) => closed = Some(open.close()),
                                Err(open) => drop(open),
                            }
                        } // coverage: unreachable (race: a handed call meets a slot that has already finished)
                        goaway.fire();
                    }
                    slot::Action::CancelCalls => {
                        tracing::debug!("the shutdown's grace passed: cancelling the calls");
                        routes.stop.cancel();
                    }
                    slot::Action::Finish => return Poll::Ready(()),
                    // Spawn and StartHanded are handled with their events;
                    // dropping a refused parcel or connection answers it.
                    slot::Action::Spawn(_)
                    | slot::Action::Reject
                    | slot::Action::Refuse
                    | slot::Action::StartHanded
                    | slot::Action::RefuseHanded => {} // coverage: unreachable (race: a handed call meets a slot that has already finished)
                }
            }
            if state.wants_accept() && listener.is_some() && accept.is_none() {
                accept.set(accept_on(listener.as_ref()));
                progressed = true;
            }
            let deadline = state.poll_timeout();
            if deadline != armed {
                timer.set(timer_at(deadline));
                armed = deadline;
                progressed = true;
            }
            if !progressed {
                return Poll::Pending;
            }
        }
    })
    .await;
    // Serving can end in the same turn as the shutdown starts: let a stopped
    // listener's accept end rather than cancel it (see GoAwayAll), and drop
    // the connection it brings, if any.
    if accept_ending && let Some(ending) = accept.as_mut().as_pin_mut() {
        let _ = rt::timeout(ACCEPT_END, ending).await;
    }
    if let Some(cleanup) = closed {
        cleanup.await;
    }
    match failure {
        Some(error) if state.failed() => Err(Error::Accept(error)),
        _ => Ok(()),
    }
}
