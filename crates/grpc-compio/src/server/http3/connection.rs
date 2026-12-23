use super::*;

/// Serves the calls of one QUIC connection until the client closes it, or
/// the shutdown starts and its calls end.
pub(super) async fn serve_connection(
    incoming: Incoming,
    local: SocketAddr,
    routes: Rc<SlotRoutes>,
    config: Rc<Config>,
    waiter: Watch,
) {
    let remote = incoming.remote_address();
    let steered = steered_to(cid_slot(&config, &routes), &incoming.orig_dst_cid());
    let handshake = async {
        let connection = if config.http3_early_data {
            // Serves the connection before its handshake completes, so the
            // client's 0-RTT requests can run (`start_request` holds those
            // that aren't safe to repeat).
            let mut connecting = incoming.accept().map_err(|e| e.to_string())?;
            // The client's transport parameters, and with them the streams
            // we may open, come with the end of its ClientHello, which can
            // take more than one datagram (a post-quantum key share does).
            // quinn applies them without a stream-limit event, so h3 opening
            // its control stream before they are in would wait for good.
            // Waiting for the whole ClientHello costs no round trip.
            connecting
                .handshake_data()
                .await
                .map_err(|e| e.to_string())?; // coverage: unreachable (race: the client goes before its ClientHello completes)
            match connecting.into_0rtt() {
                Ok(connection) => connection,
                Err(connecting) => connecting.await.map_err(|e| e.to_string())?, // coverage: unreachable (`into_0rtt` always succeeds on a server connection)
            }
        } else {
            incoming.await.map_err(|e| e.to_string())?
        };
        let quic = H3Quic::new(connection.clone());
        let h3 = compio::quic::h3::server::builder()
            .max_field_section_size(u64::from(config.header_limits.hard()))
            .build::<_, Chunk>(quic.clone())
            .await
            .map_err(|e| e.to_string())?; // coverage: unreachable (race: the connection dies between the handshake and SETTINGS)
        Ok::<_, String>((connection, quic, h3))
    };
    let (connection, quic, mut h3) = match waiter
        .until(rt::timeout(config.handshake_timeout, handshake))
        .await
    {
        None => return,
        Some(Ok(Ok(connected))) => connected,
        Some(Ok(Err(error))) => {
            tracing::debug!(%remote, %error, "HTTP/3 handshake failed");
            return;
        }
        Some(Err(_)) => {
            tracing::debug!(%remote, "no HTTP/3 handshake in time");
            return;
        }
    };
    let early_data = config.http3_early_data;
    let shared = Rc::new(Shared {
        steered,
        socket: routes.observer.open_socket(Some(local), Some(remote)),
        info: ConnectInfo {
            local: Some(local),
            remote: Some(remote),
            auth: crate::credentials::AuthInfo::TLS,
            ..ConnectInfo::default()
        },
        peer_certs: RefCell::new(None),
        handshaken: Shutdown::default(),
        quic,
        routes,
        config,
    });
    if early_data {
        // The handshake may still be running: its end releases the calls
        // held for it, and brings the client's certificates.
        let shared = shared.clone();
        let connection = connection.clone();
        rt::spawn(async move {
            if connection.accepted_0rtt().await.is_ok() {
                shared.handshake_completed(&connection);
            }
        })
        .detach();
    } else {
        shared.handshake_completed(&connection);
    }
    // Ends the calls of the connection once it has gone.
    let gone = Shutdown::default();
    let in_flight = Rc::new(InFlight::default());
    let mut draining = false;
    // Draining with no call left: until when the client may still close the
    // connection itself.
    let mut grace = None;
    loop {
        let accepted = {
            let mut accept = pin!(h3.accept());
            poll_fn(|cx| {
                if !draining && waiter.poll_fired(cx).is_ready() {
                    return Poll::Ready(None);
                }
                // Draining, with no call left. Closing the connection now
                // would drop what QUIC hasn't delivered yet, such as the
                // tail of the last response, so the client gets a moment to
                // close it once it has everything (accept then ends). A
                // client that went away holds the shutdown for that moment,
                // not QUIC's idle timeout.
                if draining && in_flight.is_idle(cx) {
                    let grace = grace.get_or_insert_with(|| Box::pin(rt::sleep(CLOSE_GRACE)));
                    if grace.as_mut().poll(cx).is_ready() {
                        return Poll::Ready(Some(Ok(None)));
                    }
                } else {
                    grace = None;
                }
                accept.as_mut().poll(cx).map(Some)
            })
            .await
        };
        match accepted {
            None => {
                draining = true;
                // coverage: unreachable (race: the connection closes mid-shutdown, so GOAWAY fails)
                if let Err(error) = h3.shutdown(0).await {
                    tracing::debug!(%remote, %error, "HTTP/3 GOAWAY failed");
                    break;
                }
            }
            Some(Ok(Some(resolver))) => {
                let open = CallOpen::new(&in_flight);
                let request = start_request(resolver, shared.clone(), gone.watch(), open);
                rt::spawn(request).detach();
            }
            Some(Ok(None)) => break,
            Some(Err(error)) => {
                tracing::debug!(%remote, %error, "HTTP/3 connection ended");
                break;
            }
        }
    }
    gone.fire();
    connection.close(VarInt::from_u32(H3_NO_ERROR), b"");
}

/// How long a draining connection with no call left waits for the client to
/// close it. `Connection::closed` can't bound this wait: dropping it before
/// it completes cancels the task that drives the connection.
pub(super) const CLOSE_GRACE: std::time::Duration = std::time::Duration::from_secs(1);

/// The calls of one connection that haven't ended, from their request
/// stream's arrival.
#[derive(Default)]
pub(super) struct InFlight {
    pub(super) count: Cell<usize>,
    pub(super) waker: Cell<Option<Waker>>,
}

impl InFlight {
    /// Whether no call is open; otherwise wakes `cx` when one ends.
    pub(super) fn is_idle(&self, cx: &mut Context<'_>) -> bool {
        if self.count.get() == 0 {
            return true;
        }
        self.waker.set(Some(cx.waker().clone()));
        false
    }
}

/// Counts a call as open on its connection until dropped.
pub(super) struct CallOpen(Rc<InFlight>);

impl CallOpen {
    pub(super) fn new(in_flight: &Rc<InFlight>) -> Self {
        in_flight.count.set(in_flight.count.get() + 1);
        CallOpen(in_flight.clone())
    }
}

impl Drop for CallOpen {
    fn drop(&mut self) {
        self.0.count.set(self.0.count.get() - 1);
        if let Some(waker) = self.0.waker.take() {
            waker.wake();
        }
    }
}

/// What the calls of one connection share.
pub(super) struct Shared {
    pub(super) info: ConnectInfo,
    /// This slot, when the client steered the connection here: its
    /// Initial named this slot in our connection-ID layout.
    pub(super) steered: Option<SlotId>,
    /// The client's certificates, when the TLS configuration asks for
    /// them: known once the handshake has completed.
    pub(super) peer_certs: RefCell<Option<PeerCerts>>,
    /// Fires when the TLS handshake has completed: at once without early
    /// data. A replay of a client's 0-RTT data never completes it.
    pub(super) handshaken: Shutdown,
    /// The connection in channelz, when the server reports to it.
    pub(super) socket: Option<SocketNode>,
    /// Hands each call the watch on its response stream.
    pub(super) quic: H3Quic,
    pub(super) routes: Rc<SlotRoutes>,
    pub(super) config: Rc<Config>,
}

impl Shared {
    pub(super) fn handshake_completed(&self, connection: &compio::quic::Connection) {
        *self.peer_certs.borrow_mut() = connection
            .peer_identity()
            .map(|certs| std::sync::Arc::new(*certs));
        self.handshaken.fire();
    }

    /// Ready once the handshake has completed, or with `false` once the
    /// connection has gone (`gone`) first.
    pub(super) async fn handshake(&self, gone: &Watch) -> bool {
        let handshaken = self.handshaken.watch();
        poll_fn(|cx| {
            if handshaken.poll_fired(cx).is_ready() {
                return Poll::Ready(true);
            }
            gone.poll_fired(cx).map(|()| false)
        })
        .await
    }
}

/// Reads the head of a request and starts its call.
pub(super) async fn start_request(
    resolver: RequestResolver<H3Quic, Chunk>,
    shared: Rc<Shared>,
    gone: Watch,
    open: CallOpen,
) {
    let (request, stream) = match resolver.resolve_request().await {
        Ok(resolved) => resolved,
        Err(error) => {
            tracing::debug!(remote = ?shared.info.remote, %error, "bad HTTP/3 request");
            return;
        }
    };
    // A request in 0-RTT early data may be an attacker's replay: only a
    // method safe to repeat runs before the handshake completes, which a
    // replay never does. Any other call waits for it (at once, unless the
    // server takes early data), and then has the client's certificates.
    let runs_early = shared.quic.take_early(stream.id())
        && shared.routes.is_idempotent(
            request.uri().authority().map(|a| a.as_str()),
            request.uri().path(),
        );
    if !runs_early && !shared.handshake(&gone).await {
        return; // coverage: unreachable (a replay rustls refuses needs a forged ticket)
    }
    let watches = shared.quic.claim(stream.id());
    let (send, recv) = stream.split();
    let window = shared.config.initial_stream_window_size as usize;
    let mut stream = H3ServerStream::new(send, recv, window, gone, watches);
    // The call counts as open on its connection until its response is out.
    stream.hold_until_sent(open);
    let (mut head, ()) = request.into_parts();
    let Adapted::Call(stream) = adapt(shared.config.adapter.as_ref(), &mut head, stream) else {
        return;
    };
    // The client's address as of this call: a migrated or rebound
    // connection has moved since it was accepted.
    let info = ConnectInfo {
        remote: Some(shared.quic.remote_address()),
        ..shared.info
    };
    let Some((mut head, mut stream, content_type, deadline)) = prepare(
        head,
        stream,
        Malformed::AtOnce,
        info,
        shared.peer_certs.borrow().as_ref(),
        None,
        &shared.config,
    ) else {
        return;
    };
    // The server's call filter decides before the call goes anywhere.
    if let Err(status) = shared.routes.filter(None, &head) {
        refuse_call(head, stream, content_type, status, &shared.routes);
        return;
    }
    // Then the server's check says who sends it.
    if let Some(check) = &shared.routes.authenticate {
        let checked = shared
            .routes
            .authenticate(check, &mut head, &mut stream, deadline);
        if let Err(status) = checked.await {
            refuse_call(head, stream, content_type, status, &shared.routes);
            return;
        }
    }
    let routes = &shared.routes;
    let routed = routes.slot.route(&mut head, shared.steered);
    if let Routed::ReadMessage = routed {
        // The router reads the call's first message first.
        let (ahead, held) = match routes.read_message(&head, &mut stream, deadline).await {
            Ok(Some(read)) => read,
            // No service serves the path: answered as any such call.
            Ok(None) => {
                let routed = Routed::Placed(Placed::Run { hint: None });
                return serve_routed(routed, (head, stream, content_type, deadline), &shared).await;
            }
            Err(NotRead::Refused(status)) => {
                return refuse_call(head, stream, content_type, status, routes);
            }
            Err(NotRead::Gone) => return,
        };
        let routed = routes.slot.route_read(&mut head, &ahead, shared.steered);
        let stream = Primed {
            inner: stream,
            ahead: Some(ahead),
        };
        // The call counts its own bytes from here on (`CallState::preload`).
        drop(held);
        return serve_routed(routed, (head, stream, content_type, deadline), &shared).await;
    }
    serve_routed(routed, (head, stream, content_type, deadline), &shared).await;
}

/// Starts a call as `routed` says: here, or on its owner slot, relayed
/// there; or refuses it.
async fn serve_routed<S: ServerStream>(
    routed: Routed,
    (head, mut stream, content_type, deadline): (
        http::request::Parts,
        S,
        http::HeaderValue,
        Option<std::time::Instant>,
    ),
    shared: &Rc<Shared>,
) {
    // Slot routing: a call whose key another slot owns goes there. Its h3
    // stream isn't `Send`, so this slot keeps it and relays it to the
    // owner's stream.
    let routes = &shared.routes;
    let placed = match routed {
        Routed::Placed(placed) => placed,
        Routed::Reject(status) => {
            routes.slot.reject(&mut stream, &content_type, &status);
            return;
        }
        Routed::Bridge => {
            // An HTTP/3 stream can't leave this thread, so it can't cross.
            let status = crate::Status::unavailable("an HTTP/3 call can't cross a bridge");
            routes.slot.reject(&mut stream, &content_type, &status);
            return;
        }
        Routed::Resolve(resolve) => routes.slot.resolve(resolve, deadline).await,
        // coverage: unreachable (a router asks for the message once: `route_read` answers a second ask)
        Routed::ReadMessage => {
            let status =
                crate::Status::internal("the server's router asked for the request message twice");
            routes.slot.reject(&mut stream, &content_type, &status);
            return;
        }
    };
    let hint = match placed {
        Placed::Run { hint } => hint,
        Placed::Move(owner) => {
            let (relayed, end) = relay::pair();
            // What was read for the router goes with the call.
            let _ended = match stream.take_read_ahead() {
                None => routes
                    .slot
                    .hand_off(head, relayed, &content_type, deadline, owner),
                Some(ahead) => {
                    let relayed = Primed {
                        inner: relayed,
                        ahead: Some(ahead),
                    };
                    routes
                        .slot
                        .hand_off(head, relayed, &content_type, deadline, owner)
                }
            };
            relay::run(end, stream).await;
            return;
        }
    };
    start_call(
        head,
        Hinted::new(stream, hint),
        content_type,
        deadline,
        &shared.routes,
        CallSource {
            parent: None,
            socket: shared.socket.as_ref().map(SocketNode::counters_rc),
        },
        || (),
    );
}
