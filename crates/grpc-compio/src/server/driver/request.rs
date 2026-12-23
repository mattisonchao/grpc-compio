use super::*;

/// What a connection knows of the client, for each of its calls.
#[derive(Clone, Copy)]
pub(super) struct Peer<'a> {
    pub(super) info: ConnectInfo,
    pub(super) certs: Option<&'a PeerCerts>,
    /// What the handshaker added for every request on the connection.
    pub(super) extensions: Option<&'a http::Extensions>,
    /// The connection in channelz, when the server reports to it.
    pub(super) socket: Option<&'a Rc<SocketCounters>>,
    /// The connection's call filter, from its gate.
    pub(super) filter: Option<&'a dyn CallFilter>,
    /// The `SETTINGS_MAX_HEADER_LIST_SIZE` the client announced.
    pub(super) header_limit: &'a Cell<Option<u32>>,
    /// The slot the connection is steered to (`CONNECT slot-K`), if any:
    /// calls whose key that slot owns need no owner-slot hint.
    pub(super) steered: Option<SlotId>,
}

/// A request that passed its checks, ready to start: now, or once its
/// connection has room.
pub(super) struct Checked {
    pub(super) head: http::request::Parts,
    pub(super) stream: AdaptedStream<H2ServerStream>,
    pub(super) content_type: http::HeaderValue,
    pub(super) deadline: Option<Instant>,
    /// Counts it waiting on the slot while it waits.
    pub(super) waiting: Option<Waiting>,
}

impl Checked {
    /// Answers the call with `status` without running it.
    pub(super) fn refuse(self, status: Status, routes: &Rc<SlotRoutes>) {
        refuse_call(self.head, self.stream, self.content_type, status, routes);
    }
}

/// Checks a request that arrived on an HTTP/2 connection: its head, then
/// the call filters. `None` when it was refused, its answer already sent.
pub(super) fn check_request(
    request: Request<RecvStream>,
    respond: SendResponse<Chunk>,
    peer: Peer<'_>,
    routes: &Rc<SlotRoutes>,
    config: &Config,
) -> Option<Checked> {
    let (mut head, body) = request.into_parts();
    let stream = H2ServerStream::new(body, respond)
        .advertise(config.alt_svc.clone())
        .with_peer_header_limit(peer.header_limit.get())
        .shared_across_slots(routes.slot.hands_off());
    let Adapted::Call(stream) = adapt(config.adapter.as_ref(), &mut head, stream) else {
        return None;
    };
    let (head, stream, content_type, deadline) = prepare(
        head,
        stream,
        Malformed::Tarpit,
        peer.info,
        peer.certs,
        peer.extensions,
        config,
    )?;
    // The call filters decide before the call goes anywhere.
    if let Err(status) = routes.filter(peer.filter, &head) {
        refuse_call(head, stream, content_type, status, routes);
        return None;
    }
    Some(Checked {
        head,
        stream,
        content_type,
        deadline,
        waiting: None,
    })
}

/// Starts the call of a checked request, once the server's check of who
/// sends it, if it has one, lets it through. `open` marks it open on the
/// connection until it ends.
pub(super) fn serve_request<G: 'static>(
    checked: Checked,
    peer: Peer<'_>,
    routes: &Rc<SlotRoutes>,
    open: impl FnOnce() -> G,
) {
    let Checked {
        mut head,
        mut stream,
        content_type,
        deadline,
        waiting,
    } = checked;
    // It runs (or is answered) now: it waits no more.
    drop(waiting);
    let Some(check) = routes.authenticate.clone() else {
        let call = (head, stream, content_type, deadline);
        return route_request(call, peer.steered, peer.socket, routes, open);
    };
    // The call is open on its connection while the check waits.
    let open = open();
    let (steered, socket) = (peer.steered, peer.socket.cloned());
    let routes = routes.clone();
    let task = async move {
        let checked = routes.authenticate(&check, &mut head, &mut stream, deadline);
        if let Err(status) = checked.await {
            return refuse_call(head, stream, content_type, status, &routes);
        }
        let call = (head, stream, content_type, deadline);
        route_request(call, steered, socket.as_ref(), &routes, || open);
    };
    rt::spawn(task.instrument(tracing::Span::current())).detach();
}

/// Starts a call: here, or on the slot that owns its route key, once the
/// router has read the call's first message if it asks for it. `steered`
/// and `socket` are its connection's, as in [`Peer`].
fn route_request<G: 'static>(
    (mut head, stream, content_type, deadline): CallParts,
    steered: Option<SlotId>,
    socket: Option<&Rc<SocketCounters>>,
    routes: &Rc<SlotRoutes>,
    open: impl FnOnce() -> G,
) {
    let routed = routes.slot.route(&mut head, steered);
    if let Routed::ReadMessage = routed {
        // The router reads the call's first message first: the call is
        // open on its connection meanwhile.
        let open = open();
        let (routes, socket) = (routes.clone(), socket.cloned());
        let call = (head, stream, content_type, deadline);
        let task = read_then_serve(call, steered, socket, routes, open);
        rt::spawn(task.instrument(tracing::Span::current())).detach();
        return;
    }
    let call = (head, stream, content_type, deadline);
    serve_routed(routed, call, socket, routes, open);
}

/// Starts a call as `routed` says: here, on its owner slot, across the
/// bridge, or refused.
fn serve_routed<S: ServerStream + Send, G: 'static>(
    routed: Routed,
    (head, mut stream, content_type, deadline): CallParts<S>,
    socket: Option<&Rc<SocketCounters>>,
    routes: &Rc<SlotRoutes>,
    open: impl FnOnce() -> G,
) {
    let placed = match routed {
        Routed::Placed(placed) => placed,
        Routed::Reject(status) => {
            routes.slot.reject(&mut stream, &content_type, &status);
            return;
        }
        Routed::Bridge => {
            // The call runs at the bridge's other end, but its stream is
            // open on this connection until it ends there.
            let stop = routes.stop.watch();
            if let Some(ended) = routes
                .slot
                .bridge_off(head, stream, &content_type, deadline, stop)
            {
                let open = open();
                rt::spawn(async move {
                    ended.await;
                    drop(open);
                })
                .detach();
            }
            return;
        }
        Routed::Forward(forward) => {
            // The call runs at another server, but its stream is open on
            // this connection, which relays it, until it ends there.
            let open = open();
            let stop = routes.stop.watch();
            let task = async move {
                forward
                    .run(head, stream, &content_type, deadline, stop)
                    .await;
                drop(open);
            };
            rt::spawn(task.instrument(tracing::Span::current())).detach();
            return;
        }
        Routed::Resolve(resolve) => {
            // The call is open on its connection while the placement
            // answers, then runs as any other.
            let open = open();
            let (routes, socket) = (routes.clone(), socket.cloned());
            let task = async move {
                let placed = routes.slot.resolve(resolve, deadline).await;
                let from = CallSource {
                    parent: None,
                    socket: socket.as_ref(),
                };
                let call = (head, stream, content_type, deadline);
                place_call(placed, call, &routes, from, || open);
            };
            rt::spawn(task.instrument(tracing::Span::current())).detach();
            return;
        }
        // coverage: unreachable (a router asks for the message once: `route_read` answers a second ask)
        Routed::ReadMessage => {
            let status =
                Status::internal("the server's router asked for the request message twice");
            routes.slot.reject(&mut stream, &content_type, &status);
            return;
        }
    };
    let from = CallSource {
        parent: None,
        socket,
    };
    place_call(
        placed,
        (head, stream, content_type, deadline),
        routes,
        from,
        open,
    );
}

/// Reads a call's first request message for its router
/// (`Route::ReadMessage`), routes it again with it, and starts it.
/// `open` holds the call open on its connection.
async fn read_then_serve<G: 'static>(
    (mut head, mut stream, content_type, deadline): CallParts,
    steered: Option<SlotId>,
    socket: Option<Rc<SocketCounters>>,
    routes: Rc<SlotRoutes>,
    open: G,
) {
    let (ahead, held) = match routes.read_message(&head, &mut stream, deadline).await {
        Ok(Some(read)) => read,
        // No service serves the path: answered as any such call.
        Ok(None) => {
            let routed = Routed::Placed(Placed::Run { hint: None });
            let call = (head, stream, content_type, deadline);
            serve_routed(routed, call, socket.as_ref(), &routes, || open);
            return;
        }
        Err(NotRead::Refused(status)) => {
            refuse_call(head, stream, content_type, status, &routes);
            return;
        }
        Err(NotRead::Gone) => return,
    };
    let routed = routes.slot.route_read(&mut head, &ahead, steered);
    let stream = Primed {
        inner: stream,
        ahead: Some(ahead),
    };
    let call = (head, stream, content_type, deadline);
    // What was read stays on this slot's budget until the call is placed.
    let placed = match routed {
        Routed::Placed(placed) => placed,
        Routed::Resolve(resolve) => routes.slot.resolve(resolve, deadline).await,
        routed => {
            drop(held);
            return serve_routed(routed, call, socket.as_ref(), &routes, || open);
        }
    };
    // The call counts its own bytes from here on (`CallState::preload`),
    // here or on its owner slot.
    drop(held);
    let from = CallSource {
        parent: None,
        socket: socket.as_ref(),
    };
    place_call(placed, call, &routes, from, || open);
}

/// A call's head, stream, response content type and deadline.
pub(super) type CallParts<S = AdaptedStream<H2ServerStream>> =
    (http::request::Parts, S, http::HeaderValue, Option<Instant>);

/// Starts a call where `placed` says: here, or on its owner slot.
pub(super) fn place_call<S: ServerStream + Send, G: 'static>(
    placed: Placed,
    (head, stream, content_type, deadline): CallParts<S>,
    routes: &Rc<SlotRoutes>,
    from: CallSource<'_>,
    open: impl FnOnce() -> G,
) {
    match placed {
        Placed::Run { hint } => {
            let stream = Hinted::new(stream, hint);
            start_call(head, stream, content_type, deadline, routes, from, open);
        }
        Placed::Move(owner) => {
            // The call runs on its owner slot, but its stream is open on
            // this connection until it ends there.
            let ended = routes
                .slot
                .hand_off(head, stream, &content_type, deadline, owner);
            let open = open();
            rt::spawn(async move {
                ended.await;
                drop(open);
            })
            .detach();
        }
    }
}
