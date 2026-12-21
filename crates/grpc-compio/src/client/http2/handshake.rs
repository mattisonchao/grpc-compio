use super::*;

impl Http2 {
    /// Starts HTTP/2 on `io` with `endpoint`'s settings. `peer` is who
    /// `io` is connected to, as far as known. The connection's task runs in
    /// the current span.
    pub(crate) async fn handshake<I>(
        io: I,
        endpoint: &Endpoint,
        peer: Peer,
    ) -> Result<Rc<Self>, Status>
    where
        I: AsyncRead + AsyncWrite + Unpin + 'static,
    {
        let limits = endpoint.header_limits();
        let theirs = PeerSettings::new(Direction::ToClient, endpoint.encoder_header_table_size());
        let ours = PeerSettings::new(Direction::ToServer, None)
            .announcing(limits.h2_limit(), limits.hard());
        // The server's GOAWAY, seen on the raw bytes as it comes (#205).
        let ended = Rc::new(EndSignal::default());
        let (io, goaway_seen) = GoAwayWatch::new(io, ended.clone());
        let (io, last_read) = TrackedIo::new(io, theirs, ours);
        let has_read = io.has_read();
        let server_header_limit = io.max_header_list_size();
        let bytes_read = io.bytes_read();
        // Adaptive windows start at the configured sizes and only grow.
        let (stream_window, connection_window) =
            (endpoint.stream_window(), endpoint.connection_window());
        let mut bdp = endpoint.adaptive_window().then(|| Bdp::new(stream_window));
        let mut builder = h2::client::Builder::new();
        builder
            // gRPC has no use for server push; as gRPC C++ and tonic, say so.
            .enable_push(false)
            .initial_window_size(stream_window)
            .initial_connection_window_size(connection_window)
            // A burst of small messages within the window is no attack.
            .data_frame_budget(crate::transport::small_data_frame_budget(connection_window))
            .max_header_list_size(limits.h2_limit());
        if let Some(size) = endpoint.max_frame_size_value() {
            builder.max_frame_size(size);
        }
        if let Some(max) = endpoint.max_local_error_reset_streams_value() {
            builder.max_local_error_reset_streams(Some(max));
        }
        if let Some(size) = endpoint.header_table_size_value() {
            builder.header_table_size(size);
        }
        let (send, mut connection) = builder.handshake::<_, Chunk>(io).await.map_err(|e| {
            tracing::debug!(error = %e, "HTTP/2 handshake failed");
            connection_error(format!("http2 handshake: {e}"))
        })?;
        let pings = Rc::new(Pings {
            ping: RefCell::new(connection.ping_pong()),
            ..Pings::default()
        });
        let span = Span::current();
        let noted = Rc::new(Noted::default());
        // Set once the server's preface (its SETTINGS frame) arrives: bytes
        // that are not HTTP/2, such as a TLS alert, do not count.
        let spoke = Rc::new(EndSignal::default());
        // Set once the client lets go of the connection: the task is
        // detached, so h2 can still send what it has (a GOAWAY, resets) and
        // shut the socket down, for at most CLOSE_GRACE. Dropping the task
        // instead would close the socket with that unsent.
        let let_go = Rc::new(EndSignal::default());
        {
            let guard = Ended(ended.clone());
            let noted = noted.clone();
            let spoke = spoke.clone();
            let pings = pings.clone();
            let let_go = let_go.clone();
            rt::spawn(
                async move {
                    let _ended = guard;
                    let mut grace = None;
                    let result = poll_fn(|cx| {
                        if let_go.poll_set(cx).is_ready() {
                            let grace =
                                grace.get_or_insert_with(|| Box::pin(rt::sleep(CLOSE_GRACE)));
                            if grace.as_mut().poll(cx).is_ready() {
                                return Poll::Ready(None);
                            }
                        }
                        let polled = Pin::new(&mut connection).poll(cx);
                        pings_step(
                            &pings,
                            bdp.as_mut(),
                            &bytes_read,
                            connection_window,
                            &mut connection,
                            cx,
                        );
                        if has_read.get() && !spoke.is_set() {
                            spoke.set();
                        }
                        let limit = connection.max_concurrent_send_streams();
                        noted
                            .limit
                            .set((limit < u32::MAX as usize).then_some(limit as u32));
                        polled.map(Some)
                    })
                    .await;
                    let Some(result) = result else {
                        tracing::debug!(
                            reason = "let go of, and not closed within the grace",
                            "connection closed"
                        );
                        return;
                    };
                    match result {
                        // While the client holds the connection, h2 ends it
                        // cleanly only after the server's GOAWAY (NO_ERROR).
                        Ok(()) => {
                            if !let_go.is_set() && noted.goaway.get().is_none() {
                                noted.goaway.set(Some(u32::from(Reason::NO_ERROR)));
                            }
                            tracing::debug!(reason = ?Reason::NO_ERROR, "received GOAWAY");
                            tracing::debug!(
                                reason = "the server closed it after GOAWAY",
                                "connection closed"
                            );
                        }
                        Err(error) => {
                            if let Some(io) = error.get_io() {
                                noted.io_error.set(Some(io.kind()));
                            }
                            if error.is_go_away() && error.is_remote() {
                                noted.goaway.set(error.reason().map(u32::from));
                            }
                            if error.is_go_away()
                                && error.reason() == Some(Reason::ENHANCE_YOUR_CALM)
                            {
                                noted.too_many_pings.set(true);
                            }
                            if let Some(reason) = error.reason()
                                && error.is_go_away()
                                && error.is_remote()
                            {
                                tracing::debug!(?reason, "received GOAWAY");
                            }
                            tracing::debug!(reason = %error, "connection closed");
                        }
                    }
                }
                .instrument(span.clone()),
            )
            .detach();
        };
        let http2 = Rc::new(Http2 {
            send: RefCell::new(Some(send)),
            closing: Cell::new(false),
            call_wakers: RefCell::new(BTreeMap::new()),
            next_call: Cell::new(0),
            peer,
            ended,
            noted,
            last_read,
            calls: Cell::new(0),
            frames_sent: Cell::new(0),
            going_away: Cell::new(false),
            goaway_seen,
            closed: RefCell::new(None),
            pings,
            let_go,
            target: endpoint.uri().clone(),
            span,
            #[cfg(feature = "http3")]
            discovery: endpoint.discovery_key(),
            #[cfg(not(feature = "http3"))]
            discovery: None,
            moving: Cell::new(false),
            server_header_limit,
        });
        // As gRPC, the connection is up only once the server has spoken: one
        // that closes before (not an HTTP/2 server, or one shedding load) is
        // a failed dial, which backs off. The dial's timeout bounds the wait.
        poll_fn(|cx| {
            if spoke.poll_set(cx).is_ready() {
                return Poll::Ready(Ok(()));
            }
            if http2.ended.poll_set(cx).is_ready() {
                tracing::debug!(
                    error = "the connection closed before the server's preface",
                    "HTTP/2 handshake failed"
                );
                return Poll::Ready(Err(connection_error(
                    "the connection closed before the server's HTTP/2 preface".into(),
                )));
            }
            Poll::Pending
        })
        .await?;
        tracing::debug!("HTTP/2 handshake done");
        Ok(http2)
    }
}

/// In the connection's task, after each poll of the connection: takes the
/// ACK of the ping out (for keep-alive, the BDP estimator or both), grows
/// the windows when the estimate says so, and starts a BDP ping when data
/// came and no ping is out.
pub(super) fn pings_step<T>(
    pings: &Pings,
    bdp: Option<&mut Bdp>,
    bytes_read: &Cell<u64>,
    connection_window: u32,
    connection: &mut h2::client::Connection<T, Chunk>,
    cx: &mut Context<'_>,
) where
    T: AsyncRead + AsyncWrite + Unpin,
{
    let now = rt::now();
    let mut bdp = bdp;
    if pings.poll_ack(cx) {
        if pings.bdp_out.replace(false)
            && let Some(window) = bdp.as_mut().and_then(|b| b.on_pong(now))
        {
            tracing::trace!(window, "growing the HTTP/2 windows");
            if window > connection_window {
                connection.set_target_window_size(window);
            }
        }
        if pings.keepalive_out.replace(false) {
            pings.keepalive_acked.set(true);
            #[cfg(compio_sim)]
            {
                use crate::rt::sim::timing::{PingKind, Side, ping};
                ping(Side::Client, PingKind::Acked);
            }
            if let Some(waker) = pings.keepalive_waker.take() {
                waker.wake();
            }
        }
    }
    // The streams' window goes out as SETTINGS, one change at a time.
    if let Some(bdp) = bdp.as_mut()
        && let Some(window) = bdp.unsettled()
        && connection.set_initial_window_size(window).is_ok()
    {
        bdp.settled();
    }
    if let Some(bdp) = bdp
        && bdp.on_read(bytes_read.get(), now, !pings.out())
    {
        if pings.send() {
            pings.bdp_out.set(true);
            // Register for its ACK.
            pings.poll_ack(cx);
        } else {
            bdp.cancel();
        }
    }
}
