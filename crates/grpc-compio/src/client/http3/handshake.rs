use super::*;

/// Dials the endpoint over QUIC and starts HTTP/3 on the connection: at
/// `addresses` (else the endpoint's, resolved), racing them as over TCP; on
/// `port` when given (the one the server advertised), else on the
/// endpoint's. With `steer`, the connection is steered to that server slot:
/// its first Initial names the slot in its destination connection ID
/// (`transport::http3::cid`), which a server's reuseport program
/// routes to the slot. Slots past the layout's 65,536 aren't steered.
pub(crate) async fn connect(
    endpoint: &Endpoint,
    addresses: &[SocketAddr],
    port: Option<u16>,
    steer: Option<SlotId>,
) -> Result<Rc<dyn ClientTransport>, Status> {
    let uri = endpoint.uri();
    if !matches!(endpoint.target(), Target::Tcp) {
        return Err(unavailable(format!(
            "{uri}: HTTP/3 runs over UDP only, not Unix or in-process"
        )));
    }
    let tls = endpoint.tls().ok_or_else(|| {
        unavailable(format!(
            "{uri}: HTTP/3 needs a TLS config (Endpoint::tls_config)"
        ))
    })?;
    let server_name = tls.server_name().to_str().into_owned();
    let mut tls = tls.rustls_config(crate::transport::http3::ALPN);
    tls.enable_early_data = endpoint.early_data();
    let crypto = QuicClientConfig::try_from(tls)
        .map_err(|e| unavailable(format!("HTTP/3 TLS configuration: {e}")))?;
    let mut transport = TransportConfig::default();
    transport
        .stream_receive_window(VarInt::from_u32(endpoint.stream_window()))
        .receive_window(VarInt::from_u32(endpoint.connection_window()));
    let quic = endpoint.http3_quic();
    quic.apply(&mut transport);
    // QUIC closes a connection that is quiet for its idle timeout, which
    // would end quiet calls: ping often enough to keep it.
    let keep_alive = endpoint.keep_alive().map_or_else(
        || default_keep_alive(quic.idle_timeout),
        |keep_alive| keep_alive.interval,
    );
    // quinn arms its own timer for it: keep it within what timers take.
    transport.keep_alive_interval(Some(keep_alive.min(crate::util::LONGEST_TIMER)));
    let mut config = ClientConfig::new(Arc::new(crypto));
    config.transport_config(Arc::new(transport));
    steer_initial(&mut config, steer);

    let mut addrs = match addresses {
        [] => endpoint
            .resolve()
            .await
            .map_err(|e| unavailable(format!("resolve {uri}: {e}")))?,
        listed => listed.to_vec(),
    };
    if let Some(port) = port {
        addrs.iter_mut().for_each(|addr| addr.set_port(port));
    }
    // The addresses race with Happy Eyeballs, as over TCP: an address that
    // doesn't answer (nothing listens on UDP there, and nothing says so)
    // doesn't hold up the next. 0-RTT only with one address: an attempt in
    // early data is ready at once, so it would win the race whether the
    // address answers or not.
    let addrs = interleave_by(addrs, Family::of);
    let early_data = addrs.len() == 1 && endpoint.dial_early();
    let scheme = endpoint.scheme_value().cloned().unwrap_or(Scheme::HTTPS);
    let window = endpoint.stream_window() as usize;
    let header_limit = endpoint.header_limits().hard();
    let attempt = |addr: SocketAddr| {
        let (server_name, config, scheme) = (&server_name, config.clone(), scheme.clone());
        async move {
            let bind = endpoint.tcp_options().bind_address(addr);
            let (quic, connection, early) = dial(addr, bind, server_name, config, early_data)
                .await
                .map_err(|error| unavailable(format!("dial {uri} at {addr}: {error}")))?;
            let early = early.then(|| endpoint.early_turned_down());
            handshake(quic, connection, early, window, header_limit, scheme).await
        }
    };
    super::super::dial::race(&addrs, endpoint.happy_eyeballs_delay_value(), attempt)
        .await
        .map_err(|failed| {
            failed.unwrap_or_else(|| unavailable(format!("dial {uri}: no addresses")))
        })
}

pub(super) async fn dial(
    addr: SocketAddr,
    bind: Option<SocketAddr>,
    server_name: &str,
    config: ClientConfig,
    early_data: bool,
) -> Result<(compio::quic::Endpoint, compio::quic::Connection, bool), String> {
    // `grpc.client.connect`, as for TCP.
    #[cfg(compio_sim)]
    crate::rt::sim::fault::io_step(crate::rt::sim::fault::Site::ClientConnect)
        .await
        .map_err(|e| e.to_string())?;
    let local: SocketAddr = bind.unwrap_or_else(|| match addr {
        SocketAddr::V4(_) => (Ipv4Addr::UNSPECIFIED, 0).into(),
        SocketAddr::V6(_) => (Ipv6Addr::UNSPECIFIED, 0).into(),
    });
    let quic = compio::quic::Endpoint::client(local)
        .await
        .map_err(|e| e.to_string())?;
    let connecting = quic
        .connect(addr, server_name, Some(config))
        .map_err(|e| e.to_string())?;
    // With a resumable session and early data on, the connection takes
    // calls at once, in 0-RTT; else after the handshake.
    let connecting = if early_data {
        match connecting.into_0rtt() {
            Ok(connection) => return Ok((quic, connection, true)),
            Err(connecting) => connecting,
        }
    } else {
        connecting
    };
    let connection = connecting.await.map_err(|e| e.to_string())?;
    Ok((quic, connection, false))
}

pub(super) async fn handshake(
    quic: compio::quic::Endpoint,
    connection: compio::quic::Connection,
    // In 0-RTT: where to tell the endpoint if the server turns the early
    // data down.
    early: Option<Arc<AtomicBool>>,
    window: usize,
    header_limit: u32,
    scheme: Scheme,
) -> Result<Rc<dyn ClientTransport>, Status> {
    let (mut driver, send_request) = compio::quic::h3::client::builder()
        .max_field_section_size(u64::from(header_limit))
        // Gated: the driver polls the accept of the server's streams
        // whenever a call wakes it (see `GatedConnection`).
        .build::<_, _, Chunk>(GatedConnection::new(connection.clone()))
        .await
        .map_err(|e| unavailable(format!("http3 handshake: {e}")))?; // coverage: unreachable (race: the connection dies between QUIC and the h3 handshake)
    let ended = Rc::new(EndSignal::default());
    // In 0-RTT, the handshake goes on: its end tells whether the server
    // took the early data. If not, everything sent in it is lost, h3's own
    // streams included, so the connection ends and calls go to a new one.
    let early = early.map(|turned_down| {
        let early = Rc::new(Early::default());
        let (outcome, ended, connection) = (early.clone(), ended.clone(), connection.clone());
        rt::spawn(async move {
            // A connection that failed first took nothing either; it has
            // ended on its own.
            let outcome_of = connection.accepted_0rtt().await;
            let accepted = outcome_of.as_ref().is_ok_and(|accepted| *accepted);
            outcome.accepted.set(accepted);
            if outcome_of.is_ok() && !accepted {
                tracing::debug!("the server turned down HTTP/3 0-RTT early data");
                // The next dial doesn't try a session this server may not
                // resume either.
                turned_down.store(true, Ordering::Relaxed);
                ended.set();
            }
            outcome.done.set();
        })
        .detach();
        early
    });
    let calls = Rc::new(Calls::default());
    let guard = Ended(ended.clone());
    let draining = send_request.clone();
    let open_calls = calls.clone();
    let quic_connection = connection.clone();
    // The close on the wire outlives the `Http3`, and needs its endpoint.
    let endpoint = quic.clone();
    let driver = rt::spawn(async move {
        let _ended = guard;
        let _endpoint = endpoint;
        let ended = poll_fn(|cx| {
            if let Poll::Ready(error) = driver.poll_close(cx) {
                return Poll::Ready(End::Failed(error));
            }
            *open_calls.driver.borrow_mut() = Some(cx.waker().clone());
            if open_calls.closing.get() {
                return Poll::Ready(End::Closing);
            }
            // After the server's GOAWAY, the connection ends with its last
            // call, as gRPC clients drain.
            if draining.is_closing() && open_calls.count.get() == 0 {
                return Poll::Ready(End::Drained);
            }
            Poll::Pending
        })
        .await;
        match ended {
            End::Failed(error) => {
                if !error.is_h3_no_error() {
                    tracing::debug!(%error, "HTTP/3 client connection failed");
                }
                return;
            }
            End::Drained => {}
            End::Closing => {
                // On the wire, as for HTTP/2: each call resets its stream
                // as it wakes (RESET_STREAM and STOP_SENDING with
                // H3_REQUEST_CANCELLED), then GOAWAY, then the close.
                let reset = poll_fn(|cx| {
                    if driver.poll_close(cx).is_ready() || open_calls.live.get() == 0 {
                        return Poll::Ready(());
                    }
                    *open_calls.driver.borrow_mut() = Some(cx.waker().clone());
                    Poll::Pending
                });
                let _ = rt::timeout(CLOSE_GRACE, reset).await;
                if rt::timeout(CLOSE_GRACE, driver.shutdown(0)).await.is_ok() {
                    // A QUIC close discards what isn't sent yet: give the
                    // resets and GOAWAY the grace to go out, and the server
                    // the chance to close first.
                    let _ = rt::timeout(CLOSE_GRACE, driver.wait_idle()).await;
                } // coverage: unreachable (the call already ended)
            }
        }
        quic_connection.close(VarInt::from_u32(H3_NO_ERROR), b"");
    });
    Ok(Rc::new(Http3 {
        send_request,
        connection,
        _quic: quic,
        ended,
        calls,
        driver: RefCell::new(Some(driver)),
        early,
        window,
        scheme,
        #[cfg(compio_sim)]
        going_away: Cell::new(false),
    }))
}

/// Makes `config`'s connections start towards server slot `steer`: their
/// first Initial's destination connection ID names it.
pub(super) fn steer_initial(config: &mut ClientConfig, steer: Option<SlotId>) {
    if let Some(slot) = steer.and_then(|slot| u16::try_from(slot.get()).ok()) {
        config.initial_dst_cid_provider(Arc::new(move || cid::initial_dcid(slot)));
    }
}
