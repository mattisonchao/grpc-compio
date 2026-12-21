//! The drivers of the server's owners over HTTP/2: they wait on I/O,
//! timers and commands, feed what happened to the state machines of
//! [`owner`](super::owner), and carry out the actions those answer with.

use std::cell::Cell;
use std::future::{Future, poll_fn};
use std::io;
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;
use std::time::{Duration, Instant};

use h2::RecvStream;
use h2::server::SendResponse;
use http::Request;
use tokio::io::{AsyncRead, AsyncWrite};
use tracing::Instrument;

use super::adapter::{Adapted, AdaptedStream, adapt};
use super::builder::{
    CallSource, Config, CoreRoutes, Malformed, PeerCerts, prepare, refuse_call, start_call,
};
use super::commands::{CommandSender, Commands};
use super::conn::Conn;
use super::gate::TlsChoice;
use super::gate::{Admission, CallFilter, DrainInner, IncomingConnection};
use super::http2::H2ServerStream;
use super::incoming::Accepted;
use super::linger;
use super::listener::Listener;
use super::load::Waiting;
use super::owner::connection::{self as conn, ConnState, KeepAlive, Limits, PingPolicy};
use super::owner::core::{self as core, ConnId, CoreState};
use super::owner::queue::{CallQueue, Offer};
use super::ping_watch::PingWatch;
use super::shutdown::{Shutdown, Watch};
use super::steering::{self, Steered};
use super::stream::ServerStream;
use crate::channelz::{Security, SocketNode};
use crate::codec::Chunk;
use crate::credentials::AuthInfo;
use crate::request::ConnectInfo;
use crate::routing::{Core, CoreId, Gauge};
use crate::server::redirect::{Arrival, HandedOff, Hinted, Moving, Parcel, Placed, Routed};
use crate::service::OverloadEvent;
use crate::transport::BoxedIo;
use crate::transport::Error;
use crate::transport::bdp::Bdp;
use crate::transport::io::TrackedIo;
use crate::transport::peer_settings::{Direction, PeerSettings};
use crate::{Status, rt};

/// What other tasks tell a core's driver.
// Parcels are moved once through the queue; boxing them would cost an
// allocation per handed call.
#[allow(clippy::large_enum_variant)]
enum CoreCommand {
    /// A connection's task ended.
    Ended(ConnId),
    /// Another core handed over a call.
    Handed(Parcel),
    /// Another core accepted a connection steered to this one.
    Steered(Accepted),
}

/// Serves the connections `listener` accepts until `signal` completes and
/// they have all ended. The listener closes as the shutdown starts. The
/// signal may give the shutdown a grace, overriding the server's.
pub(super) async fn run_core(
    listener: Listener,
    signal: impl Future<Output = Option<Duration>>,
    routes: Rc<CoreRoutes>,
    config: Rc<Config>,
) -> Result<(), Error> {
    let commands = Commands::new();
    // Takes calls other cores hand to this one, until serving ends.
    let _handed = {
        let sender = commands.sender();
        routes
            .core
            .serve(move |parcel| sender.send(CoreCommand::Handed(parcel)))?
    };
    // Takes the connections other cores steer to this one.
    let _steered = routes.core.steering().map(|core| {
        let sender = commands.sender();
        steering::serve(core, move |accepted| {
            sender.send(CoreCommand::Steered(accepted));
        })
    });
    let mut state = CoreState::new().with_max_connections(config.max_connections);
    // Tells every connection to GOAWAY.
    let goaway = Shutdown::default();
    let mut signal = pin!(signal);
    let mut signalled = false;
    let mut listener = Some(Rc::new(listener));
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
    // Serves a connection the core state machine registered as `id`.
    let spawn = |accepted: Accepted, steered: Option<CoreId>, id: ConnId| {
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
        // Counted on the core while the connection is served.
        let counted = routes.core.open(Gauge::Connections);
        let task = async move {
            let _counted = counted;
            task.await
        };
        rt::spawn(task.instrument(span)).detach();
    };
    let refuse = |accepted: &Accepted| {
        tracing::debug!(
            peer = accepted.info.remote.map(display),
            "connection refused: the core serves its most connections",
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
            if !signalled && let Poll::Ready(grace) = signal.as_mut().poll(cx) {
                signalled = true;
                progressed = true;
                // Noted before the connections hear of the shutdown.
                let grace = grace.or(config.shutdown_grace);
                routes.stop.start(grace);
                state.handle(core::Event::ShutdownRequested, now, &mut actions);
                if let Some(grace) = grace {
                    state.handle(core::Event::ShutdownGrace(grace), now, &mut actions);
                }
            }
            if commands.poll_drain(cx, &mut received).is_ready() {
                progressed = true;
                for command in received.drain(..) {
                    match command {
                        CoreCommand::Ended(id) => {
                            state.handle(core::Event::ConnectionEnded(id), now, &mut actions);
                        }
                        CoreCommand::Handed(parcel) => {
                            state.handle(core::Event::Handed, now, &mut actions);
                            // The action is this parcel's.
                            if let Some(core::Action::StartHanded) = actions.pop() {
                                start_handed(parcel, &routes);
                            } // coverage: unreachable (race: a handed call meets a core that has already finished)
                        }
                        CoreCommand::Steered(accepted) => {
                            // Counted and served as if this core accepted it.
                            let steered = routes.core.steering().map(Core::id);
                            state.handle(core::Event::Accepted, now, &mut actions);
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
                        state.handle(core::Event::IncomingEnded, now, &mut actions);
                    }
                    Ok(Some(accepted)) => {
                        state.handle(core::Event::Accepted, now, &mut actions);
                        serve_accepted(accepted, None, &mut actions, &spawn, &refuse);
                    }
                    Err(error) => {
                        let temporary = is_temporary(&error);
                        if temporary {
                            tracing::debug!(%error, "accept failed, retrying");
                        } else {
                            failure = Some(error);
                        }
                        state.handle(core::Event::AcceptFailed { temporary }, now, &mut actions);
                    }
                }
            }
            if let Some(sleeping) = timer.as_mut().as_pin_mut()
                && sleeping.poll(cx).is_ready()
            {
                timer.set(None);
                armed = None;
                progressed = true;
                state.handle(core::Event::Timer, now, &mut actions);
            }
            for action in actions.drain(..) {
                match action {
                    core::Action::GoAwayAll => {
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
                        } // coverage: unreachable (race: a handed call meets a core that has already finished)
                        goaway.fire();
                    }
                    core::Action::CancelCalls => {
                        tracing::debug!("the shutdown's grace passed: cancelling the calls");
                        routes.stop.cancel();
                    }
                    core::Action::Finish => return Poll::Ready(()),
                    // Spawn and StartHanded are handled with their events;
                    // dropping a refused parcel or connection answers it.
                    core::Action::Spawn(_)
                    | core::Action::Reject
                    | core::Action::Refuse
                    | core::Action::StartHanded
                    | core::Action::RefuseHanded => {} // coverage: unreachable (race: a handed call meets a core that has already finished)
                }
            }
            if state.wants_accept() && accept.is_none() {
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

/// How long a stopped listener's pending accept gets to end: the kernel
/// ends it at once, so this only bounds a misbehaving platform. If it runs
/// out, the accept is dropped: the old cancel, with its possible leak of a
/// connection the kernel had just accepted.
const ACCEPT_END: Duration = Duration::from_secs(1);

/// How long the calls cancelled when a shutdown's grace passed have to get
/// their resets out before their connection is closed regardless.
const CANCEL_MARGIN: Duration = Duration::from_secs(1);

/// How long a connection told to shut down may stay open: the shutdown's
/// grace and the margin after it, when it has a grace.
fn close_limit(routes: &CoreRoutes) -> Option<Duration> {
    routes.stop.grace().map(|grace| grace + CANCEL_MARGIN)
}

/// Tells the core a connection's task ended, however it ended.
struct EndedGuard(ConnId, CommandSender<CoreCommand>);

impl Drop for EndedGuard {
    fn drop(&mut self) {
        self.1.send(CoreCommand::Ended(self.0));
    }
}

/// Carries out the core state machine's answer to a new connection, the
/// last of `actions`: `spawn` it (with the core it is steered to, if any),
/// `refuse` it, or drop it.
fn serve_accepted(
    accepted: Accepted,
    steered: Option<CoreId>,
    actions: &mut Vec<core::Action>,
    spawn: &impl Fn(Accepted, Option<CoreId>, ConnId),
    refuse: &impl Fn(&Accepted),
) {
    match actions.last().copied() {
        Some(core::Action::Refuse) => {
            actions.pop();
            // Dropping the stream closes it.
            refuse(&accepted);
        }
        Some(core::Action::Spawn(id)) => {
            actions.pop();
            spawn(accepted, steered, id);
        }
        // Rejected (the server is shutting down): dropping it closes it.
        _ => {} // coverage: unreachable (race: an accept the server rejects while it shuts down)
    }
}

/// One accept on `listener`, owning its handle so the driver can close the
/// listener while the future is pinned.
fn accept_on(
    listener: Option<&Rc<Listener>>,
) -> Option<impl Future<Output = io::Result<Option<Accepted>>> + use<>> {
    let listener = listener?.clone();
    Some(async move {
        // `grpc.server.accept`: under compio-sim a fault rule can fail the
        // accept, leaving the connection waiting for the next one.
        #[cfg(compio_sim)]
        crate::rt::sim::fault::io_step(crate::rt::sim::fault::Site::ServerAccept).await?;
        listener.accept().await
    })
}

fn timer_at(deadline: Option<Instant>) -> Option<impl Future<Output = ()>> {
    deadline.map(rt::sleep_until)
}

/// Whether an accept failure clears up by itself: the connection went away
/// before it was taken, or the process ran out of descriptors for a moment.
fn is_temporary(error: &io::Error) -> bool {
    use io::ErrorKind::*;
    let gone_before_taken = matches!(
        error.kind(),
        Interrupted | WouldBlock | ConnectionAborted | ConnectionReset | TimedOut
    );
    #[cfg(unix)]
    let out_of_descriptors = matches!(error.raw_os_error(), Some(libc::EMFILE | libc::ENFILE));
    #[cfg(not(unix))]
    let out_of_descriptors = false;
    gone_before_taken || out_of_descriptors
}

/// Starts a call another core handed over: here, or sends it on.
pub(super) fn start_handed(parcel: Parcel, routes: &Rc<CoreRoutes>) {
    match routes.core.receive(parcel) {
        Arrival::Run(call, hint) => run_handed(call, hint, routes),
        Arrival::Gone => {}
        Arrival::Resolve(parcel, resolve) => {
            let routes = routes.clone();
            rt::spawn(async move {
                if let Arrival::Run(call, hint) =
                    routes.core.receive_resolved(parcel, resolve).await
                {
                    run_handed(call, hint, &routes);
                } // coverage: unreachable (race: an accept meets a core that has taken the listener back)
            })
            .detach();
        }
    }
}

/// Runs a handed call on this core.
fn run_handed(mut call: Moving, hint: Option<CoreId>, routes: &Rc<CoreRoutes>) {
    let ended = call.ended;
    call.head.extensions.insert(HandedOff);
    start_call(
        call.head,
        Hinted::new(call.stream, hint),
        call.content_type,
        call.deadline,
        routes,
        CallSource {
            parent: Some(&call.span),
            socket: None,
        },
        || ended,
    );
}

/// What a connection gets from the server's [`ConnectionGate`]: a filter
/// for its calls and a drain signal.
#[derive(Clone, Default)]
struct PerConnection {
    filter: Option<Rc<dyn CallFilter>>,
    drain: Option<Rc<DrainInner>>,
    /// The core the connection is steered to (`CONNECT core-K`), if any.
    steered: Option<CoreId>,
    /// Whether TLS (ALPN) settled on HTTP/1.1: `None` when it didn't say.
    #[cfg(feature = "http1")]
    alpn_http1: Option<bool>,
}

/// The task of one accepted connection: CONNECT steering when the server
/// routes calls, then TLS when configured, then HTTP/2. `steered`: another
/// core already steered it here. `ended` tells the core when the task is
/// over.
async fn connection_task(
    accepted: Accepted,
    steered: Option<CoreId>,
    routes: Rc<CoreRoutes>,
    config: Rc<Config>,
    goaway: Watch,
    ended: EndedGuard,
) {
    let _ended = ended;
    tracing::debug!(steered = steered.map(display), "connection accepted");
    // compio-sim's RPC faults (`rt::sim::fault`): the connection is closed,
    // held without a word, delayed, or told to go away once HTTP/2 starts.
    #[cfg(compio_sim)]
    let (goaway, _core_goaway) = {
        use crate::rt::sim::fault::{self, Act};
        match fault::server_connection() {
            None | Some(Act::Fail(_)) => (goaway, None),
            Some(Act::Reset(_)) => return,
            Some(Act::Wait(None)) => {
                let _held = accepted;
                goaway.until(std::future::pending::<()>()).await;
                return;
            }
            Some(Act::Wait(Some(delay))) => {
                if goaway.until(rt::sleep(delay)).await.is_none() {
                    return;
                }
                (goaway, None)
            }
            Some(Act::GoAway) => {
                // The core's watch stays, so its drain counts this connection.
                let gone = Shutdown::default();
                let fired = gone.watch();
                gone.fire();
                (fired, Some(goaway))
            }
        }
    };
    let is_local = accepted.is_local();
    let Accepted {
        conn: stream,
        mut info,
        custom,
    } = accepted;
    // Only TCP connections the server accepted itself are steered.
    let (mut stream, steered) = match (stream, routes.core.steering()) {
        (Conn::Tcp(tcp), Some(core)) if steered.is_none() && !custom => {
            match steering::steer(tcp, core, &goaway).await {
                Steered::Here(stream, steered) => (stream, steered),
                Steered::Gone => return,
            }
        }
        (stream, _) => (stream, steered),
    };
    // Counted once, by the core that serves it (gRFC A80).
    if let Conn::Tcp(tcp) = &mut stream {
        crate::transport::tcp_metrics::observe(tcp, &config.metrics);
    }
    if config.local_only {
        if !is_local {
            tracing::debug!(remote = ?info.remote, "refused: local credentials need a local peer");
            return;
        }
        info.auth = AuthInfo::local(info.remote.is_some());
    }
    let admission = match &config.gate {
        Some(gate) => gate.0.admit(&IncomingConnection::of(&info)),
        None => Admission::default(),
    };
    if admission.refused {
        tracing::debug!(remote = ?info.remote, "refused by the connection gate");
        return;
    }
    #[cfg_attr(not(all(feature = "tls", feature = "http1")), allow(unused_mut))]
    let mut conn = PerConnection {
        filter: admission.filter,
        drain: admission.drain,
        steered,
        #[cfg(feature = "http1")]
        alpn_http1: None,
    };
    // The handshaker secures what the gate leaves to the server.
    let handshake = matches!(admission.tls, TlsChoice::Server);
    #[cfg(feature = "tls")]
    let tls = match admission.tls {
        TlsChoice::Server => config.tls.clone(),
        TlsChoice::Plaintext => None,
        TlsChoice::Tls(tls) => Some(tls.0),
    };
    #[cfg(not(feature = "tls"))]
    let _ = admission.tls;
    #[cfg(feature = "tls")]
    if let Some(tls) = tls {
        info.auth = AuthInfo::TLS;
        let accept = async {
            #[cfg(feature = "http1")]
            if config.accept_http1 {
                return tls.accept_with_http1(stream).await;
            }
            let (io, certs) = tls.accept(stream).await?;
            Ok::<_, io::Error>((io, certs, None))
        };
        let handshake = rt::timeout(tls.timeout(), accept);
        use crate::metrics::SERVER_TLS_HANDSHAKES;
        use crate::transport::tls::telemetry;
        // Each handshake that ends is counted (gRFC A118); one the server
        // gave up on as it shut down is not.
        let count = |result: &str, resumed: &str| {
            config
                .metrics
                .add_counter(&SERVER_TLS_HANDSHAKES, 1, &[result], &[resumed]);
        };
        let full = telemetry::resumption(None);
        let (io, certs, alpn_http1) = match goaway.until(handshake).await {
            None => {
                tracing::debug!(reason = "the server is shutting down", "connection closed");
                return;
            }
            Some(Ok(Ok(accepted))) => {
                tracing::debug!("TLS handshake done");
                count(telemetry::SUCCESS, accepted.0.resumption());
                accepted
            }
            Some(Ok(Err(error))) => {
                // A scanner or a broken client: not the server's problem,
                // so not a warning.
                tracing::debug!(%error, "TLS handshake failed");
                count(telemetry::result_of(&error), full);
                return;
            }
            Some(Err(_)) => {
                tracing::debug!("no TLS handshake in time");
                count(telemetry::HANDSHAKE_TIMEOUT, full);
                return;
            }
        };
        #[cfg(feature = "http1")]
        {
            conn.alpn_http1 = alpn_http1;
        }
        #[cfg(not(feature = "http1"))]
        let _: Option<bool> = alpn_http1;
        let security = Some(io.security());
        return run_connection(
            io,
            info,
            Secured {
                certs,
                extensions: None,
            },
            security,
            conn,
            routes,
            config,
            goaway,
        )
        .await;
    }
    if let Some(handshaker) = config.handshaker.as_ref().filter(|_| handshake) {
        info.auth = handshaker.auth_info();
        let handshaker = handshaker.get();
        let peer = IncomingConnection::of(&info);
        let handshake = rt::timeout(
            config.handshake_timeout,
            handshaker.handshake_boxed(BoxedIo::new(stream), &peer),
        );
        let (io, extensions) = match goaway.until(handshake).await {
            None => {
                tracing::debug!(reason = "the server is shutting down", "connection closed");
                return;
            }
            Some(Ok(Ok(secured))) => {
                tracing::debug!("handshake done");
                secured.into_parts()
            }
            Some(Ok(Err(error))) => {
                tracing::debug!(%error, "handshake failed");
                return;
            }
            Some(Err(_)) => {
                tracing::debug!("no handshake in time");
                return;
            }
        };
        let secured = Secured {
            certs: None,
            extensions: (!extensions.is_empty()).then_some(extensions),
        };
        return run_connection(io, info, secured, None, conn, routes, config, goaway).await;
    }
    run_connection(
        stream,
        info,
        Secured::default(),
        None,
        conn,
        routes,
        config,
        goaway,
    )
    .await;
}

/// What secured a connection, beyond its [`ConnectInfo`]: the client's
/// TLS certificates, or what a handshaker added for its requests.
#[derive(Default)]
struct Secured {
    certs: Option<PeerCerts>,
    extensions: Option<http::Extensions>,
}

/// Tells a connection one of its calls ended.
struct CallEnded;

/// Marks a call open on its connection while it lives, when the
/// connection counts its calls: for idleness, which hears of each end, and
/// for ping enforcement, which only looks at the count when a ping comes.
struct OpenCall {
    ended: Option<CommandSender<CallEnded>>,
    open: Option<Rc<Cell<usize>>>,
}

impl Drop for OpenCall {
    fn drop(&mut self) {
        if let Some(sender) = &self.ended {
            sender.send(CallEnded);
        }
        if let Some(open) = &self.open {
            open.set(open.get() - 1);
        }
    }
}

/// The limits of a connection, from the server's settings.
fn limits(config: &Config) -> Limits {
    Limits {
        handshake_timeout: config.handshake_timeout,
        keepalive: config.keepalive_interval.map(|interval| KeepAlive {
            interval,
            timeout: config.keepalive_timeout,
        }),
        max_idle: config.max_connection_idle,
        // ±10%, so connections made together don't all go together.
        max_age: config.max_connection_age.map(|age| {
            let unit = (rt::random_u64() >> 11) as f64 / (1u64 << 53) as f64;
            crate::util::scale(age, 0.9 + 0.2 * unit)
        }),
        age_grace: config.max_connection_age_grace,
        ping_policy: config.keepalive_min_time.map(|min_time| PingPolicy {
            min_time,
            permit_without_stream: config.keepalive_permit_without_stream,
        }),
    }
}

/// Puts the estimator's stream window in force with a new
/// `SETTINGS_INITIAL_WINDOW_SIZE`, which h2 takes only once the client has
/// acknowledged the last: tried again after every poll until then.
fn settle_windows<T, B>(connection: &mut h2::server::Connection<T, B>, bdp: &mut Bdp)
where
    T: AsyncRead + AsyncWrite + Unpin,
    B: bytes::Buf,
{
    if let Some(window) = bdp.unsettled()
        && connection.set_initial_window_size(window).is_ok()
    {
        bdp.settled();
    }
}

/// Runs one connection: [`run_h2`], then closes it without leaving what
/// the client sent unread (see [`linger`]).
#[allow(clippy::too_many_arguments)]
async fn run_connection<I>(
    io: I,
    info: ConnectInfo,
    secured: Secured,
    security: Option<Security>,
    conn: PerConnection,
    routes: Rc<CoreRoutes>,
    config: Rc<Config>,
    goaway: Watch,
) where
    I: AsyncRead + AsyncWrite + Unpin + 'static,
{
    #[cfg_attr(not(feature = "http1"), allow(unused_mut))]
    let (mut io, closing) = linger::Shared::new(io);
    #[cfg(feature = "http1")]
    if config.accept_http1 {
        use super::http1::{Prefixed, Protocol};

        // TLS may have settled it (ALPN); otherwise the first bytes tell.
        let known = match conn.alpn_http1 {
            Some(true) => Some(Protocol::Http1),
            Some(false) => Some(Protocol::Http2),
            None => None,
        };
        let (protocol, prefix) = match known {
            Some(protocol) => (protocol, bytes::BytesMut::new()),
            None => {
                let sniffed = rt::timeout(config.handshake_timeout, super::http1::sniff(&mut io));
                match goaway.until(sniffed).await {
                    Some(Ok(Ok(sniffed))) => sniffed,
                    None | Some(Err(_)) | Some(Ok(Err(_))) => {
                        // Nothing was sent on it: closed at once, no linger.
                        tracing::debug!("connection closed before its protocol was known");
                        return;
                    }
                }
            }
        };
        let lingers = match protocol {
            Protocol::Http2 => {
                let io = Prefixed::new(prefix, io);
                run_h2(io, info, secured, security, conn, routes, config, goaway).await
            }
            Protocol::Http1 => {
                let peer = super::http1::Peer {
                    info,
                    certs: secured.certs.as_ref(),
                    extensions: secured.extensions.as_ref(),
                    socket: None,
                    filter: conn.filter.as_deref(),
                };
                super::http1::serve(io, prefix, peer, &routes, &config, &goaway).await;
                true
            }
        };
        if lingers {
            linger::close(closing).await;
        }
        return;
    }
    // Only a connection that got past the HTTP/2 handshake lingers (#155).
    if run_h2(io, info, secured, security, conn, routes, config, goaway).await {
        linger::close(closing).await;
    }
}

/// Runs one connection's owner: the HTTP/2 handshake, then its calls,
/// until the client closes it, it fails, or its state machine closes it.
/// False when it was closed before the client's first SETTINGS (its
/// handshake, #155 and #173): such a connection is closed at once rather than
/// lingered on, as gRPC C++ shuts down a connection still handshaking.
#[allow(clippy::too_many_arguments)]
async fn run_h2<I>(
    io: I,
    info: ConnectInfo,
    secured: Secured,
    security: Option<Security>,
    conn: PerConnection,
    routes: Rc<CoreRoutes>,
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
        socket: socket.as_ref(),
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

    poll_fn(|cx| {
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
                // back its place on the connection and on the core. It never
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
                                            "too many calls waiting on this server core"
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
                    tracing::debug!(reason = %error, "connection closed");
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
    })
    .await;
    // A connection closed before the client's SETTINGS exchanged nothing worth
    // lingering for.
    handshaken
}

/// What a connection knows of the client, for each of its calls.
#[derive(Clone, Copy)]
struct Peer<'a> {
    info: ConnectInfo,
    certs: Option<&'a PeerCerts>,
    /// What the handshaker added for every request on the connection.
    extensions: Option<&'a http::Extensions>,
    /// The connection in channelz, when the server reports to it.
    socket: Option<&'a SocketNode>,
    /// The connection's call filter, from its gate.
    filter: Option<&'a dyn CallFilter>,
    /// The `SETTINGS_MAX_HEADER_LIST_SIZE` the client announced.
    header_limit: &'a Cell<Option<u32>>,
    /// The core the connection is steered to (`CONNECT core-K`), if any:
    /// calls whose key that core owns need no owner-core hint.
    steered: Option<CoreId>,
}

/// A request that passed its checks, ready to start: now, or once its
/// connection has room.
struct Checked {
    head: http::request::Parts,
    stream: AdaptedStream<H2ServerStream>,
    content_type: http::HeaderValue,
    deadline: Option<Instant>,
    /// Counts it waiting on the core while it waits.
    waiting: Option<Waiting>,
}

impl Checked {
    /// Answers the call with `status` without running it.
    fn refuse(self, status: Status, routes: &Rc<CoreRoutes>) {
        refuse_call(self.head, self.stream, self.content_type, status, routes);
    }
}

/// Checks a request that arrived on an HTTP/2 connection: its head, then
/// the call filters. `None` when it was refused, its answer already sent.
fn check_request(
    request: Request<RecvStream>,
    respond: SendResponse<Chunk>,
    peer: Peer<'_>,
    routes: &Rc<CoreRoutes>,
    config: &Config,
) -> Option<Checked> {
    let (mut head, body) = request.into_parts();
    let stream = H2ServerStream::new(body, respond)
        .advertise(config.alt_svc.clone())
        .with_peer_header_limit(peer.header_limit.get());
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

/// Starts the call of a checked request: here, or on the core that owns its
/// route key. `open` marks it open on the connection until it ends.
fn serve_request<G: 'static>(
    checked: Checked,
    peer: Peer<'_>,
    routes: &Rc<CoreRoutes>,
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
    let placed = match routes.core.route(&mut head, peer.steered) {
        Routed::Placed(placed) => placed,
        Routed::Reject(status) => {
            routes.core.reject(&mut stream, &content_type, &status);
            return;
        }
        Routed::Resolve(resolve) => {
            // The call is open on its connection while the placement
            // answers, then runs as any other.
            let open = open();
            let routes = routes.clone();
            let task = async move {
                let placed = routes.core.resolve(resolve, deadline).await;
                let from = CallSource {
                    parent: None,
                    socket: None,
                };
                let call = (head, stream, content_type, deadline);
                place_call(placed, call, &routes, from, || open);
            };
            rt::spawn(task.instrument(tracing::Span::current())).detach();
            return;
        }
    };
    let from = CallSource {
        parent: None,
        socket: peer.socket,
    };
    place_call(
        placed,
        (head, stream, content_type, deadline),
        routes,
        from,
        open,
    );
}

/// A call's head, stream, response content type and deadline.
type CallParts = (
    http::request::Parts,
    AdaptedStream<H2ServerStream>,
    http::HeaderValue,
    Option<Instant>,
);

/// Starts a call where `placed` says: here, or on its owner core.
fn place_call<G: 'static>(
    placed: Placed,
    (head, stream, content_type, deadline): CallParts,
    routes: &Rc<CoreRoutes>,
    from: CallSource<'_>,
    open: impl FnOnce() -> G,
) {
    match placed {
        Placed::Run { hint } => {
            let stream = Hinted::new(stream, hint);
            start_call(head, stream, content_type, deadline, routes, from, open);
        }
        Placed::Move(owner) => {
            // The call runs on its owner core, but its stream is open on
            // this connection until it ends there.
            let ended = routes
                .core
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

#[cfg(test)]
mod tests;
