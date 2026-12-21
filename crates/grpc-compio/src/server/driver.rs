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

mod connection;
mod core_task;
mod h2_task;
mod request;

use self::connection::*;
pub(super) use self::core_task::*;
use self::h2_task::*;
use self::request::*;

#[cfg(test)]
mod tests;
