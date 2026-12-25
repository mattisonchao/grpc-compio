//! Serving one HTTP/1.1 connection with hyper: one request at a time, each
//! a call whose bodies an [`HttpAdapter`](crate::server::HttpAdapter)
//! translates.

use std::future::{Future, poll_fn};
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;

use bytes::BytesMut;
use http::header::HOST;
use http::{HeaderMap, Request, Response, StatusCode, Uri};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use tokio::io::{AsyncRead, AsyncWrite};
use tracing::Instrument;

use super::exchange::{Aborted, H1Body, H1ServerStream, ResponseFuture, pair};
use super::exchanges::Exchanges;
use super::sniff::Prefixed;
use super::watched::watched;
use crate::channelz::{SocketCounters, SocketNode};
use crate::request::ConnectInfo;
use crate::rt;
use crate::server::CallFilter;
use crate::server::adapter::{Adapted, adapt};
use crate::server::builder::{
    CallSource, Config, Malformed, Parts, PeerCerts, SlotRoutes, prepare, refuse_call,
    serve_relayed, start_call,
};
use crate::server::driver::close_limit;
use crate::server::hyper_rt::{HyperIo, RtTimer};
use crate::server::redirect::{Hinted, Placed, Routed};
use crate::server::shutdown::Watch;
use crate::server::stream::ServerStream;

/// The most header fields a request head may have.
const MAX_HEADERS: usize = 128;

/// The smallest buffer hyper takes (`max_buf_size`).
const MIN_BUFFER: usize = 8 * 1024;

/// What a connection knows of its client, for each of its calls.
#[derive(Clone, Copy)]
pub(crate) struct Peer<'a> {
    pub(crate) info: ConnectInfo,
    pub(crate) certs: Option<&'a PeerCerts>,
    /// What a handshaker added for every request on the connection.
    pub(crate) extensions: Option<&'a http::Extensions>,
    pub(crate) socket: Option<&'a SocketNode>,
    pub(crate) filter: Option<&'a dyn CallFilter>,
}

/// Serves HTTP/1.1 on `io`, whose first bytes, already read, are in
/// `prefix`, until the client closes it, a request says to, it fails, or
/// the server shuts down. The caller closes the connection.
pub(crate) async fn serve<I>(
    io: I,
    prefix: BytesMut,
    peer: Peer<'_>,
    routes: &Rc<SlotRoutes>,
    config: &Config,
    goaway: &Watch,
) where
    I: AsyncRead + AsyncWrite + Unpin,
{
    let make = |exchanges| Calls {
        peer,
        routes,
        config,
        exchanges,
    };
    let remote = peer.info.remote;
    serve_with(io, prefix, remote, routes, config, goaway, make).await;
}

/// Serves HTTP/1.1 on `io` as [`serve`] does, with the requests going to
/// the service `make` makes from the connection's exchanges: each request
/// is in flight ([`Exchanges::start`]) until its response is all with
/// hyper, and a request body it leaves unread goes to
/// [`Exchanges::read_past`]. Told to shut down, the connection closes
/// once its answers are out, or regardless once the shutdown's grace and
/// the margin after it have passed (a client that doesn't read would keep
/// hyper writing forever).
pub(crate) async fn serve_with<I, S, B>(
    io: I,
    prefix: BytesMut,
    remote: Option<std::net::SocketAddr>,
    routes: &SlotRoutes,
    config: &Config,
    goaway: &Watch,
    make: impl FnOnce(Exchanges) -> S,
) where
    I: AsyncRead + AsyncWrite + Unpin,
    S: hyper::service::Service<Request<Incoming>, Response = Response<B>>,
    S::Error: Into<crate::BoxError>,
    B: http_body::Body + 'static,
    B::Error: Into<crate::BoxError>,
{
    let limit = config.header_limits.hard() as usize;
    let mut builder = http1::Builder::new();
    builder
        .timer(RtTimer)
        // An idle connection waits for its next request at most as long as
        // a new one waits for its first.
        .header_read_timeout(config.handshake_timeout)
        .max_headers(MAX_HEADERS)
        .max_header_size(limit)
        // It caps what is buffered both ways, so a little over the head.
        .max_buf_size(limit.max(MIN_BUFFER))
        // The wall clock stays out: the simulator replays runs exactly.
        .auto_date_header(false);
    let exchanges = Exchanges::default();
    let calls = make(exchanges.clone());
    let window = config.initial_stream_window_size as usize;
    let idle = config.handshake_timeout;
    let (io, lookout) = watched(Prefixed::new(prefix, io));
    let mut connection = pin!(builder.serve_connection(HyperIo(io), calls));
    let mut closing = false;
    let mut limit = None;
    let served = poll_fn(|cx| {
        if !closing && goaway.poll_fired(cx).is_ready() {
            // A call in flight finishes, and its response says
            // `connection: close`; no other call starts. With none in
            // flight, the connection closes at once, even with a head half
            // read: hyper sees the reads end there.
            tracing::debug!("HTTP/1.1 connection closing: the server is shutting down");
            closing = true;
            exchanges.close();
            if !exchanges.in_flight() {
                lookout.cut();
            }
            limit = close_limit(routes).map(|limit| Box::pin(rt::sleep(limit)));
            connection.as_mut().graceful_shutdown();
        }
        if let Some(limit) = &mut limit
            && limit.as_mut().poll(cx).is_ready()
        {
            tracing::debug!("HTTP/1.1 connection closed: the shutdown's grace has passed");
            return Poll::Ready(Ok(()));
        }
        // hyper doesn't read while a call answers; the lookout does, to see
        // the client go, and the call is reset with the connection.
        if exchanges.in_flight() && lookout.poll_gone(cx).is_ready() {
            tracing::debug!("the client closed the connection during a call");
            return Poll::Ready(Ok(()));
        }
        exchanges.poll_read_past(cx, window, idle);
        connection.as_mut().poll(cx)
    })
    .await;
    if let Err(error) = served {
        crate::server::ended::http1(remote, &error);
    }
}

/// The calls of one connection, as hyper's service.
struct Calls<'a> {
    peer: Peer<'a>,
    routes: &'a Rc<SlotRoutes>,
    config: &'a Config,
    exchanges: Exchanges,
}

impl hyper::service::Service<Request<Incoming>> for Calls<'_> {
    type Response = Response<H1Body>;
    type Error = Aborted;
    type Future = ResponseFuture;

    fn call(&self, request: Request<Incoming>) -> ResponseFuture {
        let (mut parts, body) = request.into_parts();
        parts.uri = request_uri(parts.uri, &parts.headers);
        let (response, stream) = pair(&parts.method, body, &self.exchanges);
        if self.exchanges.closing() {
            // A head that came in as the server began to shut down: hyper
            // closes the connection unanswered.
            // coverage: unreachable (hyper hands a head over in the poll that reads it, and reads none once the shutdown cut the reads or turned keep-alive off)
            return response;
        }
        start(parts, stream, self.peer, self.routes, self.config);
        response
    }
}

/// The request's URI: its target, with the authority of `host` when the
/// target is only a path (the origin form, as clients send).
pub(crate) fn request_uri(uri: Uri, headers: &HeaderMap) -> Uri {
    if uri.authority().is_some() {
        return uri;
    }
    let Some(host) = headers.get(HOST).and_then(|host| host.to_str().ok()) else {
        return uri;
    };
    let path = uri.path_and_query().map_or("/", |path| path.as_str());
    Uri::builder()
        .scheme("http")
        .authority(host)
        .path_and_query(path)
        .build()
        .unwrap_or(uri)
}

/// Starts the call of a request: through the adapter, which must translate
/// it (plain gRPC needs HTTP/2), then as any call: on this slot, or, when
/// the server routes calls by key, on the slot that owns its key, through a
/// relay (an HTTP/1.1 exchange can't leave its connection's slot).
fn start(
    mut parts: http::request::Parts,
    stream: H1ServerStream,
    peer: Peer<'_>,
    routes: &Rc<SlotRoutes>,
    config: &Config,
) {
    let Adapted::Call(mut stream) = adapt(config.adapter.as_ref(), &mut parts, stream) else {
        return;
    };
    if !stream.is_translated() {
        tracing::debug!(path = parts.uri.path(), "refused: gRPC over HTTP/1.1");
        let mut answer = Response::new(());
        *answer.status_mut() = StatusCode::HTTP_VERSION_NOT_SUPPORTED;
        let _ = stream.send_headers(answer, true);
        return;
    }
    let Some((mut head, mut stream, content_type, deadline)) = prepare(
        parts,
        stream,
        Malformed::AtOnce,
        peer.info,
        peer.certs,
        peer.extensions,
        config,
    ) else {
        return;
    };
    if let Err(status) = routes.filter(peer.filter, &head) {
        refuse_call(head, stream, content_type, status, routes);
        return;
    }
    let socket = peer.socket.map(SocketNode::counters_rc);
    let Some(check) = routes.authenticate.clone() else {
        let call = (head, stream, content_type, deadline);
        return route_call(call, socket, routes);
    };
    let (routes, socket) = (routes.clone(), socket.cloned());
    let task = async move {
        let checked = routes.authenticate(&check, &mut head, &mut stream, deadline);
        if let Err(status) = checked.await {
            return refuse_call(head, stream, content_type, status, &routes);
        }
        let call = (head, stream, content_type, deadline);
        route_call(call, socket.as_ref(), &routes);
    };
    rt::spawn(task.instrument(tracing::Span::current())).detach();
}

/// Starts a call that passed its checks: on this slot, or relayed to the
/// slot that owns its key.
fn route_call<S: ServerStream>(
    (mut head, stream, content_type, deadline): Parts<S>,
    socket: Option<&Rc<SocketCounters>>,
    routes: &Rc<SlotRoutes>,
) {
    let routed = routes.slot.route(&mut head, None);
    let Routed::Placed(Placed::Run { hint }) = routed else {
        // Elsewhere, or once the placement or the message is in.
        let (routes, socket) = (routes.clone(), socket.cloned());
        let call = (head, stream, content_type, deadline);
        let task = async move {
            let socket = socket.as_ref();
            serve_relayed(routed, call, &routes, None, socket).await;
        };
        rt::spawn(task.instrument(tracing::Span::current())).detach();
        return;
    };
    let from = CallSource {
        parent: None,
        socket,
    };
    match hint {
        None => start_call(head, stream, content_type, deadline, routes, from, || ()),
        Some(_) => {
            let stream = Hinted::new(stream, hint);
            start_call(head, stream, content_type, deadline, routes, from, || ());
        }
    }
}

#[cfg(test)]
mod tests;
