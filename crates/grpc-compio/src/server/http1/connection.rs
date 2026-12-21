//! Serving one HTTP/1.1 connection: one request at a time, each a call
//! whose bodies an [`HttpAdapter`](crate::server::HttpAdapter) translates.

use std::collections::VecDeque;
use std::future::poll_fn;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll};

use bytes::{Buf, Bytes, BytesMut};
use http::{Response, StatusCode};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt, ReadBuf};

use super::codec::{self, BodyDecoder, Decoded, Framing, ParseError, RequestHead};
use super::exchange::{Exchange, H1ServerStream, pair};
use crate::channelz::SocketNode;
use crate::request::ConnectInfo;
use crate::rt;
use crate::server::CallFilter;
use crate::server::adapter::{Adapted, adapt};
use crate::server::builder::{
    CallSource, Config, CoreRoutes, Malformed, PeerCerts, prepare, refuse_call, start_call,
};
use crate::server::shutdown::Watch;
use crate::server::stream::ServerStream;

/// How many bytes one read takes at most.
const READ_SIZE: usize = 16 * 1024;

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
/// `buf`, until the client closes it, a request says to, it fails, or the
/// server shuts down. The caller closes the connection.
pub(crate) async fn serve<I>(
    mut io: I,
    mut buf: BytesMut,
    peer: Peer<'_>,
    routes: &Rc<CoreRoutes>,
    config: &Config,
    goaway: &Watch,
) where
    I: AsyncRead + AsyncWrite + Unpin,
{
    let limit = config.header_limits.hard() as usize;
    let window = config.initial_stream_window_size as usize;
    loop {
        // An idle connection waits for its next request at most as long as
        // a new one waits for its first.
        let next = rt::timeout(
            config.handshake_timeout,
            read_head(&mut io, &mut buf, limit),
        );
        let head = match goaway.until(next).await {
            None => {
                tracing::debug!(reason = "the server is shutting down", "connection closed");
                return;
            }
            Some(Err(_)) => {
                tracing::debug!("no HTTP/1.1 request in time: connection closed");
                return;
            }
            Some(Ok(Ok(Some(head)))) => head,
            Some(Ok(Ok(None))) => return,
            Some(Ok(Err(Failure::Io(error)))) => {
                tracing::debug!(%error, "HTTP/1.1 connection failed");
                return;
            }
            Some(Ok(Err(Failure::Parse(error)))) => {
                tracing::debug!(%error, "bad HTTP/1.1 request");
                let _ = refuse(&mut io, error.http_status()).await;
                return;
            }
        };
        let RequestHead {
            parts,
            mut body,
            keep_alive,
        } = head;
        let (exchange, stream) = pair(parts.version, !keep_alive);
        if body.is_done() {
            exchange.end_body();
        }
        start(parts, stream, peer, routes, config);
        let pump = Pump {
            io: &mut io,
            buf: &mut buf,
            exchange: &exchange,
            body: &mut body,
            window,
            limit,
            pending: VecDeque::new(),
            goaway,
            closing: false,
            responded: false,
            discarded: 0,
        };
        let Some(closing) = pump.run().await else {
            return;
        };
        // A body the call didn't wait for can't be skipped safely.
        if closing || exchange.closes() || !body.is_done() {
            return;
        }
    }
}

/// Why a connection stops before a request starts.
#[derive(Debug)]
enum Failure {
    Io(io::Error),
    Parse(ParseError),
}

/// Reads until a whole request head is in `buf`; `None` if the client
/// closes first.
async fn read_head<I: AsyncRead + Unpin>(
    io: &mut I,
    buf: &mut BytesMut,
    limit: usize,
) -> Result<Option<RequestHead>, Failure> {
    loop {
        if let Some(head) = codec::parse_head(buf, limit).map_err(Failure::Parse)? {
            return Ok(Some(head));
        }
        let read = poll_fn(|cx| poll_read_into(Pin::new(&mut *io), cx, buf)).await;
        match read {
            Ok(0) => return Ok(None),
            Ok(_) => {}
            Err(error) => return Err(Failure::Io(error)),
        }
    }
}

/// Reads what is there into `buf`: ready with the number of bytes, 0 at
/// the end.
fn poll_read_into<I: AsyncRead>(
    io: Pin<&mut I>,
    cx: &mut Context<'_>,
    buf: &mut BytesMut,
) -> Poll<io::Result<usize>> {
    let mut chunk = [0u8; READ_SIZE];
    let mut read = ReadBuf::new(&mut chunk);
    match io.poll_read(cx, &mut read) {
        Poll::Ready(Ok(())) => {
            buf.extend_from_slice(read.filled());
            Poll::Ready(Ok(read.filled().len()))
        }
        Poll::Ready(Err(error)) => Poll::Ready(Err(error)),
        Poll::Pending => Poll::Pending,
    }
}

/// Answers a request that can't be served with `status`, and closes.
async fn refuse<I: AsyncWrite + Unpin>(io: &mut I, status: StatusCode) -> io::Result<()> {
    let mut head = Response::new(());
    *head.status_mut() = status;
    let mut out = BytesMut::new();
    codec::encode_head(&head, Framing::Empty, true, &mut out);
    io.write_all(&out).await?;
    io.flush().await
}

/// Starts the call of a request: through the adapter, which must translate
/// it (plain gRPC needs HTTP/2), then as any call, on this core.
fn start(
    mut parts: http::request::Parts,
    stream: H1ServerStream,
    peer: Peer<'_>,
    routes: &Rc<CoreRoutes>,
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
    let Some((head, stream, content_type, deadline)) = prepare(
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
    let from = CallSource {
        parent: None,
        socket: peer.socket,
    };
    start_call(head, stream, content_type, deadline, routes, from, || ());
}

/// Moves one exchange's bytes: the request body in, the response out.
struct Pump<'a, I> {
    io: &'a mut I,
    buf: &'a mut BytesMut,
    exchange: &'a Exchange,
    body: &'a mut BodyDecoder,
    /// The most request body the call may hold unread.
    window: usize,
    /// The most bytes read ahead of the request.
    limit: usize,
    /// Response bytes taken from the exchange, not yet written.
    pending: VecDeque<Bytes>,
    goaway: &'a Watch,
    /// The server is shutting down: the connection closes after this.
    closing: bool,
    /// The whole response is written.
    responded: bool,
    /// Request body read past after the response, unread by the call.
    discarded: usize,
}

impl<I: AsyncRead + AsyncWrite + Unpin> Pump<'_, I> {
    /// Runs until the response is written: `Some(closing)`, or `None` when
    /// the connection broke.
    async fn run(mut self) -> Option<bool> {
        poll_fn(|cx| self.poll(cx)).await
    }

    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<Option<bool>> {
        // A reset call ends the connection, as a broken one does.
        if self.exchange.aborted() {
            return Poll::Ready(None);
        }
        if !self.closing && self.goaway.poll_fired(cx).is_ready() {
            self.closing = true;
            self.exchange.close_after();
        }
        if !self.responded {
            match self.poll_response(cx) {
                Poll::Ready(Ok(())) => self.responded = true,
                Poll::Ready(Err(error)) => {
                    tracing::debug!(%error, "HTTP/1.1 response failed");
                    self.exchange.gone();
                    return Poll::Ready(None);
                }
                Poll::Pending => {}
            }
        }
        if self.responded && self.body.is_done() {
            return Poll::Ready(Some(self.closing));
        }
        if let Err(error) = self.poll_request(cx) {
            tracing::debug!(%error, "HTTP/1.1 request failed");
            self.exchange.gone();
            return Poll::Ready(None);
        }
        if self.responded {
            if self.body.is_done() {
                return Poll::Ready(Some(self.closing));
            }
            if self.discarded > self.window {
                // Too much body nobody reads: close rather than read on.
                return Poll::Ready(Some(true));
            }
        }
        Poll::Pending
    }

    /// Feeds the call what has arrived of the body, as its window allows,
    /// and reads on. After the body, reads only to see the client close.
    fn poll_request(&mut self, cx: &mut Context<'_>) -> io::Result<()> {
        loop {
            if !self.body.is_done() {
                // Once the response is out, what is left of the body is
                // read past, so the next request can be read.
                if !self.responded && self.exchange.poll_room(cx, self.window).is_pending() {
                    return Ok(());
                }
                match self.body.decode(self.buf).map_err(io::Error::other)? {
                    Decoded::Data(data) if self.responded => {
                        self.discarded += data.len();
                        if self.discarded > self.window {
                            return Ok(());
                        }
                        continue;
                    }
                    Decoded::Data(data) => {
                        self.exchange.push_body(data);
                        // A body framed by its length is done with its last byte.
                        if self.body.is_done() {
                            self.exchange.end_body();
                        }
                        continue;
                    }
                    Decoded::End => {
                        self.exchange.end_body();
                        continue;
                    }
                    Decoded::NeedMore => {}
                }
            } else if self.buf.len() >= self.limit {
                // Enough read ahead: the next request waits.
                return Ok(());
            }
            match poll_read_into(Pin::new(&mut *self.io), cx, self.buf) {
                Poll::Pending => return Ok(()),
                Poll::Ready(Ok(0)) => {
                    return Err(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "the client closed the connection",
                    ));
                }
                Poll::Ready(Ok(_)) => {}
                Poll::Ready(Err(error)) => return Err(error),
            }
        }
    }

    /// Writes what the call has sent; ready once the whole response is out.
    fn poll_response(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        loop {
            while let Some(front) = self.pending.front_mut() {
                match Pin::new(&mut *self.io).poll_write(cx, front) {
                    Poll::Pending => return Poll::Pending,
                    Poll::Ready(Err(error)) => return Poll::Ready(Err(error)),
                    Poll::Ready(Ok(0)) => {
                        return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
                    }
                    Poll::Ready(Ok(n)) => {
                        front.advance(n);
                        if front.is_empty() {
                            self.pending.pop_front();
                        }
                    }
                }
            }
            let mut taken = Vec::new();
            let finished = match self.exchange.poll_response(cx, &mut taken) {
                Poll::Pending => {
                    // What was written goes out while the call works; a
                    // failure shows on the next write or the last flush.
                    let _ = Pin::new(&mut *self.io).poll_flush(cx);
                    return Poll::Pending;
                }
                Poll::Ready(finished) => finished,
            };
            self.pending.extend(taken);
            if finished && self.pending.is_empty() {
                return Pin::new(&mut *self.io).poll_flush(cx);
            }
        }
    }
}

#[cfg(test)]
mod pump_tests;
#[cfg(test)]
mod tests;
