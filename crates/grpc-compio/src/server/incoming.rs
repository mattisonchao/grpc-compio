//! Connections the application accepts itself: from any stream of
//! connections, or handed over one at a time (an external acceptor).

use std::cell::{Cell, RefCell};
use std::collections::VecDeque;
use std::fmt;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use futures_core::Stream;

use super::conn::Conn;
use crate::request::ConnectInfo;
use crate::rt;
use crate::transport::custom::{AsyncRead, AsyncWrite};

/// A connection for the server to serve, accepted or dialed by the
/// application: what a [`Listener::from_incoming`](crate::transport::Listener::from_incoming)
/// stream yields and an [`ExternalAcceptor`] hands over.
///
/// The server runs TLS (when it has a TLS config, or the
/// [`ConnectionGate`](crate::transport::ConnectionGate) picks it) and HTTP/2
/// on it, as on a connection its own listener accepted. HTTP/3 needs UDP
/// and is served only by [`serve_http3`](crate::transport::Router).
///
/// A grpc-compio TCP stream keeps its addresses, for
/// [`Request::remote_addr`](crate::Request::remote_addr) and connection
/// gates; any other stream has none unless you give them.
pub struct Accepted {
    pub(super) conn: Conn,
    pub(super) info: ConnectInfo,
    /// The stream is the application's own: no address doesn't mean a
    /// local peer, as it does for Unix sockets.
    pub(super) custom: bool,
}

impl fmt::Debug for Accepted {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Accepted")
            .field("remote", &self.info.remote)
            .field("local", &self.info.local)
            .field("custom", &self.custom)
            .finish()
    }
}

impl Accepted {
    /// Any byte stream: a pipe, a tunnel, a vsock or TLS-terminated stream,
    /// or one with compio's traits wrapped in
    /// [`CompioIo`](crate::transport::CompioIo). It is boxed.
    pub fn new(io: impl AsyncRead + AsyncWrite + Unpin + 'static) -> Self {
        Accepted {
            conn: Conn::Custom(Box::new(io)),
            info: ConnectInfo::default(),
            custom: true,
        }
    }

    /// A connected TCP socket made by other means (accepted elsewhere,
    /// inherited through socket activation, or received from another
    /// process), served without boxing. Its addresses come with it; no TCP
    /// options are set on it.
    ///
    /// Not available under the deterministic simulator, which has no real
    /// sockets.
    #[cfg(not(grpc_compio_sim))]
    pub fn from_std(stream: std::net::TcpStream) -> io::Result<Self> {
        Ok(Self::from(rt::TcpStream::from_std(stream)?))
    }

    /// Sets the address of the client, as calls report it.
    pub fn with_remote_addr(mut self, addr: SocketAddr) -> Self {
        self.info.remote = Some(addr);
        self
    }

    /// Sets the address the client connected to.
    pub fn with_local_addr(mut self, addr: SocketAddr) -> Self {
        self.info.local = Some(addr);
        self
    }

    /// The address of the client, if known.
    pub fn remote_addr(&self) -> Option<SocketAddr> {
        self.info.remote
    }

    /// Whether the client is on this machine, for local credentials: a Unix
    /// socket, or a loopback address. A custom stream counts only with a
    /// loopback remote address.
    pub(crate) fn is_local(&self) -> bool {
        match (self.info.remote, self.custom) {
            (Some(remote), _) => remote.ip().is_loopback(),
            (None, custom) => !custom,
        }
    }
}

impl From<rt::TcpStream> for Accepted {
    fn from(stream: rt::TcpStream) -> Self {
        let info = ConnectInfo {
            local: Some(stream.local_addr()),
            remote: Some(stream.peer_addr()),
            ..ConnectInfo::default()
        };
        Accepted {
            conn: Conn::Tcp(stream),
            info,
            custom: false,
        }
    }
}

#[cfg(unix)]
impl From<rt::UnixStream> for Accepted {
    fn from(stream: rt::UnixStream) -> Self {
        Accepted {
            conn: Conn::Unix(stream),
            info: ConnectInfo::default(),
            custom: false,
        }
    }
}

/// The stream of connections a [`Listener::from_incoming`](crate::transport::Listener::from_incoming)
/// serves, behind one type.
pub(super) type BoxIncoming = Pin<Box<dyn Stream<Item = io::Result<Accepted>>>>;

/// Maps a stream of anything [`Into<Accepted>`] to [`BoxIncoming`].
pub(super) fn boxed<S, C>(incoming: S) -> BoxIncoming
where
    S: Stream<Item = io::Result<C>> + 'static,
    C: Into<Accepted>,
{
    Box::pin(Mapped(Box::pin(incoming)))
}

/// The stream pinned in a box of its own, once per listener, so that
/// mapping it needs no pin projection.
struct Mapped<S>(Pin<Box<S>>);

impl<S, C> Stream for Mapped<S>
where
    S: Stream<Item = io::Result<C>>,
    C: Into<Accepted>,
{
    type Item = io::Result<Accepted>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.get_mut()
            .0
            .as_mut()
            .poll_next(cx)
            .map(|item| item.map(|accepted| accepted.map(Into::into)))
    }
}

/// The queue between an [`ExternalAcceptor`] and its listener.
#[derive(Default)]
struct Handoff {
    queue: RefCell<VecDeque<Accepted>>,
    waker: Cell<Option<Waker>>,
    /// Live acceptors; at zero, with the queue empty, the listener's stream
    /// ends.
    acceptors: Cell<usize>,
    /// The listener went away: handing over fails.
    closed: Cell<bool>,
}

impl Handoff {
    fn wake(&self) {
        if let Some(waker) = self.waker.take() {
            waker.wake();
        }
    }
}

/// Hands connections the application accepted itself to a server, as gRPC
/// C++'s external connection acceptor does: made with
/// [`Listener::external`](crate::transport::Listener::external), on the core that
/// serves the listener.
///
/// Each connection is served on this core. To hand over sockets accepted
/// on another thread, send them there (a `std::net::TcpStream` is `Send`)
/// and hand each over with [`Accepted::from_std`]. Clones hand over to the
/// same server; once every clone is dropped, the server takes no more
/// connections and, without a shutdown signal, ends when the ones it has
/// close.
pub struct ExternalAcceptor {
    handoff: Rc<Handoff>,
}

impl fmt::Debug for ExternalAcceptor {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ExternalAcceptor")
            .field("queued", &self.handoff.queue.borrow().len())
            .field("closed", &self.handoff.closed.get())
            .finish()
    }
}

impl Clone for ExternalAcceptor {
    fn clone(&self) -> Self {
        self.handoff.acceptors.set(self.handoff.acceptors.get() + 1);
        ExternalAcceptor {
            handoff: self.handoff.clone(),
        }
    }
}

impl Drop for ExternalAcceptor {
    fn drop(&mut self) {
        let left = self.handoff.acceptors.get() - 1;
        self.handoff.acceptors.set(left);
        if left == 0 {
            self.handoff.wake();
        }
    }
}

impl ExternalAcceptor {
    /// Hands `connection` to the server, which serves it as soon as it
    /// gets to it. Fails, with the connection in the error, once the
    /// listener is gone: the server is shutting down or done, or dropped
    /// the listener without serving it.
    pub fn hand_over(&self, connection: impl Into<Accepted>) -> Result<(), HandOverError> {
        let connection = connection.into();
        if self.handoff.closed.get() {
            return Err(HandOverError {
                connection: Box::new(connection),
            });
        }
        self.handoff.queue.borrow_mut().push_back(connection);
        self.handoff.wake();
        Ok(())
    }

    /// Whether the listener is gone, so that handing over fails.
    pub fn is_closed(&self) -> bool {
        self.handoff.closed.get()
    }
}

/// The listener's end of an [`ExternalAcceptor`].
pub(super) struct ExternalIncoming {
    handoff: Rc<Handoff>,
}

impl ExternalIncoming {
    pub(super) fn new() -> (ExternalIncoming, ExternalAcceptor) {
        let handoff = Rc::new(Handoff::default());
        handoff.acceptors.set(1);
        (
            ExternalIncoming {
                handoff: handoff.clone(),
            },
            ExternalAcceptor { handoff },
        )
    }
}

impl Stream for ExternalIncoming {
    type Item = io::Result<Accepted>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let handoff = &self.handoff;
        if let Some(connection) = handoff.queue.borrow_mut().pop_front() {
            return Poll::Ready(Some(Ok(connection)));
        }
        if handoff.acceptors.get() == 0 {
            return Poll::Ready(None);
        }
        handoff.waker.set(Some(cx.waker().clone()));
        Poll::Pending
    }
}

impl Drop for ExternalIncoming {
    fn drop(&mut self) {
        self.handoff.closed.set(true);
        // Connections never served are closed.
        let queued = std::mem::take(&mut *self.handoff.queue.borrow_mut());
        drop(queued);
    }
}

/// An [`ExternalAcceptor`] could not hand a connection over: its listener
/// is gone. The connection comes back with it.
#[derive(Debug, thiserror::Error)]
#[error("the server's listener is gone")]
#[must_use]
pub struct HandOverError {
    connection: Box<Accepted>,
}

impl HandOverError {
    /// The connection that was not handed over.
    pub fn into_inner(self) -> Accepted {
        *self.connection
    }
}
