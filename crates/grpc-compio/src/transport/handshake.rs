//! Transport security handshakes other than TLS: the stream a handshaker
//! is given, what it gives back, and how endpoints and servers keep the
//! handshakers the application makes.

use std::fmt;
use std::future::Future;
use std::io;
use std::pin::Pin;
use std::rc::Rc;
use std::sync::Arc;
use std::task::{Context, Poll};

use super::custom::{AsyncRead, AsyncWrite, BoxIo, ReadBuf};
use crate::credentials::AuthInfo;

/// A byte stream of any type, boxed: what a
/// [`ClientHandshaker`](super::ClientHandshaker) or
/// [`ServerHandshaker`](super::ServerHandshaker) is given to secure.
///
/// It is a dialed or accepted connection, after the server's CONNECT
/// steering or the client's proxy tunnel, before anything else was sent on
/// it.
pub struct BoxedIo(BoxIo);

impl BoxedIo {
    /// Boxes `io`.
    pub fn new(io: impl AsyncRead + AsyncWrite + Unpin + 'static) -> Self {
        BoxedIo(Box::new(io))
    }
}

impl fmt::Debug for BoxedIo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BoxedIo").finish_non_exhaustive()
    }
}

impl AsyncRead for BoxedIo {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for BoxedIo {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.0).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_shutdown(cx)
    }
}

/// A connection a handshaker secured: the stream HTTP/2 runs on from now
/// on, and values about the connection (such as the peer's identity) that
/// a server puts in the extensions of every request that arrives on it.
pub struct Handshaken {
    io: BoxedIo,
    extensions: http::Extensions,
}

impl Handshaken {
    /// A connection secured as `io`: HTTP/2 reads and writes through it.
    pub fn new(io: impl AsyncRead + AsyncWrite + Unpin + 'static) -> Self {
        Handshaken {
            io: BoxedIo::new(io),
            extensions: http::Extensions::new(),
        }
    }

    /// Adds `value` to the extensions of every request that arrives on the
    /// connection, where a handler reads it with
    /// [`Request::extensions`](crate::Request::extensions). One value per
    /// type: a second of the same type replaces the first.
    ///
    /// Only servers use them; a client drops them.
    pub fn with_extension<T: Clone + Send + Sync + 'static>(mut self, value: T) -> Self {
        self.extensions.insert(value);
        self
    }

    pub(crate) fn into_parts(self) -> (BoxedIo, http::Extensions) {
        (self.io, self.extensions)
    }
}

impl fmt::Debug for Handshaken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handshaken")
            .field("extensions", &self.extensions.len())
            .finish_non_exhaustive()
    }
}

type Handshake<'a> = Pin<Box<dyn Future<Output = io::Result<Handshaken>> + 'a>>;

/// A client handshaker behind one type.
#[cfg(feature = "client")]
pub(crate) trait DynClientHandshaker {
    fn handshake_boxed<'a>(
        &'a self,
        io: BoxedIo,
        target: &'a crate::client::DialTarget,
    ) -> Handshake<'a>;
}

#[cfg(feature = "client")]
impl<H: super::ClientHandshaker> DynClientHandshaker for H {
    fn handshake_boxed<'a>(
        &'a self,
        io: BoxedIo,
        target: &'a crate::client::DialTarget,
    ) -> Handshake<'a> {
        Box::pin(self.handshake(io, target))
    }
}

/// A server handshaker behind one type.
#[cfg(feature = "server")]
pub(crate) trait DynServerHandshaker {
    fn handshake_boxed<'a>(
        &'a self,
        io: BoxedIo,
        peer: &'a crate::server::IncomingConnection,
    ) -> Handshake<'a>;
}

#[cfg(feature = "server")]
impl<H: super::ServerHandshaker> DynServerHandshaker for H {
    fn handshake_boxed<'a>(
        &'a self,
        io: BoxedIo,
        peer: &'a crate::server::IncomingConnection,
    ) -> Handshake<'a> {
        Box::pin(self.handshake(io, peer))
    }
}

/// The handshakers of an endpoint or a server: made on the core that needs
/// one, once for each connection, so only the maker needs to be `Send`.
/// `auth` is what the handshakers' connections get.
pub(crate) struct HandshakerSource<D: ?Sized> {
    make: Arc<dyn Fn() -> Rc<D> + Send + Sync>,
    auth: AuthInfo,
}

impl<D: ?Sized> Clone for HandshakerSource<D> {
    fn clone(&self) -> Self {
        HandshakerSource {
            make: Arc::clone(&self.make),
            auth: self.auth,
        }
    }
}

impl<D: ?Sized> fmt::Debug for HandshakerSource<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Handshaker")
            .field("auth", &self.auth)
            .finish_non_exhaustive()
    }
}

impl<D: ?Sized> HandshakerSource<D> {
    /// A handshaker for one connection.
    pub(crate) fn get(&self) -> Rc<D> {
        (self.make)()
    }

    /// How the handshakers' connections are secured.
    pub(crate) fn auth_info(&self) -> AuthInfo {
        self.auth
    }
}

#[cfg(feature = "client")]
pub(crate) type ClientHandshakerSource = HandshakerSource<dyn DynClientHandshaker>;

#[cfg(feature = "client")]
impl ClientHandshakerSource {
    pub(crate) fn client<H, F>(make: F) -> Self
    where
        H: super::ClientHandshaker,
        F: Fn() -> H + Send + Sync + 'static,
    {
        HandshakerSource {
            make: Arc::new(move || Rc::new(make()) as Rc<dyn DynClientHandshaker>),
            auth: H::AUTH_INFO,
        }
    }
}

#[cfg(feature = "server")]
pub(crate) type ServerHandshakerSource = HandshakerSource<dyn DynServerHandshaker>;

#[cfg(feature = "server")]
impl ServerHandshakerSource {
    pub(crate) fn server<H, F>(make: F) -> Self
    where
        H: super::ServerHandshaker,
        F: Fn() -> H + Send + Sync + 'static,
    {
        HandshakerSource {
            make: Arc::new(move || Rc::new(make()) as Rc<dyn DynServerHandshaker>),
            auth: H::AUTH_INFO,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_output_names_the_parts_without_the_stream() {
        let io = BoxedIo::new(tokio::io::empty());
        assert_eq!(format!("{io:?}"), "BoxedIo { .. }");
        let secured = Handshaken::new(tokio::io::empty()).with_extension(7u8);
        assert_eq!(format!("{secured:?}"), "Handshaken { extensions: 1, .. }");
    }

    #[cfg(feature = "server")]
    #[test]
    fn a_source_makes_a_handshaker_each_time_and_reports_its_auth() {
        struct Plain;
        impl super::super::ServerHandshaker for Plain {
            const AUTH_INFO: AuthInfo = AuthInfo::INSECURE;
            async fn handshake(
                &self,
                io: BoxedIo,
                _: &crate::server::IncomingConnection,
            ) -> io::Result<Handshaken> {
                Ok(Handshaken::new(io))
            }
        }
        let made = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let counted = Arc::clone(&made);
        let source = ServerHandshakerSource::server(move || {
            counted.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            Plain
        });
        let copy = source.clone();
        let _ = (source.get(), copy.get());
        assert_eq!(made.load(std::sync::atomic::Ordering::Relaxed), 2);
        assert_eq!(copy.auth_info(), AuthInfo::INSECURE);
        assert!(format!("{copy:?}").starts_with("Handshaker { auth: AuthInfo"));
    }
}
