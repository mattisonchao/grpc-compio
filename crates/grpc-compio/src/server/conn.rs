//! An accepted connection, of whichever kind the listener makes.

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::rt;

/// A connection a [`super::Listener`] accepted: the byte stream h2 runs on.
#[derive(Debug)]
pub(crate) enum Conn {
    Tcp(rt::TcpStream),
    #[cfg(unix)]
    Unix(rt::UnixStream),
    #[cfg(feature = "client")]
    InProcess(crate::transport::in_process::DuplexStream),
}

macro_rules! each {
    ($conn:expr, $io:ident => $body:expr) => {
        match $conn {
            Conn::Tcp($io) => $body,
            #[cfg(unix)]
            Conn::Unix($io) => $body,
            #[cfg(feature = "client")]
            Conn::InProcess($io) => $body,
        }
    };
}

impl AsyncRead for Conn {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        each!(self.get_mut(), io => Pin::new(io).poll_read(cx, buf))
    }
}

impl AsyncWrite for Conn {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        each!(self.get_mut(), io => Pin::new(io).poll_write(cx, buf))
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        each!(self.get_mut(), io => Pin::new(io).poll_flush(cx))
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        each!(self.get_mut(), io => Pin::new(io).poll_shutdown(cx))
    }
}
