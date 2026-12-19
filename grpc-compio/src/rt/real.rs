// Copyright 2026 The Oxia Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

// The TCP I/O shim is adapted from Oxia crates/oxia-common/src/rpc/tcp.rs (at
// f07ffb00) for grpc-compio.

//! The runtime on compio.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use std::time::{Duration, Instant};

use compio_io::compat::AsyncStream;
use futures_io::AsyncBufRead;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::{Elapsed, JoinError};

/// Runs `future` to completion on a new compio runtime on this thread.
pub fn block_on<F: Future>(future: F) -> F::Output {
    compio::runtime::Runtime::new()
        .expect("failed to start a compio runtime")
        .block_on(future)
}

/// Spawns `future` on the current core's runtime.
///
/// Dropping the returned handle cancels the task, as compio does. Call
/// [`JoinHandle::detach`] to let it run on its own.
pub fn spawn<F: Future + 'static>(future: F) -> JoinHandle<F::Output> {
    JoinHandle(Some(compio::runtime::spawn(future)))
}

/// A handle to a spawned task. Dropping it cancels the task.
#[derive(Debug)]
#[must_use = "dropping a JoinHandle cancels the task; call detach() to keep it running"]
pub struct JoinHandle<T>(Option<compio::runtime::JoinHandle<T>>);

impl<T> JoinHandle<T> {
    /// Lets the task run to completion on its own.
    pub fn detach(mut self) {
        if let Some(handle) = self.0.take() {
            handle.detach();
        }
    }
}

impl<T> Future for JoinHandle<T> {
    type Output = Result<T, JoinError>;

    fn poll(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let handle = self.0.as_mut().expect("JoinHandle polled after completion");
        let out = ready!(Pin::new(handle).poll(cx));
        self.0 = None;
        Poll::Ready(out.map_err(|e| match e {
            compio::runtime::JoinError::Cancelled => JoinError::Cancelled,
            _ => JoinError::Panicked,
        }))
    }
}

/// The current time.
pub fn now() -> Instant {
    Instant::now()
}

/// Waits for `duration`.
pub async fn sleep(duration: Duration) {
    compio::time::sleep(duration).await;
}

/// Waits until `deadline`.
pub async fn sleep_until(deadline: Instant) {
    compio::time::sleep_until(deadline).await;
}

/// Runs `future` for at most `duration`.
pub async fn timeout<F: Future>(duration: Duration, future: F) -> Result<F::Output, Elapsed> {
    compio::time::timeout(duration, future)
        .await
        .map_err(|_| Elapsed)
}

/// Runs `future` until `deadline` at most.
pub async fn timeout_at<F: Future>(deadline: Instant, future: F) -> Result<F::Output, Elapsed> {
    compio::time::timeout_at(deadline, future)
        .await
        .map_err(|_| Elapsed)
}

/// Lets other tasks run once.
pub async fn yield_now() {
    let mut yielded = false;
    std::future::poll_fn(|cx| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}

/// A TCP listener on the current core.
#[derive(Debug)]
pub struct TcpListener {
    inner: compio::net::TcpListener,
}

impl TcpListener {
    /// Binds to `addr`.
    pub async fn bind(addr: SocketAddr) -> io::Result<Self> {
        Ok(TcpListener {
            inner: compio::net::TcpListener::bind(addr).await?,
        })
    }

    /// Wraps a listener that was bound elsewhere, for example with socket
    /// options set through socket2.
    pub fn from_std(listener: std::net::TcpListener) -> io::Result<Self> {
        Ok(TcpListener {
            inner: compio::net::TcpListener::from_std(listener)?,
        })
    }

    /// Accepts a connection.
    pub async fn accept(&self) -> io::Result<(TcpStream, SocketAddr)> {
        let (stream, peer) = self.inner.accept().await?;
        Ok((TcpStream::new(stream)?, peer))
    }

    /// The address this listener is bound to.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.inner.local_addr()
    }
}

/// A TCP connection with tokio's I/O traits, which h2 takes.
///
/// Reads come out of compio's buffered stream through a shim, so h2's buffer
/// needs no zeroing.
#[derive(Debug)]
pub struct TcpStream {
    io: Pin<Box<AsyncStream<compio::net::TcpStream>>>,
    local: SocketAddr,
    peer: SocketAddr,
}

impl TcpStream {
    fn new(stream: compio::net::TcpStream) -> io::Result<Self> {
        let local = stream.local_addr()?;
        let peer = stream.peer_addr()?;
        // Without TCP_NODELAY a small message waits for the peer's delayed
        // acknowledgement, about 40 ms. Like Go, ignore a failure here.
        let _ = socket2::SockRef::from(&stream).set_tcp_nodelay(true);
        Ok(TcpStream {
            io: Box::pin(AsyncStream::new(stream)),
            local,
            peer,
        })
    }

    /// Connects to `addr`.
    pub async fn connect(addr: SocketAddr) -> io::Result<Self> {
        Self::new(compio::net::TcpStream::connect(addr).await?)
    }

    /// This end's address.
    pub fn local_addr(&self) -> SocketAddr {
        self.local
    }

    /// The other end's address.
    pub fn peer_addr(&self) -> SocketAddr {
        self.peer
    }
}

impl AsyncRead for TcpStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let stream = &mut self.io;
        let available = ready!(stream.as_mut().poll_fill_buf(cx))?;
        let len = available.len().min(buf.remaining());
        buf.put_slice(&available[..len]);
        stream.as_mut().consume(len);
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for TcpStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        futures_io::AsyncWrite::poll_write(self.io.as_mut(), cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        futures_io::AsyncWrite::poll_flush(self.io.as_mut(), cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        futures_io::AsyncWrite::poll_close(self.io.as_mut(), cx)
    }
}

/// Looks up `host`, returning its addresses with `port`. Runs `getaddrinfo`
/// on compio's blocking pool, so the core isn't blocked.
pub async fn lookup_host(host: &str, port: u16) -> io::Result<Vec<SocketAddr>> {
    use compio::net::ToSocketAddrsAsync;
    Ok((host, port).to_socket_addrs_async().await?.collect())
}

/// A random number, for jitter. Not for anything that needs to be secure.
pub fn random_u64() -> u64 {
    use std::cell::Cell;
    use std::hash::{BuildHasher, RandomState};
    thread_local! {
        static STATE: Cell<u64> = Cell::new(RandomState::new().hash_one(0u8));
    }
    STATE.with(|state| {
        // SplitMix64.
        let mut z = state.get().wrapping_add(0x9e37_79b9_7f4a_7c15);
        state.set(z);
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    })
}
