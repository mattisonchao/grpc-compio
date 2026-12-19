//! Simulated Unix domain sockets.
//!
//! Socket files live in a namespace of their own, keyed by path. A listener
//! that goes away leaves its file behind, stale, as a real one does: connects
//! to it are refused and binds to it fail until it is removed.

use std::cell::RefCell;
use std::collections::VecDeque;
use std::collections::hash_map::Entry as MapEntry;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::rc::Rc;
use std::task::{Context, Poll, Waker};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use super::executor;
use super::net::{Pipe, TcpStream};

/// A socket file.
pub(crate) enum Entry {
    Listening(Rc<RefCell<ListenerState>>),
    /// Its listener is gone, but the file is still there.
    Stale,
}

pub(crate) struct ListenerState {
    backlog: VecDeque<UnixStream>,
    acceptor: Option<Waker>,
}

/// A simulated Unix domain socket listener.
pub struct UnixListener {
    path: PathBuf,
    state: Rc<RefCell<ListenerState>>,
}

impl std::fmt::Debug for UnixListener {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UnixListener")
            .field("path", &self.path)
            .finish()
    }
}

impl UnixListener {
    /// Binds to the socket file at `path`, which must not exist.
    pub async fn bind(path: &Path) -> io::Result<Self> {
        executor::with(|sim| {
            let mut net = sim.net.borrow_mut();
            match net.unix.entry(path.to_owned()) {
                MapEntry::Occupied(_) => Err(io::Error::new(
                    io::ErrorKind::AddrInUse,
                    format!("{} already exists", path.display()),
                )),
                MapEntry::Vacant(vacant) => {
                    let state = Rc::new(RefCell::new(ListenerState {
                        backlog: VecDeque::new(),
                        acceptor: None,
                    }));
                    vacant.insert(Entry::Listening(state.clone()));
                    Ok(UnixListener {
                        path: path.to_owned(),
                        state,
                    })
                }
            }
        })
    }

    /// Accepts a connection.
    pub async fn accept(&self) -> io::Result<UnixStream> {
        std::future::poll_fn(|cx| {
            let mut state = self.state.borrow_mut();
            match state.backlog.pop_front() {
                Some(stream) => Poll::Ready(Ok(stream)),
                None => {
                    state.acceptor = Some(cx.waker().clone());
                    Poll::Pending
                }
            }
        })
        .await
    }
}

impl Drop for UnixListener {
    fn drop(&mut self) {
        let _ = executor::try_with(|sim| {
            let mut net = sim.net.borrow_mut();
            if let Some(entry) = net.unix.get_mut(&self.path)
                && matches!(entry, Entry::Listening(s) if Rc::ptr_eq(s, &self.state))
            {
                *entry = Entry::Stale;
            }
        });
        let backlog = std::mem::take(&mut self.state.borrow_mut().backlog);
        drop(backlog);
    }
}

/// A simulated Unix domain socket connection, with tokio's I/O traits.
#[derive(Debug)]
pub struct UnixStream(TcpStream);

impl UnixStream {
    /// Connects to the socket file at `path`, from the current host.
    pub async fn connect(path: &Path) -> io::Result<Self> {
        executor::with(|sim| {
            let mut net = sim.net.borrow_mut();
            let listener = match net.unix.get(path) {
                None => {
                    return Err(io::Error::new(
                        io::ErrorKind::NotFound,
                        format!("{} does not exist", path.display()),
                    ));
                }
                Some(Entry::Stale) => {
                    return Err(io::Error::new(
                        io::ErrorKind::ConnectionRefused,
                        format!("nothing listens on {}", path.display()),
                    ));
                }
                Some(Entry::Listening(state)) => state.clone(),
            };
            // Both ends are on this host and have no socket address.
            let here = SocketAddr::new(sim.current_host(), 0);
            let up = Rc::new(RefCell::new(Pipe::new(here, here)));
            let down = Rc::new(RefCell::new(Pipe::new(here, here)));
            net.pipes.push(Rc::downgrade(&up));
            net.pipes.push(Rc::downgrade(&down));
            drop(net);
            let server = UnixStream(TcpStream::new(here, here, up.clone(), down.clone()));
            let client = UnixStream(TcpStream::new(here, here, down, up));
            let mut listener = listener.borrow_mut();
            listener.backlog.push_back(server);
            if let Some(w) = listener.acceptor.take() {
                w.wake();
            }
            Ok(client)
        })
    }
}

impl AsyncRead for UnixStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.0).poll_read(cx, buf)
    }
}

impl AsyncWrite for UnixStream {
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

/// Removes the socket file at `path`.
pub async fn remove_unix_socket(path: &Path) -> io::Result<()> {
    remove_now(path)
}

/// Removes the socket file at `path`, ignoring errors.
pub fn remove_unix_socket_later(path: &Path) {
    let _ = remove_now(path);
}

fn remove_now(path: &Path) -> io::Result<()> {
    executor::with(|sim| match sim.net.borrow_mut().unix.remove(path) {
        Some(_) => Ok(()),
        None => Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("{} does not exist", path.display()),
        )),
    })
}
