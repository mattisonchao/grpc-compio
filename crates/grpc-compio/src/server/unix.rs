//! Serving on Unix domain sockets.

use std::io;
use std::path::{Path, PathBuf};

use crate::rt;

/// A listening Unix socket that removes its file when dropped.
#[derive(Debug)]
pub(crate) struct UnixListener {
    inner: rt::UnixListener,
    path: PathBuf,
}

impl UnixListener {
    /// Binds the socket file at `path`.
    ///
    /// A socket file left behind by a server that is gone (connects to it are
    /// refused) is replaced. A socket that a live server listens on, or a
    /// file that is not a socket, fails with `AddrInUse`.
    pub(crate) async fn bind(path: &Path) -> io::Result<Self> {
        let inner = match rt::UnixListener::bind(path).await {
            Err(e) if e.kind() == io::ErrorKind::AddrInUse => {
                match rt::UnixStream::connect(path).await {
                    Err(refused) if refused.kind() == io::ErrorKind::ConnectionRefused => {
                        rt::remove_unix_socket(path).await.map_err(|_| e)?;
                        tracing::debug!(path = %path.display(), "replaced a stale socket file");
                        rt::UnixListener::bind(path).await?
                    }
                    _ => return Err(e),
                }
            }
            bound => bound?,
        };
        Ok(UnixListener {
            inner,
            path: path.to_owned(),
        })
    }

    pub(crate) fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) async fn accept(&self) -> io::Result<rt::UnixStream> {
        self.inner.accept().await
    }

    /// Closes the socket now and removes its file from the simulated disk
    /// in the returned future, so a server's shutdown can wait for it.
    #[cfg(compio_sim)]
    pub(crate) fn close(mut self) -> impl Future<Output = ()> + use<> {
        // An empty path tells `drop` the file is taken care of.
        let path = std::mem::take(&mut self.path);
        drop(self);
        async move {
            let _ = rt::remove_unix_socket(&path).await;
        }
    }
}

impl Drop for UnixListener {
    fn drop(&mut self) {
        if !self.path.as_os_str().is_empty() {
            // An error means the file is gone already.
            rt::remove_unix_socket_later(&self.path);
        }
    }
}
