//! The credentials of the process at the other end of a Unix domain socket.

/// The credentials of the process at the other end of a Unix domain socket
/// connection, as the kernel reported them when the server accepted it
/// (tonic's `UCred`). [`Request::peer_cred`](crate::Request::peer_cred)
/// gives them for a call.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct UCred {
    uid: u32,
    gid: u32,
    pid: Option<i32>,
}

impl UCred {
    /// The peer's effective user ID.
    pub fn uid(&self) -> u32 {
        self.uid
    }

    /// The peer's effective group ID.
    pub fn gid(&self) -> u32 {
        self.gid
    }

    /// The peer's process ID, where the system reports it: Linux and
    /// Android do; macOS and the BSDs don't. `None` too when the peer is
    /// in a PID namespace this process can't see.
    pub fn pid(&self) -> Option<i32> {
        self.pid
    }
}

/// The credentials of the peer on the connected Unix socket `fd`; `None`
/// where the system can't say. Linux and Android read `SO_PEERCRED`
/// (rustix), macOS and the BSDs `getpeereid` (nix, no pid); other Unix
/// systems give `None`.
#[cfg(not(compio_sim))]
pub(crate) fn of(fd: impl std::os::fd::AsFd) -> Option<UCred> {
    #[cfg(any(target_os = "linux", target_os = "android"))]
    {
        let cred = rustix::net::sockopt::socket_peercred(fd).ok()?;
        let pid = cred.pid.as_raw_nonzero().get();
        Some(UCred {
            uid: cred.uid.as_raw(),
            gid: cred.gid.as_raw(),
            // The kernel says 0 for a peer outside our PID namespace.
            pid: (pid > 0).then_some(pid),
        })
    }
    #[cfg(any(
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "dragonfly"
    ))]
    {
        let (uid, gid) = nix::unistd::getpeereid(fd).ok()?;
        Some(UCred {
            uid: uid.as_raw(),
            gid: gid.as_raw(),
            pid: None,
        })
    }
    #[cfg(not(any(
        target_os = "linux",
        target_os = "android",
        target_os = "macos",
        target_os = "ios",
        target_os = "freebsd",
        target_os = "openbsd",
        target_os = "netbsd",
        target_os = "dragonfly"
    )))]
    {
        let _ = fd;
        None
    }
}

#[cfg(all(test, not(compio_sim), any(target_os = "linux", target_os = "android")))]
mod tests;
