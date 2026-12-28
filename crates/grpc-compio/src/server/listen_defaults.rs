//! What every TCP listening socket of a server gets, whether a
//! [`Listener`](super::listener::Listener) or the slots bind it: both IP
//! versions on an IPv6 address, and the system's largest accept queue. Go's
//! `net.Listen` and gRPC C++ set both the same way. A server may change
//! either ([`ListenSettings`]). And how long a server's start waits for a
//! port it asked for that is still held.

use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::time::Duration;

use crate::rt;

/// How long a server's start waits for a port it asked for to come free
/// before it fails. A process killed a moment ago can still hold its
/// listening sockets: with io_uring, the kernel tears a dead process's ring
/// down asynchronously, after the process is gone, and the sockets the
/// ring holds (an accept in flight) close only then. Measured on Linux
/// 6.18, a start right after the old process was reaped found the port free
/// again some 10-15 ms later at the median, 113 ms at most (#278). A
/// server started again at once, by a supervisor after a crash, waits that
/// out; a port that is really held fails the start this much later.
pub(crate) const HELD_PORT_WAIT: Duration = Duration::from_secs(1);

/// How often a held port is tried again meanwhile.
const HELD_PORT_RETRY: Duration = Duration::from_millis(10);

/// How long a server's bind of `addr` waits while the port is held:
/// [`HELD_PORT_WAIT`] for a port asked for, none for port 0, where the
/// system picks a free one (and `AddrInUse` means none is left).
pub(crate) fn held_port_wait(addr: SocketAddr) -> Duration {
    if addr.port() == 0 {
        return Duration::ZERO;
    }
    HELD_PORT_WAIT
}

/// Runs `attempt` (a bind, or a probe of the port) again every few
/// milliseconds while it fails with `AddrInUse`, until `limit` has passed;
/// then that error is the result. It sleeps on the runtime
/// ([`rt::sleep`]), so the thread runs other tasks meanwhile, and on
/// compio-sim the simulated clock drives it.
pub(crate) async fn while_held<T, F>(
    limit: Duration,
    mut attempt: impl FnMut() -> F,
) -> io::Result<T>
where
    F: Future<Output = io::Result<T>>,
{
    let deadline = rt::now() + limit;
    loop {
        match attempt().await {
            Err(error) if error.kind() == io::ErrorKind::AddrInUse && rt::now() < deadline => {
                rt::sleep(HELD_PORT_RETRY).await;
            }
            done => return done,
        }
    }
}

/// What a server changes of the defaults for the sockets it binds on its
/// [`listen`](super::Server::listen) address, from
/// [`Server::listen_backlog`](super::Server::listen_backlog) and
/// [`Server::listen_only_v6`](super::Server::listen_only_v6). The same on
/// every slot.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ListenSettings {
    /// `listen`'s backlog; `None` for the system's largest ([`backlog`]).
    pub(crate) backlog: Option<u32>,
    /// Whether an IPv6 address takes IPv6 clients alone (`IPV6_V6ONLY`).
    pub(crate) only_v6: bool,
}

impl ListenSettings {
    /// The backlog to listen with. One above `i32::MAX` is capped to it;
    /// the kernel caps any to its own maximum anyway.
    pub(crate) fn backlog(self) -> i32 {
        match self.backlog {
            Some(backlog) => i32::try_from(backlog).unwrap_or(i32::MAX),
            None => backlog(),
        }
    }
}

/// Sets which IP versions an IPv6 `socket` takes before it binds `addr`:
/// IPv6 alone for `only_v6`, else both ([`set_dual_stack`]). TCP and UDP
/// sockets alike. An IPv4 socket is left alone.
pub(crate) fn set_ip_versions(
    socket: &socket2::Socket,
    addr: SocketAddr,
    only_v6: bool,
) -> io::Result<()> {
    if only_v6 && addr.is_ipv6() {
        return socket.set_only_v6(true);
    }
    set_dual_stack(socket, addr);
    Ok(())
}

/// `SOMAXCONN`: the backlog where the system's maximum can't be read.
#[cfg(unix)]
const SOMAXCONN: i32 = libc::SOMAXCONN;
/// Winsock's `SOMAXCONN`, which asks for "a reasonable maximum".
#[cfg(not(unix))]
const SOMAXCONN: i32 = i32::MAX;

/// Turns `IPV6_V6ONLY` off on an IPv6 `socket`, before it binds `addr`, so
/// `[::]` takes IPv4 clients too whatever the system's default
/// (`net.ipv6.bindv6only` on Linux), and an IPv4-mapped address binds. An
/// application that wants IPv6 only says so with
/// [`Server::listen_only_v6`](super::Server::listen_only_v6), or turns it
/// back on in [`ListenerOptions::configure`](super::ListenerOptions::configure).
pub(crate) fn set_dual_stack(socket: &socket2::Socket, addr: SocketAddr) {
    if addr.is_ipv6() {
        // Where the system refuses it (OpenBSD), the socket stays IPv6 only.
        let _ = socket.set_only_v6(false);
    }
}

/// The backlog for `listen`: the system's maximum (`net.core.somaxconn` on
/// Linux), read once. A bigger value would only be capped to it.
pub(crate) fn backlog() -> i32 {
    // Read once per process, by whichever slot binds first.
    static BACKLOG: std::sync::OnceLock<i32> = std::sync::OnceLock::new();
    *BACKLOG.get_or_init(system_backlog)
}

/// `/proc/sys/net/core/somaxconn`. compio-sim has no such file to read.
#[cfg(all(any(target_os = "linux", target_os = "android"), not(compio_sim)))]
fn system_backlog() -> i32 {
    backlog_from_somaxconn(
        std::fs::read_to_string("/proc/sys/net/core/somaxconn")
            .ok()
            .as_deref(),
    )
}

/// The backlog for the contents of `/proc/sys/net/core/somaxconn`, or
/// `SOMAXCONN` for no file, a value that isn't a number or 0. The kernel
/// keeps the value in an `int`.
#[cfg_attr(
    not(all(any(target_os = "linux", target_os = "android"), not(compio_sim))),
    allow(dead_code)
)]
fn backlog_from_somaxconn(contents: Option<&str>) -> i32 {
    match contents.map(|text| text.trim().parse::<u64>()) {
        Some(Ok(0)) | Some(Err(_)) | None => SOMAXCONN,
        Some(Ok(max)) => i32::try_from(max).unwrap_or(i32::MAX),
    }
}

/// The `kern.ipc` sysctl that holds the largest backlog (macOS, FreeBSD).
#[cfg(all(any(target_vendor = "apple", target_os = "freebsd"), not(compio_sim)))]
// sysctlbyname with pointers: neither std nor socket2 reads sysctls.
#[allow(unsafe_code)]
fn system_backlog() -> i32 {
    #[cfg(target_vendor = "apple")]
    const NAME: &std::ffi::CStr = c"kern.ipc.somaxconn";
    #[cfg(target_os = "freebsd")]
    const NAME: &std::ffi::CStr = c"kern.ipc.soacceptqueue";
    let mut value: u32 = 0;
    let mut size = std::mem::size_of::<u32>();
    // SAFETY: NAME is NUL-terminated; the kernel writes at most `size`
    // bytes to `value`, and sets no new value (null pointer, length 0).
    let status = unsafe {
        libc::sysctlbyname(
            NAME.as_ptr(),
            (&raw mut value).cast(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    if status != 0 || value == 0 {
        return SOMAXCONN;
    }
    // These kernels keep the backlog in 16 bits, so a bigger value would wrap.
    i32::from(u16::try_from(value).unwrap_or(u16::MAX))
}

/// Elsewhere, and on compio-sim: `SOMAXCONN`.
#[cfg(any(
    compio_sim,
    not(any(
        target_os = "linux",
        target_os = "android",
        target_vendor = "apple",
        target_os = "freebsd"
    ))
))]
fn system_backlog() -> i32 {
    SOMAXCONN
}

#[cfg(all(test, not(compio_sim)))]
pub(super) mod tests;
