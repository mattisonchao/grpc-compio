//! What every TCP listening socket of a server gets, whether a
//! [`Listener`](super::listener::Listener) or the slots bind it: both IP
//! versions on an IPv6 address, and the system's largest accept queue. Go's
//! `net.Listen` and gRPC C++ set both the same way.

use std::net::SocketAddr;

/// `SOMAXCONN`: the backlog where the system's maximum can't be read.
#[cfg(unix)]
const SOMAXCONN: i32 = libc::SOMAXCONN;
/// Winsock's `SOMAXCONN`, which asks for "a reasonable maximum".
#[cfg(not(unix))]
const SOMAXCONN: i32 = i32::MAX;

/// Turns `IPV6_V6ONLY` off on an IPv6 `socket`, before it binds `addr`, so
/// `[::]` takes IPv4 clients too whatever the system's default
/// (`net.ipv6.bindv6only` on Linux), and an IPv4-mapped address binds. An
/// application that wants IPv6 only turns it back on in
/// [`ListenerOptions::configure`](super::ListenerOptions::configure).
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
