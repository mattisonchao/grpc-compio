//! TCP socket options, for the connections a server accepts
//! (`ListenerOptions`, `Server`) and those a client dials (`Endpoint`,
//! `TcpConnector`).

use std::net::{IpAddr, SocketAddr};
use std::time::Duration;

/// TCP keep-alive (`SO_KEEPALIVE`) on a connection: after `idle` without
/// traffic, the kernel sends a probe every `interval`, and drops the
/// connection when `retries` probes in a row go unanswered. An interval or
/// retry count left unset keeps the operating system's value (on Linux,
/// `net.ipv4.tcp_keepalive_intvl` and `tcp_keepalive_probes`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TcpKeepalive {
    idle: Duration,
    interval: Option<Duration>,
    retries: Option<u32>,
}

/// The options set on each TCP connection a listener accepts or an endpoint
/// dials. The simulated network has no sockets and ignores them.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TcpOptions {
    /// `TCP_NODELAY`: gRPC sends small frames it wants delivered now, and
    /// without it they wait on delayed ACKs. On by default, as in tonic,
    /// grpc-go and gRPC C++.
    pub(crate) nodelay: bool,
    pub(crate) keepalive: Option<TcpKeepalive>,
    /// `TCP_KEEPINTVL` and `TCP_KEEPCNT` set before keep-alive is turned
    /// on: tonic's three setters may come in any order.
    keepalive_interval: Option<Duration>,
    keepalive_retries: Option<u32>,
    /// Writes of at least this many bytes go zero-copy (io_uring `SEND_ZC`);
    /// `None`, the default, sends every write the ordinary way.
    pub(crate) tx_zerocopy: Option<usize>,
    /// The client's source address: a dialing socket binds to it (any
    /// port) before it connects. Unused on a server.
    pub(crate) local_address: Option<IpAddr>,
    /// `TCP_USER_TIMEOUT`, as set; see [`user_timeout`](Self::user_timeout).
    user_timeout: UserTimeout,
    /// What an unset user timeout is: the HTTP/2 keep-alive timeout while
    /// keep-alive PINGs are on, as gRFC A18 has it. The server or endpoint
    /// that owns these options keeps it in step with its keep-alive.
    keepalive_user_timeout: Option<Duration>,
}

/// Whether `TCP_USER_TIMEOUT` was set, or follows the keep-alive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum UserTimeout {
    /// Unset: the keep-alive timeout while HTTP/2 keep-alive is on, else
    /// the operating system's behavior.
    #[default]
    FromKeepalive,
    /// Set by the application; `None` leaves the option unset.
    Set(Option<Duration>),
}

impl Default for TcpOptions {
    fn default() -> Self {
        TcpOptions {
            nodelay: true,
            keepalive: None,
            keepalive_interval: None,
            keepalive_retries: None,
            tx_zerocopy: None,
            local_address: None,
            user_timeout: UserTimeout::FromKeepalive,
            keepalive_user_timeout: None,
        }
    }
}

impl TcpOptions {
    /// Turns keep-alive on with its first probe after `idle` (`None` turns
    /// it off), keeping the interval and retries set so far.
    pub(crate) fn set_keepalive_time(&mut self, idle: Option<Duration>) {
        self.keepalive = idle.map(|idle| TcpKeepalive {
            idle,
            interval: self.keepalive_interval,
            retries: self.keepalive_retries,
        });
    }

    /// The time between probes, now or once keep-alive is on.
    pub(crate) fn set_keepalive_interval(&mut self, interval: Option<Duration>) {
        self.keepalive_interval = interval;
        if let Some(keepalive) = &mut self.keepalive {
            keepalive.interval = interval;
        }
    }

    /// How many unanswered probes drop the connection, now or once
    /// keep-alive is on.
    pub(crate) fn set_keepalive_retries(&mut self, retries: Option<u32>) {
        self.keepalive_retries = retries;
        if let Some(keepalive) = &mut self.keepalive {
            keepalive.retries = retries;
        }
    }

    /// Where a socket dialing `peer` binds before it connects: the local
    /// address, with any port, when it is of `peer`'s family. One of the
    /// other family isn't used for `peer` (as tonic), so a dual-stack
    /// target still reaches its addresses of the other family.
    pub(crate) fn bind_address(&self, peer: SocketAddr) -> Option<SocketAddr> {
        let local = self.local_address?;
        (local.is_ipv4() == peer.is_ipv4()).then_some(SocketAddr::new(local, 0))
    }

    /// The keep-alive idle time, while keep-alive is on.
    #[cfg(feature = "client")]
    pub(crate) fn keepalive_time(&self) -> Option<Duration> {
        self.keepalive.as_ref().map(|keepalive| keepalive.idle)
    }

    /// The interval set between probes.
    #[cfg(feature = "client")]
    pub(crate) fn keepalive_interval(&self) -> Option<Duration> {
        self.keepalive_interval
    }

    /// The retries set.
    #[cfg(feature = "client")]
    pub(crate) fn keepalive_retries(&self) -> Option<u32> {
        self.keepalive_retries
    }

    /// Sets `TCP_USER_TIMEOUT`: how long sent data may go unacknowledged
    /// before the kernel drops the connection. `None` leaves the option
    /// unset, whatever the keep-alive.
    pub(crate) fn set_user_timeout(&mut self, timeout: Option<Duration>) {
        self.user_timeout = UserTimeout::Set(timeout);
    }

    /// The user timeout to use when none is set: the HTTP/2 keep-alive
    /// timeout if keep-alive PINGs are on (`Some`), as gRFC A18 says.
    pub(crate) fn set_keepalive_user_timeout(&mut self, ping_timeout: Option<Duration>) {
        self.keepalive_user_timeout = ping_timeout;
    }

    /// The `TCP_USER_TIMEOUT` these options set, if any: the one set, else
    /// the keep-alive's.
    pub(crate) fn user_timeout(&self) -> Option<Duration> {
        match self.user_timeout {
            UserTimeout::FromKeepalive => self.keepalive_user_timeout,
            UserTimeout::Set(timeout) => timeout,
        }
    }

    /// Sets the options on `socket`.
    pub(crate) fn apply(&self, socket: socket2::SockRef<'_>) -> std::io::Result<()> {
        socket.set_tcp_nodelay(self.nodelay)?;
        // Linux (and Android) only; elsewhere the setting does nothing.
        #[cfg(any(target_os = "linux", target_os = "android"))]
        if let Some(timeout) = self.user_timeout() {
            socket.set_tcp_user_timeout(Some(timeout))?;
        }
        match &self.keepalive {
            // Sockets start without keep-alive.
            None => Ok(()),
            Some(keepalive) => {
                let mut params = socket2::TcpKeepalive::new().with_time(keepalive.idle);
                if let Some(interval) = keepalive.interval {
                    params = params.with_interval(interval);
                }
                if let Some(retries) = keepalive.retries {
                    params = params.with_retries(retries);
                }
                socket.set_tcp_keepalive(&params)
            }
        }
    }
}

#[cfg(test)]
mod tests;
