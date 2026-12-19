//! TCP socket options, for the connections a server accepts
//! ([`ListenerOptions`](crate::transport::ListenerOptions)) and those a
//! client dials ([`Endpoint`](crate::client::Endpoint)).

use std::time::Duration;

/// TCP keep-alive (`SO_KEEPALIVE`) on a connection: after `idle` without
/// traffic, the kernel sends a probe every `interval`, and drops the
/// connection when `retries` probes in a row go unanswered. It finds a peer
/// that vanished (a killed node, a network partition) on a connection that
/// is otherwise idle, without HTTP/2 PINGs.
///
/// Off by default on both sides, as in tonic and gRPC C++. An interval or
/// retry count left unset keeps the operating system's value (on Linux,
/// `net.ipv4.tcp_keepalive_intvl` and `tcp_keepalive_probes`).
///
/// ```
/// # use std::time::Duration;
/// # use grpc_compio::transport::TcpKeepalive;
/// // Probe after 15 s idle, every 15 s, and give up after 9 probes, as
/// // grpc-go's server does.
/// let keepalive = TcpKeepalive::new(Duration::from_secs(15))
///     .interval(Duration::from_secs(15))
///     .retries(9);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TcpKeepalive {
    idle: Duration,
    interval: Option<Duration>,
    retries: Option<u32>,
}

impl TcpKeepalive {
    /// Keep-alive that sends its first probe after `idle` without traffic
    /// (`TCP_KEEPIDLE`; whole seconds on most systems).
    pub fn new(idle: Duration) -> Self {
        TcpKeepalive {
            idle,
            interval: None,
            retries: None,
        }
    }

    /// The time between probes (`TCP_KEEPINTVL`).
    pub fn interval(mut self, interval: Duration) -> Self {
        self.interval = Some(interval);
        self
    }

    /// How many unanswered probes drop the connection (`TCP_KEEPCNT`).
    pub fn retries(mut self, retries: u32) -> Self {
        self.retries = Some(retries);
        self
    }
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
}

impl Default for TcpOptions {
    fn default() -> Self {
        TcpOptions {
            nodelay: true,
            keepalive: None,
        }
    }
}

impl TcpOptions {
    /// Sets the options on `socket`.
    #[cfg(not(grpc_compio_sim))]
    pub(crate) fn apply(&self, socket: socket2::SockRef<'_>) -> std::io::Result<()> {
        socket.set_tcp_nodelay(self.nodelay)?;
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
