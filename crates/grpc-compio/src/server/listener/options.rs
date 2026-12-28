//! [`ListenerOptions`]' builder: the options of the listening socket, and
//! those of each connection it accepts.

use std::fmt;
use std::io;
use std::time::Duration;

use super::ListenerOptions;
use crate::server::listen_defaults;
use crate::transport::tcp::TcpOptions;

impl fmt::Debug for ListenerOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ListenerOptions")
            .field("reuse_port", &self.reuse_port)
            .field("configure", &self.configure.is_some())
            .field("tcp_nodelay", &self.tcp.nodelay)
            .field("tcp_keepalive", &self.tcp.keepalive)
            .field("tcp_user_timeout", &self.tcp.user_timeout())
            .finish()
    }
}

impl ListenerOptions {
    /// Default options: a plain listening socket.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets `SO_REUSEPORT`, so each slot can bind its own socket on the same
    /// port and the kernel spreads connections across them (Linux). Bind the
    /// first slot's socket before the others, so a port that is really in
    /// use still fails.
    pub fn reuse_port(mut self, enabled: bool) -> Self {
        self.reuse_port = enabled;
        self
    }

    /// Sets `TCP_NODELAY` on each accepted connection (on by default): gRPC
    /// sends small frames it wants delivered now, and without it they wait
    /// on delayed ACKs.
    pub fn tcp_nodelay(mut self, enabled: bool) -> Self {
        self.tcp.nodelay = enabled;
        self
    }

    /// Sets TCP keep-alive on each accepted connection (off by default, as
    /// in tonic and gRPC C++), so the server finds clients that vanished
    /// without a word, a killed node or a network partition, even on idle
    /// connections and without HTTP/2 PINGs.
    ///
    /// `idle` is the time without traffic before the first probe
    /// (`TCP_KEEPIDLE`; whole seconds on most systems); `None` turns
    /// keep-alive off. The interval and retry count, set with
    /// [`tcp_keepalive_interval`](Self::tcp_keepalive_interval) and
    /// [`tcp_keepalive_retries`](Self::tcp_keepalive_retries), keep the
    /// operating system's values when unset.
    ///
    /// ```
    /// # use std::time::Duration;
    /// # use grpc_compio::server::ListenerOptions;
    /// // Probe after 15 s idle, every 15 s, and give up after 9 probes, as
    /// // grpc-go's server does.
    /// let options = ListenerOptions::new()
    ///     .tcp_keepalive(Duration::from_secs(15))
    ///     .tcp_keepalive_interval(Duration::from_secs(15))
    ///     .tcp_keepalive_retries(9);
    /// ```
    pub fn tcp_keepalive(mut self, idle: impl Into<Option<Duration>>) -> Self {
        self.tcp.set_keepalive_time(idle.into());
        self
    }

    /// The time between TCP keep-alive probes (`TCP_KEEPINTVL`), once
    /// [`tcp_keepalive`](Self::tcp_keepalive) turns it on. `None` keeps the
    /// operating system's value.
    pub fn tcp_keepalive_interval(mut self, interval: impl Into<Option<Duration>>) -> Self {
        self.tcp.set_keepalive_interval(interval.into());
        self
    }

    /// How many unanswered TCP keep-alive probes drop the connection
    /// (`TCP_KEEPCNT`), once [`tcp_keepalive`](Self::tcp_keepalive) turns it
    /// on. `None` keeps the operating system's value.
    pub fn tcp_keepalive_retries(mut self, retries: impl Into<Option<u32>>) -> Self {
        self.tcp.set_keepalive_retries(retries.into());
        self
    }

    /// Sets `TCP_USER_TIMEOUT` on each accepted connection (gRFC A18): how
    /// long data the server sent may go unacknowledged before the kernel
    /// drops the connection, so a client that stopped acknowledging is
    /// found without waiting for keep-alive. Whole milliseconds.
    ///
    /// Unset, the server that serves the listener sets its HTTP/2
    /// keep-alive timeout ([`Server::http2_keepalive_timeout`], 20 s by
    /// default) while its keep-alive PINGs are on
    /// ([`Server::http2_keepalive_interval`], on by default), as gRPC C++
    /// does. `None` leaves the option unset.
    ///
    /// Linux only: elsewhere the setting does nothing.
    ///
    /// [`Server::http2_keepalive_timeout`]: crate::server::Server::http2_keepalive_timeout
    /// [`Server::http2_keepalive_interval`]: crate::server::Server::http2_keepalive_interval
    pub fn tcp_user_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.tcp.set_user_timeout(timeout.into());
        self
    }

    /// Sets both TCP options at once.
    pub(crate) fn tcp(mut self, tcp: TcpOptions) -> Self {
        self.tcp = tcp;
        self
    }

    /// Sets the backlog and the IP versions of an IPv6 address, as the
    /// server that binds the listener has them.
    pub(crate) fn listen(mut self, settings: listen_defaults::ListenSettings) -> Self {
        self.listen = settings;
        self
    }

    /// Runs `f` on the socket before it is bound, to set any other option
    /// (for example `SO_INCOMING_CPU`, or a reuseport BPF program).
    pub fn configure(
        mut self,
        f: impl FnOnce(&socket2::Socket) -> io::Result<()> + 'static,
    ) -> Self {
        self.configure = Some(Box::new(f));
        self
    }
}
