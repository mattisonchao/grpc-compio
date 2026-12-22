use super::*;

impl Endpoint {
    /// How many HTTP/2 connections a channel may open to one address when
    /// the server limits the streams of each, as `maxConnectionsPerSubchannel`
    /// does in gRPC's connection scaling (gRFC A105). Default 1; at most
    /// [`MAX_CONNECTIONS_PER_ADDRESS`](Self::MAX_CONNECTIONS_PER_ADDRESS); 0 and `None` count as 1.
    ///
    /// A call goes on the first connection with a stream to spare under the
    /// server's `SETTINGS_MAX_CONCURRENT_STREAMS`. When every one is at its
    /// limit, the channel opens another, up to this many; past that, or if
    /// the dial fails, the call waits on the least busy connection for a
    /// stream to end. Extra connections live on the channel's slot, like the
    /// first one, and close when the channel does. In a balanced channel the
    /// limit applies to each address. In a
    /// [`SlotAwareChannel`](super::super::SlotAwareChannel) it applies per address,
    /// and per slot for steered connections: each server slot it steers to
    /// gets up to this many.
    pub fn max_connections_per_address(mut self, max: impl Into<Option<usize>>) -> Self {
        self.max_connections = max
            .into()
            .unwrap_or(1)
            .clamp(1, Self::MAX_CONNECTIONS_PER_ADDRESS);
        self
    }

    /// The most connections [`max_connections_per_address`](Self::max_connections_per_address) allows.
    pub const MAX_CONNECTIONS_PER_ADDRESS: usize = 10;

    /// Sets `TCP_NODELAY` on each connection (on by default): gRPC sends
    /// small frames it wants delivered now, and without it they wait on
    /// delayed ACKs.
    pub fn tcp_nodelay(mut self, enabled: bool) -> Self {
        self.tcp.nodelay = enabled;
        self
    }

    /// Sends writes of at least `threshold` bytes zero-copy (io_uring
    /// `SEND_ZC`), as gRPC C++'s `GRPC_ARG_TCP_TX_ZEROCOPY_ENABLED` with
    /// its send-bytes threshold (C++ uses 16 KiB). `None`, the default,
    /// sends every write the ordinary way.
    ///
    /// Each such write is copied once into a buffer the kernel then sends
    /// from without copying it again; the buffer lives until the server
    /// acknowledges the data. That saves CPU on large messages over a real
    /// network, and gains nothing over loopback, where the kernel copies
    /// anyway. A few such buffers per connection may wait for
    /// acknowledgement at once; past that, the next large write waits.
    ///
    /// Applies on io_uring (Linux 6.0 or later for `SEND_ZC`; earlier
    /// kernels send the ordinary way) to the channel's TCP connections. Not
    /// to HTTP/3, Unix sockets or connectors of your own.
    pub fn tcp_tx_zerocopy(mut self, threshold: impl Into<Option<usize>>) -> Self {
        self.tcp.tx_zerocopy = threshold.into();
        self
    }

    /// Sets TCP keep-alive on each connection (off by default), so the
    /// channel finds a server that vanished without a word, a killed node
    /// or a network partition, even when no call is open and HTTP/2
    /// keep-alive PINGs are off.
    ///
    /// `idle` is the time without traffic before the first probe
    /// (`TCP_KEEPIDLE`; whole seconds on most systems); `None` turns
    /// keep-alive off. The interval and retry count, set with
    /// [`tcp_keepalive_interval`](Self::tcp_keepalive_interval) and
    /// [`tcp_keepalive_retries`](Self::tcp_keepalive_retries), keep the
    /// operating system's values when unset.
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

    /// The local (source) address of each connection: the socket binds to
    /// `address`, with a port the system picks, before it connects. `None`
    /// (the default) lets the system choose. As tonic's
    /// `Endpoint::local_address`.
    ///
    /// The address applies to the target's addresses of its family only:
    /// with an IPv4 local address, IPv6 addresses are dialed from the
    /// system's choice of source, and the other way round. It binds the UDP
    /// socket of an HTTP/3 connection too. A
    /// [`connector`](Self::connector) dials as it likes, so it doesn't
    /// apply there.
    ///
    /// ```
    /// use std::net::{IpAddr, Ipv4Addr};
    ///
    /// use grpc_compio::client::Endpoint;
    ///
    /// let endpoint = Endpoint::from_static("http://10.0.0.7:50051")
    ///     .local_address(IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
    /// # drop(endpoint);
    /// ```
    pub fn local_address(mut self, address: impl Into<Option<IpAddr>>) -> Self {
        self.tcp.local_address = address.into();
        self
    }

    /// How long a connection attempt runs alone before the next address is
    /// tried alongside it (Happy Eyeballs, RFC 8305 and gRFC A61): when the
    /// endpoint's target resolves to several addresses, and between the
    /// addresses of a balanced channel's `pick_first` policy. 250 ms by
    /// default. As gRPC C++'s connection attempt delay
    /// (`grpc.happy_eyeballs_connection_attempt_delay_ms`), it is clamped
    /// to between 100 ms and 2 s.
    ///
    /// ```
    /// use std::time::Duration;
    ///
    /// use grpc_compio::client::Endpoint;
    ///
    /// let endpoint = Endpoint::from_static("http://backend.example:50051")
    ///     .happy_eyeballs_delay(Duration::from_millis(100));
    /// # drop(endpoint);
    /// ```
    pub fn happy_eyeballs_delay(mut self, delay: Duration) -> Self {
        self.happy_eyeballs_delay = delay.clamp(
            Self::MIN_HAPPY_EYEBALLS_DELAY,
            Self::MAX_HAPPY_EYEBALLS_DELAY,
        );
        self
    }

    pub(super) const MIN_HAPPY_EYEBALLS_DELAY: Duration = Duration::from_millis(100);
    pub(super) const MAX_HAPPY_EYEBALLS_DELAY: Duration = Duration::from_secs(2);

    /// The Happy Eyeballs connection attempt delay.
    pub(crate) fn happy_eyeballs_delay_value(&self) -> Duration {
        self.happy_eyeballs_delay
    }

    /// Whether `TCP_NODELAY` is set on each connection
    /// ([`tcp_nodelay`](Self::tcp_nodelay)).
    pub fn get_tcp_nodelay(&self) -> bool {
        self.tcp.nodelay
    }

    /// The [`connect_timeout`](Self::connect_timeout) set, if any.
    pub fn get_connect_timeout(&self) -> Option<Duration> {
        self.connect_timeout
    }

    /// The TCP keep-alive idle time ([`tcp_keepalive`](Self::tcp_keepalive)):
    /// `None` while keep-alive is off.
    pub fn get_tcp_keepalive(&self) -> Option<Duration> {
        self.tcp.keepalive_time()
    }

    /// The [`tcp_keepalive_interval`](Self::tcp_keepalive_interval) set, if
    /// any.
    pub fn get_tcp_keepalive_interval(&self) -> Option<Duration> {
        self.tcp.keepalive_interval()
    }

    /// The [`tcp_keepalive_retries`](Self::tcp_keepalive_retries) set, if
    /// any.
    pub fn get_tcp_keepalive_retries(&self) -> Option<u32> {
        self.tcp.keepalive_retries()
    }

    /// The `TCP_USER_TIMEOUT` each connection gets
    /// ([`tcp_user_timeout`](Self::tcp_user_timeout)): the one set, else the
    /// [`keep_alive_timeout`](Self::keep_alive_timeout) while keep-alive
    /// PINGs are on (gRFC A18). `None` when neither applies.
    pub fn get_tcp_user_timeout(&self) -> Option<Duration> {
        self.tcp_options().user_timeout()
    }

    /// Sets `TCP_USER_TIMEOUT` on each connection (gRFC A18): how long data
    /// the channel sent may go unacknowledged before the kernel drops the
    /// connection, so a server that stopped acknowledging (a killed node, a
    /// network that drops packets) is found without waiting for keep-alive.
    /// Whole milliseconds.
    ///
    /// Unset, it is the [`keep_alive_timeout`](Self::keep_alive_timeout)
    /// (20 s by default) while keep-alive PINGs are on
    /// ([`http2_keep_alive_interval`](Self::http2_keep_alive_interval), off
    /// by default), else left unset, as in gRPC C++. `None` leaves the
    /// option unset.
    ///
    /// Linux only: elsewhere the setting does nothing.
    pub fn tcp_user_timeout(mut self, timeout: impl Into<Option<Duration>>) -> Self {
        self.tcp.set_user_timeout(timeout.into());
        self
    }

    /// The TCP options set on each connection, with the user timeout that
    /// follows the keep-alive (gRFC A18).
    pub(crate) fn tcp_options(&self) -> TcpOptions {
        let mut tcp = self.tcp;
        tcp.set_keepalive_user_timeout(self.keep_alive().map(|keep_alive| keep_alive.timeout));
        tcp
    }
}
