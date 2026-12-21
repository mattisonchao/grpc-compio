//! gRFC A80's TCP metrics for one connection: each socket read and the
//! bytes each flush writes, as they happen, its opening and closing, and on Linux what the kernel's
//! `TCP_INFO` says about it.
//!
//! `TCP_INFO` is sampled when the connection reads or writes, once the
//! sampling time has come (first at 10–110 % of
//! [`RECORD_INTERVAL`], then every 90–110 %), and once more when the
//! socket closes, with no timer of its own: a connection with no I/O at
//! all is sampled only when it closes. Counters record what changed since
//! the last sample.

#[cfg(all(target_os = "linux", not(compio_sim)))]
use std::cell::Cell;
use std::net::SocketAddr;
use std::rc::Rc;
#[cfg(all(target_os = "linux", not(compio_sim)))]
use std::time::{Duration, Instant};

use crate::metrics::{
    MetricsScope, TCP_CONNECTION_COUNT, TCP_CONNECTIONS_CREATED, TCP_READ_SIZE, TCP_SYSCALL_READS,
    TCP_SYSCALL_WRITES, TCP_WRITE_SIZE,
};
use crate::rt::{self, Socket, TcpObserver};

/// How often `TCP_INFO` is sampled, on average (gRFC A80's default).
#[cfg(all(target_os = "linux", not(compio_sim)))]
const RECORD_INTERVAL: Duration = Duration::from_secs(300);

/// Records the gRFC A80 metrics of `stream` into `scope`, a scope without
/// `grpc.target`, from now until it closes. Nothing when `scope` has no
/// recorder.
pub(crate) fn observe(stream: &mut rt::TcpStream, scope: &MetricsScope) {
    if !scope.is_enabled() {
        return;
    }
    let telemetry = TcpTelemetry::new(scope.clone(), stream.local_addr(), stream.peer_addr());
    let labels = telemetry.labels();
    scope.add_counter(&TCP_CONNECTIONS_CREATED, 1, &[], &labels);
    scope.add_up_down_counter(&TCP_CONNECTION_COUNT, 1, &[], &labels);
    stream.observe(Rc::new(telemetry));
}

/// One connection's metrics.
struct TcpTelemetry {
    scope: MetricsScope,
    /// `network.local.address`, `.local.port`, `.peer.address`,
    /// `.peer.port`.
    network: [String; 4],
    #[cfg(all(target_os = "linux", not(compio_sim)))]
    sampling: Sampling,
}

impl TcpTelemetry {
    fn new(scope: MetricsScope, local: SocketAddr, peer: SocketAddr) -> Self {
        TcpTelemetry {
            scope,
            network: [
                local.ip().to_string(),
                local.port().to_string(),
                peer.ip().to_string(),
                peer.port().to_string(),
            ],
            #[cfg(all(target_os = "linux", not(compio_sim)))]
            sampling: Sampling::new(),
        }
    }

    fn labels(&self) -> [&str; 4] {
        let [a, b, c, d] = &self.network;
        [a, b, c, d]
    }

    /// Samples `TCP_INFO` if its time has come (or `last`, as the socket
    /// closes).
    #[cfg_attr(
        not(all(target_os = "linux", not(compio_sim))),
        allow(unused_variables)
    )]
    fn maybe_sample(&self, socket: Socket<'_>, last: bool) {
        #[cfg(all(target_os = "linux", not(compio_sim)))]
        {
            let now = rt::now();
            if last || now >= self.sampling.next.get() {
                self.sampling.next.set(now + jittered(0.9, 1.1));
                if let Ok(info) = socket.tcp_info() {
                    self.sampling
                        .record(&self.scope, &self.labels(), info, last);
                }
            }
        }
    }
}

impl TcpObserver for TcpTelemetry {
    fn read(&self, n: usize, socket: Socket<'_>) {
        let labels = self.labels();
        self.scope.add_counter(&TCP_SYSCALL_READS, 1, &[], &labels);
        self.scope
            .record_histogram(&TCP_READ_SIZE, n as f64, &[], &labels);
        self.maybe_sample(socket, false);
    }

    fn wrote(&self, n: usize, socket: Socket<'_>) {
        let labels = self.labels();
        self.scope.add_counter(&TCP_SYSCALL_WRITES, 1, &[], &labels);
        self.scope
            .record_histogram(&TCP_WRITE_SIZE, n as f64, &[], &labels);
        self.maybe_sample(socket, false);
    }

    fn closed(&self, socket: Socket<'_>) {
        self.maybe_sample(socket, true);
        let labels = self.labels();
        self.scope
            .add_up_down_counter(&TCP_CONNECTION_COUNT, -1, &[], &labels);
    }
}

/// A duration of `low` to `high` times [`RECORD_INTERVAL`], at random.
#[cfg(all(target_os = "linux", not(compio_sim)))]
fn jittered(low: f64, high: f64) -> Duration {
    let unit = rt::random_u64() as f64 / u64::MAX as f64;
    RECORD_INTERVAL.mul_f64(low + (high - low) * unit)
}

/// When `TCP_INFO` is sampled next, and what the last sample said.
#[cfg(all(target_os = "linux", not(compio_sim)))]
struct Sampling {
    next: Cell<Instant>,
    last: Cell<Option<crate::rt::tcp_info::TcpInfo>>,
}

#[cfg(all(target_os = "linux", not(compio_sim)))]
impl Sampling {
    fn new() -> Self {
        Sampling {
            next: Cell::new(rt::now() + jittered(0.1, 1.1)),
            last: Cell::new(None),
        }
    }

    /// Records `info`: the gauges as they are, the counters by what changed
    /// since the last sample; at `close`, the recurring retransmits too.
    fn record(
        &self,
        scope: &MetricsScope,
        labels: &[&str; 4],
        info: crate::rt::tcp_info::TcpInfo,
        close: bool,
    ) {
        use crate::metrics::{
            TCP_BYTES_RETRANSMITTED, TCP_BYTES_SENT, TCP_DELIVERY_RATE, TCP_MIN_RTT,
            TCP_PACKETS_RETRANSMITTED, TCP_PACKETS_SENT, TCP_PACKETS_SPURIOUS_RETRANSMITTED,
            TCP_RECURRING_RETRANSMITS,
        };
        let before = self.last.replace(Some(info));
        if let Some(rtt) = info.min_rtt {
            scope.record_histogram(&TCP_MIN_RTT, rtt.as_secs_f64(), &[], labels);
        }
        if let Some(rate) = info.delivery_rate {
            scope.record_histogram(&TCP_DELIVERY_RATE, rate as f64, &[], labels);
        }
        let counters = [
            (
                &TCP_PACKETS_SENT,
                info.data_segs_out.map(u64::from),
                before.and_then(|b| b.data_segs_out).map(u64::from),
            ),
            (
                &TCP_PACKETS_RETRANSMITTED,
                Some(u64::from(info.total_retrans)),
                before.map(|b| u64::from(b.total_retrans)),
            ),
            (
                &TCP_PACKETS_SPURIOUS_RETRANSMITTED,
                info.dsack_dups.map(u64::from),
                before.and_then(|b| b.dsack_dups).map(u64::from),
            ),
            (
                &TCP_BYTES_SENT,
                info.bytes_sent,
                before.and_then(|b| b.bytes_sent),
            ),
            (
                &TCP_BYTES_RETRANSMITTED,
                info.bytes_retrans,
                before.and_then(|b| b.bytes_retrans),
            ),
        ];
        for (metric, now, then) in counters {
            let delta = now.unwrap_or(0).saturating_sub(then.unwrap_or(0));
            if delta > 0 {
                scope.add_counter(metric, delta, &[], labels);
            }
        }
        if close && info.retransmits > 0 {
            let retransmits = u64::from(info.retransmits);
            scope.add_counter(&TCP_RECURRING_RETRANSMITS, retransmits, &[], labels);
        }
    }
}

#[cfg(all(test, target_os = "linux", not(compio_sim)))]
mod sampling_tests;
