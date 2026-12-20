//! `getsockopt(TCP_INFO)`: what the kernel knows about a TCP connection,
//! for gRFC A80's per-connection metrics. Linux only, and never under
//! compio-sim, whose sockets have no kernel behind them.
//!
//! This is the one place that reads `TCP_INFO`, and the only `unsafe` in
//! `rt`: neither std, socket2 nor rustix offers `TCP_INFO`, and libc's
//! `tcp_info` stops before the fields A80 needs (`tcpi_delivery_rate`,
//! `tcpi_bytes_sent`, `tcpi_bytes_retrans`, `tcpi_dsack_dups`).

use std::io;
use std::mem::{offset_of, size_of};
use std::os::fd::{AsRawFd, BorrowedFd};
use std::time::Duration;

/// The start of Linux's `struct tcp_info` (`include/uapi/linux/tcp.h`), up
/// to `tcpi_dsack_dups` (Linux 5.4). A kernel that knows fewer fields
/// fills fewer: [`tcp_info`] only reads what it filled.
#[repr(C)]
#[derive(Default)]
struct RawTcpInfo {
    tcpi_state: u8,
    tcpi_ca_state: u8,
    tcpi_retransmits: u8,
    tcpi_probes: u8,
    tcpi_backoff: u8,
    tcpi_options: u8,
    /// `tcpi_snd_wscale:4, tcpi_rcv_wscale:4`, then
    /// `tcpi_delivery_rate_app_limited:1, tcpi_fastopen_client_fail:2`.
    tcpi_bitfields: [u8; 2],
    tcpi_rto: u32,
    tcpi_ato: u32,
    tcpi_snd_mss: u32,
    tcpi_rcv_mss: u32,
    tcpi_unacked: u32,
    tcpi_sacked: u32,
    tcpi_lost: u32,
    tcpi_retrans: u32,
    tcpi_fackets: u32,
    tcpi_last_data_sent: u32,
    tcpi_last_ack_sent: u32,
    tcpi_last_data_recv: u32,
    tcpi_last_ack_recv: u32,
    tcpi_pmtu: u32,
    tcpi_rcv_ssthresh: u32,
    tcpi_rtt: u32,
    tcpi_rttvar: u32,
    tcpi_snd_ssthresh: u32,
    tcpi_snd_cwnd: u32,
    tcpi_advmss: u32,
    tcpi_reordering: u32,
    tcpi_rcv_rtt: u32,
    tcpi_rcv_space: u32,
    tcpi_total_retrans: u32,
    tcpi_pacing_rate: u64,
    tcpi_max_pacing_rate: u64,
    tcpi_bytes_acked: u64,
    tcpi_bytes_received: u64,
    tcpi_segs_out: u32,
    tcpi_segs_in: u32,
    tcpi_notsent_bytes: u32,
    tcpi_min_rtt: u32,
    tcpi_data_segs_in: u32,
    tcpi_data_segs_out: u32,
    tcpi_delivery_rate: u64,
    tcpi_busy_time: u64,
    tcpi_rwnd_limited: u64,
    tcpi_sndbuf_limited: u64,
    tcpi_delivered: u32,
    tcpi_delivered_ce: u32,
    tcpi_bytes_sent: u64,
    tcpi_bytes_retrans: u64,
    tcpi_dsack_dups: u32,
}

/// What A80 reads from `TCP_INFO`. A field the kernel didn't fill is
/// `None`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct TcpInfo {
    /// `tcpi_retransmits`: times the latest segment was retransmitted on a
    /// timeout, still unacknowledged.
    pub(crate) retransmits: u8,
    /// `tcpi_total_retrans`.
    pub(crate) total_retrans: u32,
    /// `tcpi_min_rtt`.
    pub(crate) min_rtt: Option<Duration>,
    /// `tcpi_data_segs_out`.
    pub(crate) data_segs_out: Option<u32>,
    /// `tcpi_delivery_rate`, in bytes per second, when it is measured
    /// while the application didn't limit the rate.
    pub(crate) delivery_rate: Option<u64>,
    /// `tcpi_bytes_sent`.
    pub(crate) bytes_sent: Option<u64>,
    /// `tcpi_bytes_retrans`.
    pub(crate) bytes_retrans: Option<u64>,
    /// `tcpi_dsack_dups`.
    pub(crate) dsack_dups: Option<u32>,
}

/// Reads `TCP_INFO` on `socket`, a TCP socket.
pub(crate) fn tcp_info(socket: BorrowedFd<'_>) -> io::Result<TcpInfo> {
    let mut raw = RawTcpInfo::default();
    let mut len = size_of::<RawTcpInfo>() as libc::socklen_t;
    // SAFETY: `raw` is a `repr(C)` struct of plain integers, valid for any
    // bytes, and `len` is its size: the kernel writes at most `len` bytes
    // into it and sets `len` to how many it wrote. `socket` is a borrowed,
    // open descriptor for the whole call.
    let result = unsafe {
        libc::getsockopt(
            socket.as_raw_fd(),
            libc::IPPROTO_TCP,
            libc::TCP_INFO,
            (&raw mut raw).cast(),
            &mut len,
        )
    };
    if result != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(decode(&raw, len as usize))
}

/// The fields of `raw` that the first `filled` bytes hold.
fn decode(raw: &RawTcpInfo, filled: usize) -> TcpInfo {
    let has = |end: usize| filled >= end;
    let field = |offset: usize, size: usize| has(offset + size);
    macro_rules! read {
        ($name:ident) => {
            field(offset_of!(RawTcpInfo, $name), size_of_val(&raw.$name)).then_some(raw.$name)
        };
    }
    // `tcpi_delivery_rate_app_limited` is bit 8 of the bitfield: the
    // lowest bit of its second byte on the little-endian machines Linux
    // runs grpc-compio on.
    let app_limited = cfg!(target_endian = "little") && raw.tcpi_bitfields[1] & 1 != 0;
    TcpInfo {
        retransmits: raw.tcpi_retransmits,
        total_retrans: raw.tcpi_total_retrans,
        min_rtt: read!(tcpi_min_rtt).map(|us| Duration::from_micros(u64::from(us))),
        data_segs_out: read!(tcpi_data_segs_out),
        delivery_rate: read!(tcpi_delivery_rate)
            .filter(|_| cfg!(target_endian = "little") && !app_limited),
        bytes_sent: read!(tcpi_bytes_sent),
        bytes_retrans: read!(tcpi_bytes_retrans),
        dsack_dups: read!(tcpi_dsack_dups),
    }
}

#[cfg(test)]
mod tests {
    use std::os::fd::AsFd;

    use super::*;

    #[test]
    fn reads_a_connected_socket() {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let client = std::net::TcpStream::connect(listener.local_addr().unwrap()).unwrap();
        let (mut server, _) = listener.accept().unwrap();
        std::io::Write::write_all(&mut &client, b"hello").unwrap();
        let mut got = [0; 5];
        std::io::Read::read_exact(&mut server, &mut got).unwrap();
        let info = tcp_info(client.as_fd()).unwrap();
        // A kernel from this decade fills every field read.
        assert!(info.bytes_sent.unwrap() >= 5, "{info:?}");
        assert!(info.data_segs_out.unwrap() >= 1);
        assert!(info.min_rtt.is_some());
        assert!(info.dsack_dups.is_some());
        assert_eq!(info.bytes_retrans, Some(0));
        // Not a TCP socket.
        let udp = std::net::UdpSocket::bind("127.0.0.1:0").unwrap();
        assert!(tcp_info(udp.as_fd()).is_err());
    }

    #[test]
    fn an_older_kernel_fills_fewer_fields() {
        let raw = RawTcpInfo {
            tcpi_retransmits: 2,
            tcpi_total_retrans: 7,
            tcpi_min_rtt: 1500,
            tcpi_data_segs_out: 9,
            tcpi_delivery_rate: 4096,
            tcpi_bytes_sent: 100,
            tcpi_bytes_retrans: 10,
            tcpi_dsack_dups: 1,
            ..RawTcpInfo::default()
        };
        let all = decode(&raw, size_of::<RawTcpInfo>());
        assert_eq!(all.min_rtt, Some(Duration::from_micros(1500)));
        assert_eq!(all.delivery_rate, Some(4096));
        assert_eq!(
            (all.retransmits, all.total_retrans, all.dsack_dups),
            (2, 7, Some(1))
        );
        // Up to tcpi_data_segs_out (Linux 4.6).
        let old = decode(&raw, offset_of!(RawTcpInfo, tcpi_delivery_rate));
        assert_eq!(old.data_segs_out, Some(9));
        assert_eq!(
            (
                old.delivery_rate,
                old.bytes_sent,
                old.bytes_retrans,
                old.dsack_dups
            ),
            (None, None, None, None)
        );
        // An application-limited rate isn't reported.
        let limited = RawTcpInfo {
            tcpi_bitfields: [0, 1],
            tcpi_delivery_rate: 4096,
            ..RawTcpInfo::default()
        };
        assert_eq!(
            decode(&limited, size_of::<RawTcpInfo>()).delivery_rate,
            None
        );
    }
}
