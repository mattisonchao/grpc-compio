//! Filter chain matching ([gRFC A36]): which of a listener's filter chains
//! serves a connection, by its addresses. Pure logic.
//!
//! Each `FilterChainMatch` criterion is a level, checked in Envoy's order:
//! destination port, destination IP, server names, transport protocol,
//! application protocols, direct source IP, source type, source IP, source
//! port. At each level the chains that don't match drop out and, of the
//! rest, only the most specific stay (an unset criterion is the least
//! specific; a longer prefix is more specific). What a gRPC server can't
//! see before the handshake (destination port without `use_original_dst`,
//! server names, application protocols, any transport protocol other than
//! `raw_buffer`) never matches.
//!
//! [gRFC A36]: https://github.com/grpc/proposal/blob/master/A36-xds-for-servers.md

use std::collections::HashSet;
use std::net::{IpAddr, SocketAddr};

/// An IP range, normalized: the prefix length clamped to the address's
/// bits, and the host bits cleared.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct CidrRange {
    addr: IpAddr,
    prefix_len: u8,
}

impl CidrRange {
    /// The range of `addr` and its first `prefix_len` bits, normalized.
    pub fn new(addr: IpAddr, prefix_len: u32) -> Self {
        match addr {
            IpAddr::V4(a) => {
                let len = prefix_len.min(32);
                let mask = if len == 0 { 0 } else { u32::MAX << (32 - len) };
                CidrRange {
                    addr: IpAddr::V4(std::net::Ipv4Addr::from(u32::from(a) & mask)),
                    prefix_len: len as u8,
                }
            }
            IpAddr::V6(a) => {
                let len = prefix_len.min(128);
                let mask = if len == 0 {
                    0
                } else {
                    u128::MAX << (128 - len)
                };
                CidrRange {
                    addr: IpAddr::V6(std::net::Ipv6Addr::from(u128::from(a) & mask)),
                    prefix_len: len as u8,
                }
            }
        }
    }

    /// The network address.
    pub fn addr(&self) -> IpAddr {
        self.addr
    }

    /// The prefix length.
    pub fn prefix_len(&self) -> u8 {
        self.prefix_len
    }

    /// Whether `ip` is in the range; an IPv4-mapped IPv6 address counts as
    /// its IPv4 address.
    pub fn contains(&self, ip: IpAddr) -> bool {
        let ip = match ip {
            IpAddr::V6(v6) => v6.to_ipv4_mapped().map_or(ip, IpAddr::V4),
            v4 => v4,
        };
        let same_family = self.addr.is_ipv4() == ip.is_ipv4();
        same_family && CidrRange::new(ip, u32::from(self.prefix_len)).addr == self.addr
    }
}

/// Which peers a source type takes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum SourceType {
    /// Any peer.
    #[default]
    Any,
    /// A peer on the same IP as the server's, or loopback.
    SameIpOrLoopback,
    /// Any other peer.
    External,
}

/// A validated `FilterChainMatch`.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
#[non_exhaustive]
pub struct FilterChainMatch {
    /// Never matches when set (it needs `use_original_dst`).
    pub destination_port: Option<u32>,
    /// The server address's ranges; empty for any.
    pub prefix_ranges: Vec<CidrRange>,
    /// Never matches when non-empty.
    pub server_names: Vec<String>,
    /// Empty or `raw_buffer`; anything else never matches.
    pub transport_protocol: String,
    /// Never matches when non-empty.
    pub application_protocols: Vec<String>,
    /// The peer address's ranges; empty for any.
    pub direct_source_prefix_ranges: Vec<CidrRange>,
    /// Which peers.
    pub source_type: SourceType,
    /// The peer address's ranges; empty for any.
    pub source_prefix_ranges: Vec<CidrRange>,
    /// The peer's ports; empty for any.
    pub source_ports: Vec<u32>,
}

/// How well a level of a match takes a connection: `None` for not at all;
/// larger is more specific.
type Score = Option<u32>;

fn ip_score(ranges: &[CidrRange], ip: IpAddr) -> Score {
    if ranges.is_empty() {
        return Some(0);
    }
    ranges
        .iter()
        .filter(|r| r.contains(ip))
        .map(|r| 1 + u32::from(r.prefix_len))
        .max()
}

fn is_local_peer(local: IpAddr, remote: IpAddr) -> bool {
    remote.is_loopback()
        || remote == local
        || matches!(remote, IpAddr::V6(v6) if v6.to_ipv4_mapped().is_some_and(|v4| v4.is_loopback() || IpAddr::V4(v4) == local))
}

impl FilterChainMatch {
    /// The scores of each level, in Envoy's order.
    fn scores(&self, local: SocketAddr, remote: SocketAddr) -> [Score; 9] {
        let source_type = match self.source_type {
            SourceType::Any => Some(0),
            SourceType::SameIpOrLoopback => is_local_peer(local.ip(), remote.ip()).then_some(1),
            SourceType::External => (!is_local_peer(local.ip(), remote.ip())).then_some(1),
        };
        [
            self.destination_port.is_none().then_some(0),
            ip_score(&self.prefix_ranges, local.ip()),
            self.server_names.is_empty().then_some(0),
            match self.transport_protocol.as_str() {
                "" => Some(0),
                "raw_buffer" => Some(1),
                _ => None,
            },
            self.application_protocols.is_empty().then_some(0),
            ip_score(&self.direct_source_prefix_ranges, remote.ip()),
            source_type,
            ip_score(&self.source_prefix_ranges, remote.ip()),
            if self.source_ports.is_empty() {
                Some(0)
            } else {
                self.source_ports
                    .contains(&u32::from(remote.port()))
                    .then_some(1)
            },
        ]
    }

    /// Every combination of one value per field: the disjunctive normal
    /// form two chains must not share.
    fn combinations(&self) -> Vec<Combination> {
        fn each<T: Clone>(list: &[T]) -> Vec<Option<T>> {
            if list.is_empty() {
                vec![None]
            } else {
                list.iter().cloned().map(Some).collect()
            }
        }
        let mut out = Vec::new();
        for dst in each(&self.prefix_ranges) {
            for name in each(&self.server_names) {
                for alpn in each(&self.application_protocols) {
                    for direct in each(&self.direct_source_prefix_ranges) {
                        for src in each(&self.source_prefix_ranges) {
                            for port in each(&self.source_ports) {
                                out.push(Combination {
                                    destination_port: self.destination_port,
                                    dst,
                                    name: name.clone(),
                                    transport: self.transport_protocol.clone(),
                                    alpn: alpn.clone(),
                                    direct,
                                    source_type: self.source_type,
                                    src,
                                    port,
                                });
                            }
                        }
                    }
                }
            }
        }
        out
    }
}

/// One value per criterion.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
struct Combination {
    destination_port: Option<u32>,
    dst: Option<CidrRange>,
    name: Option<String>,
    transport: String,
    alpn: Option<String>,
    direct: Option<CidrRange>,
    source_type: SourceType,
    src: Option<CidrRange>,
    port: Option<u32>,
}

/// The index of the chain that serves a connection from `remote` to
/// `local`, if any matches.
pub fn select(chains: &[FilterChainMatch], local: SocketAddr, remote: SocketAddr) -> Option<usize> {
    let scores: Vec<[Score; 9]> = chains.iter().map(|c| c.scores(local, remote)).collect();
    let mut candidates: Vec<usize> = (0..chains.len()).collect();
    // `level` indexes every chain's scores, not one array.
    #[allow(clippy::needless_range_loop)]
    for level in 0..9 {
        candidates.retain(|&i| scores[i][level].is_some());
        let best = candidates.iter().map(|&i| scores[i][level]).max()??;
        candidates.retain(|&i| scores[i][level] == Some(best));
    }
    // Unique by validation; the first otherwise.
    candidates.first().copied()
}

/// The first pair of chains (by index) that could both be the most
/// specific match of one connection, if any: such a listener is NACKed.
pub fn find_duplicate(chains: &[FilterChainMatch]) -> Option<(usize, usize)> {
    let mut seen: std::collections::HashMap<Combination, usize> = Default::default();
    for (i, chain) in chains.iter().enumerate() {
        let mut mine = HashSet::new();
        for combination in chain.combinations() {
            if !mine.insert(combination.clone()) {
                continue;
            }
            if let Some(&other) = seen.get(&combination) {
                return Some((other, i));
            }
            seen.insert(combination, i);
        }
    }
    None
}

#[cfg(test)]
mod tests;
