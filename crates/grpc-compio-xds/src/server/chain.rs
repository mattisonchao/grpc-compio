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
mod tests {
    use super::*;

    fn cidr(s: &str) -> CidrRange {
        let (a, l) = s.split_once('/').unwrap();
        CidrRange::new(a.parse().unwrap(), l.parse().unwrap())
    }

    fn addr(s: &str) -> SocketAddr {
        s.parse().unwrap()
    }

    const LOCAL: &str = "10.0.0.1:443";

    fn pick(chains: &[FilterChainMatch], remote: &str) -> Option<usize> {
        select(chains, addr(LOCAL), addr(remote))
    }

    #[test]
    fn ranges_are_normalized() {
        assert_eq!(cidr("10.1.2.3/8"), cidr("10.0.0.0/8"));
        assert_eq!(cidr("10.1.2.3/99").prefix_len(), 32);
        assert_eq!(cidr("::1/200").prefix_len(), 128);
        assert_eq!(cidr("1.2.3.4/0"), cidr("9.9.9.9/0"));
        assert_eq!(
            cidr("2001:db8::1/32").addr(),
            "2001:db8::".parse::<IpAddr>().unwrap()
        );
        assert!(cidr("10.0.0.0/8").contains("10.200.0.1".parse().unwrap()));
        assert!(cidr("10.0.0.0/8").contains("::ffff:10.1.1.1".parse().unwrap()));
        assert!(!cidr("10.0.0.0/8").contains("11.0.0.1".parse().unwrap()));
        assert!(!cidr("::/0").contains("1.1.1.1".parse().unwrap()));
        assert!(cidr("0.0.0.0/0").contains("1.1.1.1".parse().unwrap()));
    }

    #[test]
    fn an_empty_match_takes_everything() {
        let chains = [FilterChainMatch::default()];
        assert_eq!(pick(&chains, "192.168.0.1:5000"), Some(0));
        assert_eq!(select(&chains, addr("[::1]:1"), addr("[::1]:2")), Some(0));
    }

    #[test]
    fn criteria_a_server_cannot_see_never_match() {
        let never = [
            FilterChainMatch {
                destination_port: Some(443),
                ..Default::default()
            },
            FilterChainMatch {
                server_names: vec!["a.example".into()],
                ..Default::default()
            },
            FilterChainMatch {
                application_protocols: vec!["h2".into()],
                ..Default::default()
            },
            FilterChainMatch {
                transport_protocol: "tls".into(),
                ..Default::default()
            },
        ];
        for chain in never {
            assert_eq!(
                pick(std::slice::from_ref(&chain), "1.2.3.4:5"),
                None,
                "{chain:?}"
            );
        }
        let raw = FilterChainMatch {
            transport_protocol: "raw_buffer".into(),
            ..Default::default()
        };
        assert_eq!(pick(&[raw], "1.2.3.4:5"), Some(0));
    }

    #[test]
    fn the_longest_destination_prefix_wins() {
        let chains = [
            FilterChainMatch {
                prefix_ranges: vec![cidr("10.0.0.0/8")],
                ..Default::default()
            },
            FilterChainMatch {
                prefix_ranges: vec![cidr("10.0.0.0/24"), cidr("192.168.0.0/16")],
                ..Default::default()
            },
            FilterChainMatch::default(),
        ];
        assert_eq!(pick(&chains, "1.1.1.1:1"), Some(1));
        assert_eq!(
            select(&chains, addr("10.9.0.1:443"), addr("1.1.1.1:1")),
            Some(0)
        );
        assert_eq!(
            select(&chains, addr("172.16.0.1:443"), addr("1.1.1.1:1")),
            Some(2)
        );
    }

    #[test]
    fn a_more_specific_level_first_wins_over_later_ones() {
        // The destination prefix decides before the source type does.
        let chains = [
            FilterChainMatch {
                prefix_ranges: vec![cidr("10.0.0.0/24")],
                ..Default::default()
            },
            FilterChainMatch {
                prefix_ranges: vec![cidr("10.0.0.0/8")],
                source_type: SourceType::External,
                source_ports: vec![5000],
                ..Default::default()
            },
        ];
        assert_eq!(pick(&chains, "8.8.8.8:5000"), Some(0));
    }

    #[test]
    fn a_level_with_no_match_matches_nothing() {
        // Specific at the destination, but the source excludes it: the less
        // specific destination is not tried instead.
        let chains = [
            FilterChainMatch {
                prefix_ranges: vec![cidr("10.0.0.0/24")],
                source_ports: vec![1],
                ..Default::default()
            },
            FilterChainMatch {
                prefix_ranges: vec![cidr("10.0.0.0/8")],
                ..Default::default()
            },
        ];
        assert_eq!(pick(&chains, "8.8.8.8:2"), None);
        assert_eq!(pick(&chains, "8.8.8.8:1"), Some(0));
    }

    #[test]
    fn source_types() {
        let chains = [
            FilterChainMatch {
                source_type: SourceType::SameIpOrLoopback,
                ..Default::default()
            },
            FilterChainMatch {
                source_type: SourceType::External,
                ..Default::default()
            },
        ];
        assert_eq!(pick(&chains, "127.0.0.1:1"), Some(0));
        assert_eq!(pick(&chains, "10.0.0.1:1"), Some(0), "the server's own IP");
        assert_eq!(pick(&chains, "[::ffff:127.0.0.1]:1"), Some(0));
        assert_eq!(pick(&chains, "10.0.0.2:1"), Some(1));
        let any = [FilterChainMatch::default(), chains[1].clone()];
        assert_eq!(pick(&any, "10.0.0.2:1"), Some(1), "specific over ANY");
        assert_eq!(pick(&any, "127.0.0.1:1"), Some(0));
    }

    #[test]
    fn source_prefixes_and_ports() {
        let chains = [
            FilterChainMatch {
                source_prefix_ranges: vec![cidr("192.168.0.0/16")],
                ..Default::default()
            },
            FilterChainMatch {
                source_prefix_ranges: vec![cidr("192.168.1.0/24")],
                ..Default::default()
            },
            FilterChainMatch {
                source_prefix_ranges: vec![cidr("192.168.1.0/24")],
                source_ports: vec![8080],
                ..Default::default()
            },
            FilterChainMatch {
                direct_source_prefix_ranges: vec![cidr("172.16.0.0/12")],
                ..Default::default()
            },
        ];
        assert_eq!(pick(&chains, "192.168.2.1:1"), Some(0));
        assert_eq!(pick(&chains, "192.168.1.1:1"), Some(1));
        assert_eq!(pick(&chains, "192.168.1.1:8080"), Some(2));
        assert_eq!(pick(&chains, "172.16.5.5:1"), Some(3));
        assert_eq!(pick(&chains, "8.8.8.8:1"), None);
    }

    #[test]
    fn duplicates_are_found_in_normal_form() {
        let a = FilterChainMatch {
            prefix_ranges: vec![cidr("10.0.0.0/8"), cidr("192.168.0.0/16")],
            source_ports: vec![1, 2],
            ..Default::default()
        };
        // Shares 192.168/16 with port 2 once normalized.
        let b = FilterChainMatch {
            prefix_ranges: vec![cidr("192.168.7.7/16")],
            source_ports: vec![2, 3],
            ..Default::default()
        };
        assert_eq!(find_duplicate(&[a.clone(), b]), Some((0, 1)));
        let c = FilterChainMatch {
            prefix_ranges: vec![cidr("192.168.0.0/16")],
            source_ports: vec![3],
            ..Default::default()
        };
        assert_eq!(find_duplicate(&[a.clone(), c]), None);
        // A /0 is not the same as no range.
        let any = FilterChainMatch::default();
        let zero = FilterChainMatch {
            prefix_ranges: vec![cidr("0.0.0.0/0")],
            ..Default::default()
        };
        assert_eq!(find_duplicate(&[any.clone(), zero]), None);
        assert_eq!(find_duplicate(&[any.clone(), any.clone()]), Some((0, 1)));
        // Never-matching criteria still count.
        let named = FilterChainMatch {
            server_names: vec!["x".into()],
            ..Default::default()
        };
        assert_eq!(find_duplicate(&[any, named.clone()]), None);
        assert_eq!(find_duplicate(&[named.clone(), named]), Some((0, 1)));
        // Repeats within one chain are fine.
        let twice = FilterChainMatch {
            source_ports: vec![1, 1],
            ..Default::default()
        };
        assert_eq!(find_duplicate(&[twice]), None);
    }
}
