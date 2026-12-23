//! grpc-compio's own DNS client, for what `getaddrinfo` can't do: a DNS
//! server named by the target (`dns://8.8.8.8/host`) and records other than
//! addresses (SRV for grpclb, gRFC A5; TXT for service configs, gRFC A2).
//!
//! [`Question`] is the sans-IO step over hickory-proto's wire format: it
//! encodes a query and reads a reply (matching the id, following a CNAME
//! inside the answer, reporting truncation). [`query`] runs it over UDP,
//! and over TCP when the UDP reply was truncated, through `rt`, so it runs
//! on compio and on compio-sim alike.
//!
//! # Names
//!
//! As gRPC C++ (`src/core/lib/event_engine/ares_resolver.cc`, on c-ares):
//!
//! - SRV records (`_grpclb._tcp.<host>`) are one question for the name as
//!   given ([`query`]), as C++'s `ares_query`.
//! - TXT records go through the search list ([`search`]), as C++'s
//!   `ares_search`.
//! - Addresses ([`lookup_ip`]) look in the host table and DNS in the order
//!   of nsswitch.conf's `hosts:` line (`/etc/hosts` first by default), and
//!   DNS through the search list, as C++'s `ares_gethostbyname`.
//!
//! The search list and `ndots` come from resolv.conf (`search` or `domain`,
//! `options ndots:`), overridden by `LOCALDOMAIN` and `RES_OPTIONS`; a
//! `dns://<server>/` authority replaces only the servers, as in C++. The
//! names tried follow c-ares ([`search_names`]).
//!
//! # Timeouts
//!
//! Each try at one server waits [`TRY_TIMEOUT`] (5 s, or `options
//! timeout:` from `/etc/resolv.conf`), and the servers are tried in order,
//! `attempts` rounds (2, or `options attempts:`), as glibc's resolver does.
//! The whole lookup is bounded by [`LOOKUP_TIMEOUT`], 30 s: that is the
//! default worst case (3 servers × 2 rounds × 5 s), and the longest backoff
//! between [`DnsResolver`](super::DnsResolver) lookups, so a lookup never
//! outlives the cadence it runs at. gRPC C++ allows 120 s
//! (`GRPC_ARG_DNS_ARES_QUERY_TIMEOUT_MS`), which leaves a channel with no
//! addresses for two minutes behind one dead server.

use std::future::{Future, poll_fn};
use std::io;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr};
use std::pin::pin;
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use hickory_proto::op::{Message, MessageType, OpCode, Query, ResponseCode};
use hickory_proto::rr::{Name, RData, Record, RecordType};

use crate::client::__internal::GrpclbBalancer;
use crate::rt;

/// How long one try at one server waits for its reply, unless
/// `/etc/resolv.conf` says otherwise.
pub(crate) const TRY_TIMEOUT: Duration = Duration::from_secs(5);

/// The longest a whole lookup takes, every server and every round.
pub(crate) const LOOKUP_TIMEOUT: Duration = Duration::from_secs(30);

/// The DNS port.
pub(crate) const DNS_PORT: u16 = 53;

/// Why a DNS lookup failed. A name that doesn't exist, or has no records of
/// the type asked, isn't an error: the lookup returns no records.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub(crate) enum DnsError {
    /// The name can't be put in a DNS query.
    #[error("invalid DNS name {0:?}")]
    InvalidName(String),
    /// No server to ask.
    #[error("no DNS server to ask")]
    NoServers,
    /// No server answered in time.
    #[error("DNS lookup timed out")]
    Timeout,
    /// Sending or receiving failed.
    #[error("DNS I/O: {0}")]
    Io(#[from] io::Error),
    /// The reply isn't a DNS message, or a TCP reply was truncated.
    #[error("malformed DNS reply")]
    Malformed,
    /// The server answered with an error (SERVFAIL, REFUSED, ...).
    #[error("DNS server error: {0}")]
    Server(ResponseCode),
}

/// `name`'s records of `record_type`, asking the servers of `config` in
/// turn. A name that doesn't exist, or has no such records, gives no
/// records; every server failing or staying silent is an error.
pub(crate) async fn query(
    config: &DnsConfig,
    name: &str,
    record_type: RecordType,
) -> Result<Vec<Record>, DnsError> {
    let question = Question::new(name, record_type, rt::random_u64() as u16)?;
    let lookup = async {
        let mut last = DnsError::NoServers;
        for _ in 0..config.attempts {
            for &server in &config.servers {
                // Boxed: a try (UDP, then TCP) is the bulk of a lookup's
                // future, which several lookups nest (SRV, then A and AAAA).
                let exchange = Box::pin(exchange(&question, server));
                match rt::timeout(config.try_timeout, exchange).await {
                    Ok(Ok(records)) => return Ok(records),
                    Ok(Err(error)) => last = error,
                    Err(rt::Elapsed) => last = DnsError::Timeout,
                }
            }
        }
        Err(last)
    };
    rt::timeout(config.lookup_timeout, lookup)
        .await
        .unwrap_or(Err(DnsError::Timeout))
}

/// `name`'s records of `record_type`, trying the names [`search_names`]
/// gives in turn, as c-ares's `ares_search` (gRPC C++'s TXT lookups) and
/// its address lookups do. A name that doesn't exist or has no such
/// records moves on to the next; so do SERVFAIL and REFUSED for a
/// single-label name (c-ares issue #852: systemd-resolved answers them so);
/// any other error ends the search. No records anywhere gives none.
pub(crate) async fn search(
    config: &DnsConfig,
    name: &str,
    record_type: RecordType,
) -> Result<Vec<Record>, DnsError> {
    let mut last = Ok(Vec::new());
    for candidate in search_names(name, &config.search, config.ndots) {
        match query(config, &candidate, record_type).await {
            Ok(records) if !records.is_empty() => return Ok(records),
            Ok(none) => last = Ok(none),
            Err(DnsError::Server(code @ (ResponseCode::ServFail | ResponseCode::Refused)))
                if !candidate.trim_end_matches('.').contains('.') =>
            {
                last = Err(DnsError::Server(code));
            }
            Err(error) => return Err(error),
        }
    }
    last
}

/// `host`'s addresses, each with `port`: IPv6 first, as `getaddrinfo`
/// orders them. As gRPC C++'s `ares_gethostbyname`: the host table and DNS
/// in the configured order (`/etc/hosts` first by default), DNS through the
/// search list ([`search`]); a localhost name is the loopback addresses and
/// never asks DNS (RFC 6761), and an `.onion` name is never looked up (RFC
/// 7686). An IP address is its own answer. No addresses at all is an
/// error, as from `getaddrinfo`.
pub(crate) async fn lookup_ip(
    config: &DnsConfig,
    host: &str,
    port: u16,
) -> io::Result<Vec<SocketAddr>> {
    let with_port = |ips: Vec<IpAddr>| -> Vec<SocketAddr> {
        ips.into_iter()
            .map(|ip| SocketAddr::new(ip, port))
            .collect()
    };
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(vec![SocketAddr::new(ip, port)]);
    }
    if is_onion(host) {
        return Err(not_found(host));
    }
    let mut error = None;
    for source in &config.lookups {
        let ips = match source {
            Source::Files => files_lookup(config, host),
            Source::Dns if is_localhost(host) => continue,
            Source::Dns => match dns_lookup(config, host).await {
                Ok(ips) => ips,
                Err(e) => {
                    error = Some(e);
                    continue;
                }
            },
        };
        if !ips.is_empty() {
            return Ok(with_port(ips));
        }
    }
    if is_localhost(host) {
        return Ok(with_port(loopback(Vec::new())));
    }
    Err(error.unwrap_or_else(|| not_found(host)))
}

/// `host`'s addresses in the host table, if `config` reads one, IPv6 first.
/// A localhost name keeps only its loopback entries, and gets the loopback
/// address of a family it has none of (RFC 6761, as c-ares).
fn files_lookup(config: &DnsConfig, host: &str) -> Vec<IpAddr> {
    let Some(path) = &config.hosts else {
        // coverage: unreachable (invariant: only `DnsConfig::system` puts `Source::Files` in `lookups`, and it sets `hosts` with it; `with_system_names` copies both together)
        return Vec::new();
    };
    let path = path.clone();
    let table = rt::on_the_real_disk(move || std::fs::read_to_string(&*path)).unwrap_or_default();
    let mut ips = hosts_lookup(&table, host);
    if is_localhost(host) {
        ips.retain(IpAddr::is_loopback);
        if ips.is_empty() {
            return ips;
        }
        ips = loopback(ips);
    }
    ips.sort_by_key(IpAddr::is_ipv4);
    ips
}

/// `ips`, plus `::1` and `127.0.0.1` for a family they have no address of;
/// IPv6 first.
fn loopback(mut ips: Vec<IpAddr>) -> Vec<IpAddr> {
    if !ips.iter().any(IpAddr::is_ipv6) {
        ips.push(Ipv6Addr::LOCALHOST.into());
    }
    if !ips.iter().any(IpAddr::is_ipv4) {
        ips.push(Ipv4Addr::LOCALHOST.into());
    }
    ips.sort_by_key(IpAddr::is_ipv4);
    ips
}

/// `host`'s AAAA and A records through the search list, IPv6 first. Both
/// failing is an error.
async fn dns_lookup(config: &DnsConfig, host: &str) -> io::Result<Vec<IpAddr>> {
    let (v6, v4) = join(
        search(config, host, RecordType::AAAA),
        search(config, host, RecordType::A),
    )
    .await;
    if let (Err(e), Err(_)) = (&v6, &v4) {
        return Err(io::Error::other(e.to_string()));
    }
    Ok([v6, v4]
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|record| record.data.ip_addr())
        .collect())
}

fn not_found(host: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::NotFound,
        format!("{host}: no addresses in DNS"),
    )
}

/// The grpclb balancers of `host` (gRFC A5): the targets of its
/// `_grpclb._tcp.<host>` SRV records, each at its addresses with the
/// record's port, in the order DNS gave them; priority and weight are
/// ignored. A failed or empty lookup gives none, as does a target with no
/// addresses: the channel then has the host's addresses only, as in gRPC
/// C++.
pub(crate) async fn grpclb_balancers(config: &DnsConfig, host: &str) -> Vec<GrpclbBalancer> {
    let service = format!("_grpclb._tcp.{host}");
    let records = match query(config, &service, RecordType::SRV).await {
        Ok(records) => records,
        Err(error) => {
            tracing::debug!(%service, %error, "no grpclb balancers");
            return Vec::new();
        }
    };
    let mut balancers = Vec::new();
    for record in records {
        let RData::SRV(srv) = record.data else {
            // An SRV record without data in a reply with opcode UPDATE,
            // which hickory reads as an update record of the type.
            continue;
        };
        let target = srv.target.to_ascii();
        let name: Rc<str> = target.trim_end_matches('.').into();
        match lookup_ip(config, &name, srv.port).await {
            Ok(addresses) => balancers.extend(
                addresses
                    .into_iter()
                    .map(|address| GrpclbBalancer::new(address, name.clone())),
            ),
            Err(error) => tracing::debug!(%name, %error, "a grpclb balancer has no address"),
        }
    }
    balancers
}

/// Runs `a` and `b` together, on this task; both outputs, once both ended.
pub(crate) async fn join<A: Future, B: Future>(a: A, b: B) -> (A::Output, B::Output) {
    let (mut a, mut b) = (pin!(a), pin!(b));
    let (mut a_out, mut b_out) = (None, None);
    poll_fn(|cx| {
        if a_out.is_none()
            && let Poll::Ready(out) = a.as_mut().poll(cx)
        {
            a_out = Some(out);
        }
        if b_out.is_none()
            && let Poll::Ready(out) = b.as_mut().poll(cx)
        {
            b_out = Some(out);
        }
        match (a_out.take(), b_out.take()) {
            (Some(a), Some(b)) => Poll::Ready((a, b)),
            (a, b) => {
                (a_out, b_out) = (a, b);
                Poll::Pending
            }
        }
    })
    .await
}

mod config;
mod wire;

pub(crate) use self::config::*;
pub(crate) use self::wire::*;

#[cfg(test)]
mod edge_tests;
#[cfg(test)]
mod names_tests;
#[cfg(test)]
mod tests;
