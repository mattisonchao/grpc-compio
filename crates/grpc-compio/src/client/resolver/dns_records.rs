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

use crate::client::lb::GrpclbBalancer;
use crate::rt;

/// How long one try at one server waits for its reply, unless
/// `/etc/resolv.conf` says otherwise.
pub(crate) const TRY_TIMEOUT: Duration = Duration::from_secs(5);

/// The longest a whole lookup takes, every server and every round.
pub(crate) const LOOKUP_TIMEOUT: Duration = Duration::from_secs(30);

/// Rounds over the servers, unless `/etc/resolv.conf` says otherwise.
const ATTEMPTS: u32 = 2;

/// The most servers taken from `/etc/resolv.conf`, as glibc (`MAXNS`).
const MAX_SERVERS: usize = 3;

/// The DNS port.
pub(crate) const DNS_PORT: u16 = 53;

/// The largest UDP reply read. Queries carry no EDNS, so a server answers in
/// 512 bytes or sets TC; the margin tolerates servers that send more.
const MAX_UDP_REPLY: usize = 4096;

/// The most CNAMEs followed inside one answer.
const MAX_CNAMES: usize = 8;

/// Where the system's resolver configuration lives.
const RESOLV_CONF: &str = "/etc/resolv.conf";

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

/// The servers a lookup asks, and how patiently.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DnsConfig {
    servers: Vec<SocketAddr>,
    try_timeout: Duration,
    attempts: u32,
    /// The bound on the whole lookup: [`LOOKUP_TIMEOUT`], shorter in tests.
    lookup_timeout: Duration,
}

impl DnsConfig {
    /// Asks only `server`, as a `dns://<server>/` target authority says.
    pub(crate) fn server(server: SocketAddr) -> Self {
        DnsConfig {
            servers: vec![server],
            try_timeout: TRY_TIMEOUT,
            attempts: ATTEMPTS,
            lookup_timeout: LOOKUP_TIMEOUT,
        }
    }

    /// The system's servers, from `/etc/resolv.conf`.
    pub(crate) fn system() -> Self {
        Self::from_file(RESOLV_CONF)
    }
    /// The servers in the resolv.conf at `path`; with none (or no file),
    /// the local server, as glibc assumes.
    fn from_file(path: &str) -> Self {
        let text = rt::on_the_real_disk(|| std::fs::read_to_string(path)).unwrap_or_default();
        Self::parse(&text)
    }
    /// Reads resolv.conf: the first three `nameserver` lines, and the
    /// `timeout:` and `attempts:` options (capped at 30 s and 5, as glibc).
    fn parse(text: &str) -> Self {
        let mut config = DnsConfig {
            servers: Vec::new(),
            try_timeout: TRY_TIMEOUT,
            attempts: ATTEMPTS,
            lookup_timeout: LOOKUP_TIMEOUT,
        };
        for line in text.lines() {
            let mut words = line.split_whitespace();
            match words.next() {
                Some("nameserver") => {
                    let ip = words.next().and_then(|w| w.parse::<IpAddr>().ok());
                    if let Some(ip) = ip
                        && config.servers.len() < MAX_SERVERS
                    {
                        config.servers.push(SocketAddr::new(ip, DNS_PORT));
                    }
                }
                Some("options") => {
                    for option in words {
                        if let Some(secs) = option.strip_prefix("timeout:")
                            && let Ok(secs) = secs.parse::<u64>()
                        {
                            config.try_timeout = Duration::from_secs(secs.clamp(1, 30));
                        } else if let Some(n) = option.strip_prefix("attempts:")
                            && let Ok(n) = n.parse::<u32>()
                        {
                            config.attempts = n.clamp(1, 5);
                        }
                    }
                }
                _ => {}
            }
        }
        if config.servers.is_empty() {
            config.servers = vec![
                SocketAddr::new(Ipv4Addr::LOCALHOST.into(), DNS_PORT),
                SocketAddr::new(Ipv6Addr::LOCALHOST.into(), DNS_PORT),
            ];
        }
        config
    }
}

/// One query, and how to read its replies: the sans-IO step.
#[derive(Debug)]
pub(crate) struct Question {
    id: u16,
    name: Name,
    record_type: RecordType,
}

/// What a reply to a [`Question`] says.
#[derive(Debug)]
pub(crate) enum Reply {
    /// The records of the type asked, after any CNAMEs; empty for a name
    /// that doesn't exist (NXDOMAIN) or has none (NODATA).
    Records(Vec<Record>),
    /// TC: the answer didn't fit; ask again over TCP.
    Truncated,
    /// Not a reply to this question (another id, or not a response): keep
    /// waiting.
    NotOurs,
    /// The reply is an error.
    Failed(DnsError),
}

impl Question {
    /// A query for `name`'s records of `record_type`, with message id `id`.
    /// `name` is absolute: no search domains are tried.
    pub(crate) fn new(name: &str, record_type: RecordType, id: u16) -> Result<Self, DnsError> {
        let mut parsed =
            Name::from_ascii(name).map_err(|_| DnsError::InvalidName(name.to_owned()))?;
        parsed.set_fqdn(true);
        Ok(Question {
            id,
            name: parsed,
            record_type,
        })
    }

    /// The query on the wire, recursion desired.
    pub(crate) fn encode(&self) -> Vec<u8> {
        let mut message = Message::new(self.id, MessageType::Query, OpCode::Query);
        message.metadata.recursion_desired = true;
        message.add_query(Query::query(self.name.clone(), self.record_type));
        message
            .to_vec()
            .expect("a query with one valid name always encodes")
    }

    /// Reads `packet`, a reply that arrived for this question.
    pub(crate) fn read(&self, packet: &[u8]) -> Reply {
        let Some(id) = packet.get(..2) else {
            return Reply::NotOurs;
        };
        if u16::from_be_bytes([id[0], id[1]]) != self.id {
            return Reply::NotOurs;
        }
        let Ok(message) = Message::from_vec(packet) else {
            return Reply::Failed(DnsError::Malformed);
        };
        if message.metadata.message_type != MessageType::Response {
            return Reply::NotOurs;
        }
        if message.metadata.truncation {
            return Reply::Truncated;
        }
        match message.metadata.response_code {
            ResponseCode::NoError => Reply::Records(self.answers(message.answers)),
            ResponseCode::NXDomain => Reply::Records(Vec::new()),
            code => Reply::Failed(DnsError::Server(code)),
        }
    }

    /// The answers for this question's name, following CNAMEs from it.
    fn answers(&self, answers: Vec<Record>) -> Vec<Record> {
        let mut name = self.name.clone();
        for _ in 0..=MAX_CNAMES {
            let found: Vec<&Record> = answers
                .iter()
                .filter(|r| r.name == name && r.record_type() == self.record_type)
                .collect();
            if !found.is_empty() {
                return found.into_iter().cloned().collect();
            }
            let alias = answers.iter().find_map(|r| match &r.data {
                RData::CNAME(target) if r.name == name => Some(target.0.clone()),
                _ => None,
            });
            match alias {
                Some(target) => name = target,
                None => break,
            }
        }
        Vec::new()
    }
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

/// `host`'s addresses, each with `port`, from `config`'s servers: IPv6
/// first, as `getaddrinfo` orders them. An IP address is its own answer.
/// No addresses at all is an error, as from `getaddrinfo`.
pub(crate) async fn lookup_ip(
    config: &DnsConfig,
    host: &str,
    port: u16,
) -> io::Result<Vec<SocketAddr>> {
    if let Ok(ip) = host.parse::<IpAddr>() {
        return Ok(vec![SocketAddr::new(ip, port)]);
    }
    let (v6, v4) = join(
        query(config, host, RecordType::AAAA),
        query(config, host, RecordType::A),
    )
    .await;
    let error = match (&v6, &v4) {
        (Err(e), Err(_)) => Some(io::Error::other(e.to_string())),
        _ => None,
    };
    let addresses: Vec<SocketAddr> = [v6, v4]
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|record| record.data.ip_addr())
        .map(|ip| SocketAddr::new(ip, port))
        .collect();
    match (addresses.is_empty(), error) {
        (false, _) => Ok(addresses),
        (true, Some(error)) => Err(error),
        (true, None) => Err(io::Error::new(
            io::ErrorKind::NotFound,
            format!("{host}: no addresses in DNS"),
        )),
    }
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

/// One try at `server`: over UDP, then TCP if the answer was truncated.
async fn exchange(question: &Question, server: SocketAddr) -> Result<Vec<Record>, DnsError> {
    match exchange_udp(question, server).await? {
        Some(records) => Ok(records),
        None => exchange_tcp(question, server).await,
    }
}

/// Asks over UDP; `None` if the reply was truncated. Datagrams from other
/// addresses or with another id are ignored.
async fn exchange_udp(
    question: &Question,
    server: SocketAddr,
) -> Result<Option<Vec<Record>>, DnsError> {
    let local = match server {
        SocketAddr::V4(_) => SocketAddr::new(Ipv4Addr::UNSPECIFIED.into(), 0),
        SocketAddr::V6(_) => SocketAddr::new(Ipv6Addr::UNSPECIFIED.into(), 0),
    };
    let socket = rt::UdpSocket::bind(local).await?;
    socket.send_to(question.encode(), server).await?;
    loop {
        let (packet, from) = socket.recv_from(MAX_UDP_REPLY).await?;
        if from != server {
            continue;
        }
        match question.read(&packet) {
            Reply::Records(records) => return Ok(Some(records)),
            Reply::Truncated => return Ok(None),
            Reply::NotOurs => continue,
            Reply::Failed(error) => return Err(error),
        }
    }
}

/// Asks over TCP: the query and its reply, each after its 2-byte length.
async fn exchange_tcp(question: &Question, server: SocketAddr) -> Result<Vec<Record>, DnsError> {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let mut stream = rt::TcpStream::connect(server).await?;
    let query = question.encode();
    let length = u16::try_from(query.len()).expect("a one-question query fits 64 KiB");
    let mut framed = length.to_be_bytes().to_vec();
    framed.extend_from_slice(&query);
    stream.write_all(&framed).await?;
    stream.flush().await?;
    let mut length = [0; 2];
    stream.read_exact(&mut length).await?;
    let mut reply = vec![0; usize::from(u16::from_be_bytes(length))];
    stream.read_exact(&mut reply).await?;
    match question.read(&reply) {
        Reply::Records(records) => Ok(records),
        Reply::Truncated | Reply::NotOurs => Err(DnsError::Malformed),
        Reply::Failed(error) => Err(error),
    }
}

#[cfg(test)]
mod edge_tests;
#[cfg(test)]
mod tests;
