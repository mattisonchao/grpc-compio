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

/// Where the system's host table lives.
const HOSTS: &str = "/etc/hosts";

/// Where the system names its lookup order (the `hosts:` line).
const NSSWITCH_CONF: &str = "/etc/nsswitch.conf";

/// How many dots a name needs to be tried as is first, unless resolv.conf
/// says otherwise (c-ares's and glibc's default).
const NDOTS: u32 = 1;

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

/// Where an address lookup looks, in the order of c-ares's `lookups`: the
/// host table (`f`) and DNS (`b`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Source {
    /// The host table, `/etc/hosts`.
    Files,
    /// The DNS servers.
    Dns,
}

/// The servers a lookup asks, and how patiently; and how names are tried:
/// the search list, `ndots`, the host table and the lookup order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DnsConfig {
    servers: Vec<SocketAddr>,
    try_timeout: Duration,
    attempts: u32,
    /// The bound on the whole lookup: [`LOOKUP_TIMEOUT`], shorter in tests.
    lookup_timeout: Duration,
    /// The search domains, without their trailing dots.
    search: Vec<String>,
    /// How many dots a name needs to be tried as is before the search
    /// domains (c-ares's default, 1).
    ndots: u32,
    /// The host table, if address lookups read one.
    hosts: Option<Rc<str>>,
    /// Where address lookups look, in order.
    lookups: Vec<Source>,
}

impl DnsConfig {
    /// Asks only `server`, with no search list and no host table. For a
    /// `dns://<server>/` target, [`with_system_names`](Self::with_system_names)
    /// adds the system's, as gRPC C++ does.
    pub(crate) fn server(server: SocketAddr) -> Self {
        DnsConfig {
            servers: vec![server],
            ..Self::empty()
        }
    }

    /// No servers, the default timeouts, no search list, `ndots` 1, DNS only.
    fn empty() -> Self {
        DnsConfig {
            servers: Vec::new(),
            try_timeout: TRY_TIMEOUT,
            attempts: ATTEMPTS,
            lookup_timeout: LOOKUP_TIMEOUT,
            search: Vec::new(),
            ndots: NDOTS,
            hosts: None,
            lookups: vec![Source::Dns],
        }
    }

    /// The system's servers and names: `/etc/resolv.conf` with the
    /// `LOCALDOMAIN` and `RES_OPTIONS` overrides, the `hosts:` line of
    /// `/etc/nsswitch.conf`, and `/etc/hosts`, as c-ares reads them.
    pub(crate) fn system() -> Self {
        let localdomain = std::env::var("LOCALDOMAIN").ok();
        let res_options = std::env::var("RES_OPTIONS").ok();
        let nsswitch =
            rt::on_the_real_disk(|| std::fs::read_to_string(NSSWITCH_CONF)).unwrap_or_default();
        let mut config =
            Self::from_file(RESOLV_CONF).with_env(localdomain.as_deref(), res_options.as_deref());
        config.lookups = lookups(&nsswitch);
        config.hosts = Some(HOSTS.into());
        config
    }

    /// These servers, with the system's search list, `ndots`, host table
    /// and lookup order: gRPC C++ replaces only the servers for a
    /// `dns://<server>/` authority (`ares_set_servers_ports` after
    /// `ares_init_options`, in `ares_resolver.cc`).
    pub(crate) fn with_system_names(self) -> Self {
        let system = Self::system();
        DnsConfig {
            search: system.search,
            ndots: system.ndots,
            hosts: system.hosts,
            lookups: system.lookups,
            ..self
        }
    }

    /// The servers in the resolv.conf at `path`; with none (or no file),
    /// the local server, as glibc assumes.
    fn from_file(path: &str) -> Self {
        let text = rt::on_the_real_disk(|| std::fs::read_to_string(path)).unwrap_or_default();
        Self::parse(&text)
    }

    /// Reads resolv.conf: the first three `nameserver` lines; `search`, or
    /// `domain` (the last of the two wins); and the `ndots:`, `timeout:` and
    /// `attempts:` options (the last two capped at 30 s and 5, as glibc).
    fn parse(text: &str) -> Self {
        let mut config = Self::empty();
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
                Some("search") => config.search = domains(words),
                Some("domain") => config.search = domains(words.take(1)),
                Some("options") => config.options(words),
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

    /// With the environment's overrides, as c-ares: `LOCALDOMAIN` replaces
    /// the search list, and `RES_OPTIONS` adds options.
    fn with_env(mut self, localdomain: Option<&str>, res_options: Option<&str>) -> Self {
        if let Some(list) = localdomain {
            self.search = domains(list.split_whitespace());
        }
        if let Some(options) = res_options {
            self.options(options.split_whitespace());
        }
        self
    }

    /// Takes resolv.conf options; unknown ones and bad values are ignored.
    fn options<'a>(&mut self, options: impl Iterator<Item = &'a str>) {
        for option in options {
            if let Some(n) = option.strip_prefix("ndots:")
                && let Ok(n) = n.parse::<u32>()
            {
                self.ndots = n;
            } else if let Some(secs) = option.strip_prefix("timeout:")
                && let Ok(secs) = secs.parse::<u64>()
            {
                self.try_timeout = Duration::from_secs(secs.clamp(1, 30));
            } else if let Some(n) = option.strip_prefix("attempts:")
                && let Ok(n) = n.parse::<u32>()
            {
                self.attempts = n.clamp(1, 5);
            }
        }
    }
}

/// Search domains, without trailing dots; empty ones dropped.
fn domains<'a>(words: impl Iterator<Item = &'a str>) -> Vec<String> {
    words
        .map(|w| w.trim_end_matches('.'))
        .filter(|w| !w.is_empty())
        .map(str::to_owned)
        .collect()
}

/// The lookup order of nsswitch.conf's `hosts:` line, as c-ares reads it:
/// `files`/`file`/`local` for the host table and `dns`/`bind`/`resolve`
/// for DNS, each once, others ignored. Without one: the host table, then
/// DNS (c-ares's default `fb`).
fn lookups(nsswitch: &str) -> Vec<Source> {
    let line = nsswitch.lines().find_map(|line| {
        let (database, sources) = line.split_once(':')?;
        (database.trim() == "hosts").then_some(sources)
    });
    let mut order = Vec::new();
    for word in line.unwrap_or_default().split_whitespace() {
        let source = match word.to_ascii_lowercase().as_str() {
            "dns" | "bind" | "bind4" | "bind6" | "resolv" | "resolve" => Source::Dns,
            "files" | "file" | "local" | "local4" | "local6" => Source::Files,
            _ => continue,
        };
        if !order.contains(&source) {
            order.push(source);
        }
    }
    if order.is_empty() {
        order = vec![Source::Files, Source::Dns];
    }
    order
}

/// The names to try for `name`, in order, as c-ares's
/// `ares_search_name_list`: a name ending in a dot as is only; a name with
/// at least `ndots` dots as is first, then with each search domain; any
/// other with each search domain first, then as is.
pub(crate) fn search_names(name: &str, search: &[String], ndots: u32) -> Vec<String> {
    if name.ends_with('.') {
        return vec![name.to_owned()];
    }
    let dots = u32::try_from(name.matches('.').count()).unwrap_or(u32::MAX);
    let suffixed = search.iter().map(|domain| format!("{name}.{domain}"));
    if dots >= ndots {
        std::iter::once(name.to_owned()).chain(suffixed).collect()
    } else {
        suffixed.chain(std::iter::once(name.to_owned())).collect()
    }
}

/// The addresses `hosts`, a host table, gives `name` (case-insensitively,
/// names and aliases alike), in the table's order.
fn hosts_lookup(hosts: &str, name: &str) -> Vec<IpAddr> {
    let name = name.trim_end_matches('.');
    hosts
        .lines()
        .filter_map(|line| {
            let line = line.split('#').next().unwrap_or_default();
            let mut words = line.split_whitespace();
            let ip = words.next()?.parse::<IpAddr>().ok()?;
            words
                .any(|host| host.trim_end_matches('.').eq_ignore_ascii_case(name))
                .then_some(ip)
        })
        .collect()
}

/// Whether `name` is a localhost name (RFC 6761 6.3): `localhost`, or one
/// under it, with or without the trailing dot.
fn is_localhost(name: &str) -> bool {
    let name = name.trim_end_matches('.').to_ascii_lowercase();
    name == "localhost" || name.ends_with(".localhost")
}

/// Whether `name` is under `.onion`, which is never looked up (RFC 7686).
fn is_onion(name: &str) -> bool {
    let name = name.trim_end_matches('.').to_ascii_lowercase();
    name == "onion" || name.ends_with(".onion")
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
    // The unit tests' scripted servers listen for TCP on a port of their own:
    // no port can be had for sure that is free for both UDP and TCP (#189).
    #[cfg(test)]
    let server = tests::tcp_address_of(server);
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
mod names_tests;
#[cfg(test)]
mod tests;
