use std::net::{Ipv4Addr, Ipv6Addr};

use hickory_proto::rr::rdata::{A, AAAA, CNAME, SRV, TXT};

use super::*;
use crate::rt;

#[path = "../../../../tests/common/dns.rs"]
#[allow(dead_code)]
pub(super) mod fake;

use fake::FakeDns;

// --- resolv.conf ---

#[test]
fn resolv_conf_takes_three_servers_and_the_options() {
    let config = DnsConfig::parse(
        "# a comment\n\
         search example.com\n\
         nameserver 10.0.0.1\n\
         nameserver not-an-ip\n\
         nameserver\n\
         nameserver ::1\n\
         nameserver 10.0.0.3\n\
         nameserver 10.0.0.4\n\
         options ndots:2 timeout:3 attempts:4 rotate timeout:x attempts:y\n",
    );
    assert_eq!(
        config.servers,
        [
            "10.0.0.1:53".parse().unwrap(),
            "[::1]:53".parse().unwrap(),
            "10.0.0.3:53".parse().unwrap(),
        ]
    );
    assert_eq!(config.try_timeout, Duration::from_secs(3));
    assert_eq!(config.attempts, 4);
}

#[test]
fn resolv_conf_options_are_capped_as_glibc() {
    let config = DnsConfig::parse("nameserver 1.1.1.1\noptions timeout:600 attempts:99\n");
    assert_eq!(config.try_timeout, Duration::from_secs(30));
    assert_eq!(config.attempts, 5);
    let config = DnsConfig::parse("options timeout:0 attempts:0\n");
    assert_eq!(config.try_timeout, Duration::from_secs(1));
    assert_eq!(config.attempts, 1);
}

#[test]
fn no_resolv_conf_means_the_local_server() {
    let config = DnsConfig::from_file("/nonexistent/resolv.conf");
    assert_eq!(
        config.servers,
        [
            SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 53),
            SocketAddr::new(Ipv6Addr::LOCALHOST.into(), 53),
        ]
    );
    assert_eq!(config.try_timeout, TRY_TIMEOUT);
    assert_eq!(config.attempts, 2);
    assert_eq!(config.lookup_timeout, LOOKUP_TIMEOUT);
    // The system's file has at least one server, or the default ones.
    assert!(!DnsConfig::system().servers.is_empty());
    assert_eq!(DnsConfig::server(config.servers[0]).servers.len(), 1);
}

// --- the sans-IO step ---

fn reply_to(question: &Question) -> Message {
    let mut reply = Message::new(question.id, MessageType::Response, OpCode::Query);
    reply.add_query(Query::query(question.name.clone(), question.record_type));
    reply
}

fn record(owner: &str, data: RData) -> Record {
    let mut name = Name::from_ascii(owner).unwrap();
    name.set_fqdn(true);
    Record::from_rdata(name, 60, data)
}

fn records(reply: Reply) -> Vec<RData> {
    match reply {
        Reply::Records(records) => records.into_iter().map(|r| r.data).collect(),
        other => panic!("expected records, got {other:?}"),
    }
}

fn target(s: &str) -> Name {
    let mut name = Name::from_ascii(s).unwrap();
    name.set_fqdn(true);
    name
}

#[test]
fn the_query_asks_for_the_name_and_type() {
    let question = Question::new("svc.example.com", RecordType::SRV, 0x1234).unwrap();
    let query = Message::from_vec(&question.encode()).unwrap();
    assert_eq!(query.metadata.id, 0x1234);
    assert_eq!(query.metadata.message_type, MessageType::Query);
    assert!(query.metadata.recursion_desired);
    assert_eq!(query.queries.len(), 1);
    assert_eq!(query.queries[0].name(), &target("svc.example.com."));
    assert_eq!(query.queries[0].query_type(), RecordType::SRV);
}

#[test]
fn an_invalid_name_is_refused() {
    let label = "x".repeat(64);
    let error = Question::new(&label, RecordType::A, 1).unwrap_err();
    assert!(matches!(error, DnsError::InvalidName(ref n) if *n == label));
    assert!(error.to_string().contains("invalid DNS name"));
}

#[test]
fn reads_a_and_aaaa_answers() {
    let question = Question::new("host", RecordType::A, 7).unwrap();
    let mut reply = reply_to(&question);
    reply.add_answer(record("host", RData::A(A::new(10, 0, 0, 1))));
    reply.add_answer(record("host", RData::A(A::new(10, 0, 0, 2))));
    // Another name's and another type's records are left out.
    reply.add_answer(record("other", RData::A(A::new(10, 0, 0, 3))));
    reply.add_answer(record("host", RData::AAAA(AAAA(Ipv6Addr::LOCALHOST))));
    assert_eq!(
        records(question.read(&reply.to_vec().unwrap())),
        [RData::A(A::new(10, 0, 0, 1)), RData::A(A::new(10, 0, 0, 2))]
    );

    let question = Question::new("HOST", RecordType::AAAA, 8).unwrap();
    let mut reply = reply_to(&question);
    reply.add_answer(record("host", RData::AAAA(AAAA(Ipv6Addr::LOCALHOST))));
    assert_eq!(
        records(question.read(&reply.to_vec().unwrap())),
        [RData::AAAA(AAAA(Ipv6Addr::LOCALHOST))],
        "names compare without case"
    );
}

#[test]
fn reads_srv_and_txt_answers() {
    let question = Question::new("_grpclb._tcp.svc", RecordType::SRV, 9).unwrap();
    let mut reply = reply_to(&question);
    let srv = RData::SRV(SRV::new(1, 2, 1234, target("lb.svc")));
    reply.add_answer(record("_grpclb._tcp.svc", srv.clone()));
    assert_eq!(records(question.read(&reply.to_vec().unwrap())), [srv]);

    let question = Question::new("_grpc_config.svc", RecordType::TXT, 10).unwrap();
    let mut reply = reply_to(&question);
    let txt = RData::TXT(TXT::try_new(std::iter::once(b"grpc_config=[]".to_vec())).unwrap());
    reply.add_answer(record("_grpc_config.svc", txt.clone()));
    assert_eq!(records(question.read(&reply.to_vec().unwrap())), [txt]);
}

#[test]
fn follows_cnames_in_the_answer() {
    let question = Question::new("alias", RecordType::A, 11).unwrap();
    let mut reply = reply_to(&question);
    reply.add_answer(record("alias", RData::CNAME(CNAME(target("middle")))));
    reply.add_answer(record("middle", RData::CNAME(CNAME(target("real")))));
    reply.add_answer(record("real", RData::A(A::new(10, 0, 0, 9))));
    assert_eq!(
        records(question.read(&reply.to_vec().unwrap())),
        [RData::A(A::new(10, 0, 0, 9))]
    );

    // A CNAME whose target's records aren't in the answer: nothing.
    let mut reply = reply_to(&question);
    reply.add_answer(record("alias", RData::CNAME(CNAME(target("elsewhere")))));
    assert!(records(question.read(&reply.to_vec().unwrap())).is_empty());

    // A CNAME loop ends after the limit.
    let mut reply = reply_to(&question);
    reply.add_answer(record("alias", RData::CNAME(CNAME(target("alias")))));
    assert!(records(question.read(&reply.to_vec().unwrap())).is_empty());
}

#[test]
fn nxdomain_and_nodata_are_empty_not_errors() {
    let question = Question::new("gone", RecordType::SRV, 12).unwrap();
    let mut reply = reply_to(&question);
    reply.metadata.response_code = ResponseCode::NXDomain;
    assert!(records(question.read(&reply.to_vec().unwrap())).is_empty());
    let reply = reply_to(&question);
    assert!(records(question.read(&reply.to_vec().unwrap())).is_empty());
}

#[test]
fn a_server_error_fails() {
    let question = Question::new("host", RecordType::A, 13).unwrap();
    let mut reply = reply_to(&question);
    reply.metadata.response_code = ResponseCode::ServFail;
    let Reply::Failed(error) = question.read(&reply.to_vec().unwrap()) else {
        panic!("SERVFAIL should fail");
    };
    assert!(matches!(error, DnsError::Server(ResponseCode::ServFail)));
    assert!(error.to_string().contains("DNS server error"));
}

#[test]
fn tc_asks_for_tcp() {
    let question = Question::new("big", RecordType::SRV, 14).unwrap();
    let mut reply = reply_to(&question);
    reply.metadata.truncation = true;
    assert!(matches!(
        question.read(&reply.to_vec().unwrap()),
        Reply::Truncated
    ));
}

#[test]
fn other_messages_are_not_ours() {
    let question = Question::new("host", RecordType::A, 15).unwrap();
    // Another id.
    let mut reply = reply_to(&question);
    reply.metadata.id = 16;
    assert!(matches!(
        question.read(&reply.to_vec().unwrap()),
        Reply::NotOurs
    ));
    // Too short for an id.
    assert!(matches!(question.read(&[0]), Reply::NotOurs));
    // A query, not a response.
    assert!(matches!(question.read(&question.encode()), Reply::NotOurs));
}

#[test]
fn a_malformed_reply_fails() {
    let question = Question::new("host", RecordType::A, 17).unwrap();
    let mut reply = reply_to(&question);
    reply.add_answer(record("host", RData::A(A::new(10, 0, 0, 1))));
    let bytes = reply.to_vec().unwrap();
    // Cut inside the answer: our id, but not a whole message.
    let Reply::Failed(error) = question.read(&bytes[..bytes.len() - 3]) else {
        panic!("a cut reply should fail");
    };
    assert!(matches!(error, DnsError::Malformed));
    assert_eq!(error.to_string(), "malformed DNS reply");
}

// --- over the network, against the fake server ---

pub(super) fn quick(servers: Vec<SocketAddr>) -> DnsConfig {
    DnsConfig {
        servers,
        try_timeout: Duration::from_secs(1),
        attempts: 2,
        ..DnsConfig::empty()
    }
}

fn ips(records: Vec<Record>) -> Vec<IpAddr> {
    records.iter().filter_map(|r| r.data.ip_addr()).collect()
}

#[test]
fn queries_over_udp() {
    rt::test(|| async {
        let dns = FakeDns::start().await;
        dns.ip("svc", Ipv4Addr::new(10, 0, 0, 1))
            .ip("svc", Ipv4Addr::new(10, 0, 0, 2))
            .noisy();
        let config = DnsConfig::server(dns.addr());
        let found = query(&config, "svc", RecordType::A).await.unwrap();
        assert_eq!(
            ips(found),
            [Ipv4Addr::new(10, 0, 0, 1), Ipv4Addr::new(10, 0, 0, 2)]
        );
        assert!(
            query(&config, "nosuch", RecordType::A)
                .await
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            dns.queries(),
            [
                ("svc".to_owned(), RecordType::A, false),
                ("nosuch".to_owned(), RecordType::A, false),
            ]
        );
    });
}

#[test]
fn a_truncated_answer_is_asked_again_over_tcp() {
    rt::test(|| async {
        let dns = FakeDns::start().await;
        dns.srv("_grpclb._tcp.svc", "lb", 1234)
            .truncate("_grpclb._tcp.svc");
        let config = DnsConfig::server(dns.addr());
        let found = query(&config, "_grpclb._tcp.svc", RecordType::SRV)
            .await
            .unwrap();
        assert_eq!(found.len(), 1);
        assert_eq!(
            dns.queries(),
            [
                ("_grpclb._tcp.svc".to_owned(), RecordType::SRV, false),
                ("_grpclb._tcp.svc".to_owned(), RecordType::SRV, true),
            ]
        );
    });
}

#[test]
fn a_silent_or_failing_server_passes_to_the_next() {
    rt::test(|| async {
        let silent = FakeDns::start().await;
        silent.silent("svc");
        let failing = FakeDns::start().await;
        failing.fail("svc", ResponseCode::Refused);
        let good = FakeDns::start().await;
        good.ip("svc", Ipv4Addr::new(10, 0, 0, 7));
        let config = quick(vec![silent.addr(), failing.addr(), good.addr()]);
        let start = rt::now();
        let found = query(&config, "svc", RecordType::A).await.unwrap();
        assert_eq!(ips(found), [Ipv4Addr::new(10, 0, 0, 7)]);
        assert!(rt::now() - start >= config.try_timeout);
    });
}

#[test]
fn every_server_failing_is_an_error() {
    rt::test(|| async {
        let failing = FakeDns::start().await;
        failing.fail("svc", ResponseCode::ServFail);
        let config = quick(vec![failing.addr()]);
        let error = query(&config, "svc", RecordType::A).await.unwrap_err();
        assert!(matches!(error, DnsError::Server(ResponseCode::ServFail)));
        // Each round asks again.
        assert_eq!(failing.queries().len(), 2);

        let silent = FakeDns::start().await;
        silent.silent("svc");
        let config = quick(vec![silent.addr()]);
        let start = rt::now();
        let error = query(&config, "svc", RecordType::A).await.unwrap_err();
        assert!(matches!(error, DnsError::Timeout));
        assert_eq!(error.to_string(), "DNS lookup timed out");
        assert!(rt::now() - start >= Duration::from_secs(2));

        let error = query(&quick(Vec::new()), "svc", RecordType::A)
            .await
            .unwrap_err();
        assert!(matches!(error, DnsError::NoServers));
        assert_eq!(error.to_string(), "no DNS server to ask");
    });
}

#[test]
fn the_whole_lookup_is_bounded() {
    rt::test(|| async {
        let silent = FakeDns::start().await;
        silent.silent("svc");
        let config = DnsConfig {
            lookup_timeout: Duration::from_millis(1500),
            ..quick(vec![silent.addr()])
        };
        let start = rt::now();
        let error = query(&config, "svc", RecordType::A).await.unwrap_err();
        assert!(matches!(error, DnsError::Timeout));
        let took = rt::now() - start;
        assert!(took >= Duration::from_millis(1500) && took < Duration::from_secs(2));
    });
}

thread_local! {
    /// The TCP address of each live [`scripted`] server, by its UDP address.
    static TCP_OF: std::cell::RefCell<std::collections::HashMap<SocketAddr, SocketAddr>> =
        std::cell::RefCell::default();
}

/// Where the resolver's TCP exchanges with `server` connect in these
/// tests: a [`scripted`] server's own TCP address, else `server`.
pub(super) fn tcp_address_of(server: SocketAddr) -> SocketAddr {
    TCP_OF.with(|routes| routes.borrow().get(&server).copied().unwrap_or(server))
}

/// Sends a [`scripted`] server's TCP exchanges to its own TCP address while
/// it lives.
struct TcpRoute(SocketAddr);

impl TcpRoute {
    fn new(udp: SocketAddr, tcp: SocketAddr) -> Self {
        TCP_OF.with(|routes| routes.borrow_mut().insert(udp, tcp));
        TcpRoute(udp)
    }
}

impl Drop for TcpRoute {
    fn drop(&mut self) {
        TCP_OF.with(|routes| routes.borrow_mut().remove(&self.0));
    }
}

/// The TCP side of a [`scripted`] server's port: a listener, or a hold on
/// the port that never listens, so a dial there is refused.
enum TcpSide {
    Listen(rt::TcpListener),
    /// A socket bound to the port without listening (Linux refuses a dial
    /// to it; elsewhere the port is let go), and the port.
    #[cfg(not(compio_sim))]
    Hold(#[allow(dead_code)] Option<socket2::Socket>, u16),
    /// compio-sim: the run's ports are its own, so nothing needs holding.
    #[cfg(compio_sim)]
    Hold(u16),
}

impl TcpSide {
    async fn bind(listen: bool) -> Self {
        let local = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0);
        if listen {
            return TcpSide::Listen(rt::TcpListener::bind(local).await.unwrap());
        }
        #[cfg(not(compio_sim))]
        {
            use socket2::{Domain, Socket, Type};
            let socket = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
            socket.bind(&local.into()).unwrap();
            let port = socket.local_addr().unwrap().as_socket().unwrap().port();
            TcpSide::Hold(cfg!(target_os = "linux").then_some(socket), port)
        }
        #[cfg(compio_sim)]
        {
            let listener = rt::TcpListener::bind(local).await.unwrap();
            TcpSide::Hold(listener.local_addr().unwrap().port())
        }
    }

    fn port(&self) -> u16 {
        match self {
            TcpSide::Listen(listener) => listener.local_addr().unwrap().port(),
            #[cfg(not(compio_sim))]
            TcpSide::Hold(_, port) => *port,
            #[cfg(compio_sim)]
            TcpSide::Hold(port) => *port,
        }
    }
}

/// A UDP socket and the TCP side (see [`TcpSide`]) of one loopback port.
/// The TCP side is bound first and UDP then on its port, again on another
/// port while UDP's is taken: a port the kernel picked for UDP could be
/// another test's for TCP, whose bind then failed under load (#167).
/// A server that answers every UDP query with TC (first from another
/// port, which the client ignores), and every TCP query with what
/// `tcp_reply` makes of it; `None` for no TCP listener.
async fn scripted(
    tcp_reply: Option<fn(Message) -> Vec<u8>>,
) -> (SocketAddr, Vec<rt::JoinHandle<()>>) {
    let local = SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0);
    let udp = rt::UdpSocket::bind(local).await.unwrap();
    let addr = udp.local_addr().unwrap();
    // TCP on a port of its own, which the kernel picks free: the resolver's
    // TCP exchanges reach it through the route, so no port has to be free
    // for both protocols (#189).
    let tcp = TcpSide::bind(tcp_reply.is_some()).await;
    let route = TcpRoute::new(
        addr,
        SocketAddr::new(Ipv4Addr::LOCALHOST.into(), tcp.port()),
    );
    let stranger = rt::UdpSocket::bind(local).await.unwrap();
    let mut tasks = vec![rt::spawn(async move {
        loop {
            let Ok((query, from)) = udp.recv_from(512).await else {
                return;
            };
            let query = Message::from_vec(&query).unwrap();
            let mut reply = Message::new(query.metadata.id, MessageType::Response, OpCode::Query);
            reply.metadata.truncation = true;
            let reply = reply.to_vec().unwrap();
            let _ = stranger.send_to(reply.clone(), from).await;
            let _ = udp.send_to(reply, from).await;
        }
    })];
    match (tcp_reply, tcp) {
        (Some(tcp_reply), TcpSide::Listen(listener)) => tasks.push(rt::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            let _route = route;
            loop {
                let Ok((mut stream, _)) = listener.accept().await else {
                    return;
                };
                let mut length = [0; 2];
                stream.read_exact(&mut length).await.unwrap();
                let mut query = vec![0; usize::from(u16::from_be_bytes(length))];
                stream.read_exact(&mut query).await.unwrap();
                let reply = tcp_reply(Message::from_vec(&query).unwrap());
                let mut framed = (reply.len() as u16).to_be_bytes().to_vec();
                framed.extend_from_slice(&reply);
                stream.write_all(&framed).await.unwrap();
                stream.flush().await.unwrap();
            }
        })),
        // No TCP replies: the port stays held, refusing dials, while the
        // server runs.
        (_, held) => tasks.push(rt::spawn(async move {
            let _held = held;
            let _route = route;
            std::future::pending::<()>().await
        })),
    }
    (addr, tasks)
}

fn response(query: &Message) -> Message {
    Message::new(query.metadata.id, MessageType::Response, OpCode::Query)
}

#[test]
fn tcp_failures_are_errors() {
    rt::test(|| async {
        // No TCP listener: the connection is refused.
        let (addr, _tasks) = scripted(None).await;
        let error = query(&quick(vec![addr]), "svc", RecordType::A)
            .await
            .unwrap_err();
        assert!(matches!(error, DnsError::Io(_)), "{error:?}");
        assert!(error.to_string().starts_with("DNS I/O"));

        // Truncated over TCP too.
        let (addr, _tasks) = scripted(Some(|q| {
            let mut reply = response(&q);
            reply.metadata.truncation = true;
            reply.to_vec().unwrap()
        }))
        .await;
        let error = query(&quick(vec![addr]), "svc", RecordType::A)
            .await
            .unwrap_err();
        assert!(matches!(error, DnsError::Malformed), "{error:?}");

        // An error code over TCP.
        let (addr, _tasks) = scripted(Some(|q| {
            let mut reply = response(&q);
            reply.metadata.response_code = ResponseCode::ServFail;
            reply.to_vec().unwrap()
        }))
        .await;
        let error = query(&quick(vec![addr]), "svc", RecordType::A)
            .await
            .unwrap_err();
        assert!(matches!(error, DnsError::Server(ResponseCode::ServFail)));
    });
}

#[test]
fn lookup_ip_finds_both_families() {
    rt::test(|| async {
        let dns = FakeDns::start().await;
        dns.ip("both", Ipv4Addr::new(10, 0, 0, 1))
            .ip("both", Ipv6Addr::LOCALHOST)
            .cname("alias", "both")
            .ip("v4", Ipv4Addr::new(10, 0, 0, 2))
            .txt("text-only", "hello")
            .fail("broken", ResponseCode::ServFail);
        let config = quick(vec![dns.addr()]);
        let port = 50051;
        assert_eq!(
            lookup_ip(&config, "both", port).await.unwrap(),
            [
                SocketAddr::new(Ipv6Addr::LOCALHOST.into(), port),
                SocketAddr::new(Ipv4Addr::new(10, 0, 0, 1).into(), port),
            ]
        );
        assert_eq!(
            lookup_ip(&config, "alias", port).await.unwrap().len(),
            2,
            "through the CNAME"
        );
        assert_eq!(
            lookup_ip(&config, "v4", port).await.unwrap(),
            [SocketAddr::new(Ipv4Addr::new(10, 0, 0, 2).into(), port)]
        );
        // An address needs no lookup.
        let before = dns.queries().len();
        assert_eq!(
            lookup_ip(&config, "192.0.2.1", port).await.unwrap(),
            [SocketAddr::new(Ipv4Addr::new(192, 0, 2, 1).into(), port)]
        );
        assert_eq!(dns.queries().len(), before);
        // No addresses: not found.
        let error = lookup_ip(&config, "text-only", port).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
        let error = lookup_ip(&config, "nosuch", port).await.unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::NotFound);
        // Both lookups failing: their error.
        let error = lookup_ip(&config, "broken", port).await.unwrap_err();
        assert!(error.to_string().contains("DNS server error"), "{error}");
    });
}

// --- grpclb balancers (gRFC A5) ---

#[test]
fn grpclb_balancers_keep_dns_order_and_skip_targets_without_addresses() {
    rt::test(|| async {
        let dns = FakeDns::start().await;
        dns.srv_weighted("_grpclb._tcp.svc", 9, 1, "lb-b", 1001)
            .srv("_grpclb._tcp.svc", "gone", 1002)
            .srv_weighted("_grpclb._tcp.svc", 0, 9, "lb-a.", 1003)
            .ip("lb-b", Ipv4Addr::new(10, 0, 0, 2))
            .ip("lb-a", Ipv6Addr::LOCALHOST)
            .ip("lb-a", Ipv4Addr::new(10, 0, 0, 1));
        let config = quick(vec![dns.addr()]);
        let balancers = grpclb_balancers(&config, "svc").await;
        let found: Vec<(SocketAddr, &str)> =
            balancers.iter().map(|b| (b.address, &*b.name)).collect();
        assert_eq!(
            found,
            [
                ("10.0.0.2:1001".parse().unwrap(), "lb-b"),
                ("[::1]:1003".parse().unwrap(), "lb-a"),
                ("10.0.0.1:1003".parse().unwrap(), "lb-a"),
            ]
        );
        // No SRV records, or a failed lookup: none.
        assert!(grpclb_balancers(&config, "other").await.is_empty());
        dns.fail("_grpclb._tcp.broken", ResponseCode::ServFail);
        assert!(grpclb_balancers(&config, "broken").await.is_empty());
    });
}

#[test]
fn grpclb_balancers_skip_an_srv_record_without_srv_data() {
    rt::test(|| async {
        // A broken server answers with opcode UPDATE, in which an SRV record
        // with no data (RDLENGTH 0) parses as an update record of type SRV:
        // it is of the type asked, but names no balancer. The well-formed
        // record beside it still counts.
        let (addr, _tasks) = scripted(Some(|query| {
            let id = query.metadata.id;
            let mut reply = Message::new(id, MessageType::Response, OpCode::Update);
            let owner = "_grpclb._tcp.svc";
            let mut name = Name::from_ascii(owner).unwrap();
            name.set_fqdn(true);
            reply.add_answer(Record::update0(name, 60, RecordType::SRV));
            let srv = SRV::new(0, 0, 1001, target("192.0.2.1"));
            reply.add_answer(record(owner, RData::SRV(srv)));
            reply.to_vec().unwrap()
        }))
        .await;
        let balancers = grpclb_balancers(&quick(vec![addr]), "svc").await;
        let found: Vec<(SocketAddr, &str)> =
            balancers.iter().map(|b| (b.address, &*b.name)).collect();
        assert_eq!(found, [("192.0.2.1:1001".parse().unwrap(), "192.0.2.1")]);
    });
}

#[test]
fn join_waits_for_both() {
    rt::test(|| async {
        let start = rt::now();
        let (a, b) = join(
            async {
                rt::sleep(Duration::from_millis(20)).await;
                1
            },
            async {
                rt::sleep(Duration::from_millis(10)).await;
                2
            },
        )
        .await;
        assert_eq!((a, b), (1, 2));
        assert!(rt::now() - start >= Duration::from_millis(20));
    });
}
