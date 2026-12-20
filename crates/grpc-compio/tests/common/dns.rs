//! A fake DNS server for tests: answers from a table, over UDP and TCP on
//! the same port, on compio and on compio-sim.
//!
//! Included through `#[path]` by grpc-compio's unit tests and the client
//! test binary, so it names the runtime as `super::rt`: its parent module
//! brings `rt` into scope.

use std::cell::RefCell;
use std::collections::HashMap;
use std::net::{Ipv4Addr, SocketAddr};
use std::rc::Rc;

use hickory_proto::op::{Message, MessageType, OpCode, ResponseCode};
use hickory_proto::rr::rdata::{A, AAAA, CNAME, SRV, TXT};
use hickory_proto::rr::{Name, RData, Record, RecordType};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::rt;

/// What the server does with queries for one name.
#[derive(Clone, Debug, Default)]
struct Entry {
    records: Vec<RData>,
    /// Set TC on UDP replies (no records); answer in full over TCP.
    truncate: bool,
    /// Answer with this code and no records.
    code: Option<ResponseCode>,
    /// Never answer.
    silent: bool,
}

#[derive(Default)]
struct Table {
    names: HashMap<String, Entry>,
    /// Queries seen, as (name, type, over TCP).
    log: Vec<(String, RecordType, bool)>,
    /// Garbage sent before the real UDP reply: a mismatched id and a
    /// packet too short for an id.
    noise: bool,
}

/// A running fake DNS server; it stops when dropped.
pub struct FakeDns {
    addr: SocketAddr,
    table: Rc<RefCell<Table>>,
    _udp: rt::JoinHandle<()>,
    _tcp: rt::JoinHandle<()>,
}

fn key(name: &str) -> String {
    name.trim_end_matches('.').to_ascii_lowercase()
}

fn name(s: &str) -> Name {
    let mut name = Name::from_ascii(s).expect("a valid test name");
    name.set_fqdn(true);
    name
}

impl FakeDns {
    /// Starts a server on 127.0.0.1, on a free port.
    pub async fn start() -> FakeDns {
        Self::start_on(SocketAddr::new(Ipv4Addr::LOCALHOST.into(), 0)).await
    }

    /// Starts a server on `addr` (UDP, and TCP on the same port). With port
    /// 0, the UDP socket picks a free port; if TCP can't have the same port
    /// (another process holds it), it tries another.
    pub async fn start_on(addr: SocketAddr) -> FakeDns {
        // Ports TCP couldn't have, held so the next UDP bind gets another.
        let mut rejected = Vec::new();
        let (udp, tcp, addr) = loop {
            let udp = rt::UdpSocket::bind(addr).await.expect("bind UDP");
            let bound = udp.local_addr().expect("UDP address");
            match rt::TcpListener::bind(bound).await {
                Ok(tcp) => break (udp, tcp, bound),
                Err(_) if addr.port() == 0 && rejected.len() < 20 => rejected.push(udp),
                Err(error) => panic!("bind TCP on {bound}: {error}"),
            }
        };
        drop(rejected);
        let table = Rc::new(RefCell::new(Table::default()));
        let udp_task = rt::spawn(serve_udp(udp, table.clone()));
        let tcp_task = rt::spawn(serve_tcp(tcp, table.clone()));
        FakeDns {
            addr,
            table,
            _udp: udp_task,
            _tcp: tcp_task,
        }
    }

    /// Where it listens.
    pub fn addr(&self) -> SocketAddr {
        self.addr
    }

    fn entry(&self, name: &str, f: impl FnOnce(&mut Entry)) -> &Self {
        f(self.table.borrow_mut().names.entry(key(name)).or_default());
        self
    }

    /// Adds an A or AAAA record, by the address's family.
    pub fn ip(&self, host: &str, ip: impl Into<std::net::IpAddr>) -> &Self {
        let data = match ip.into() {
            std::net::IpAddr::V4(v4) => RData::A(A(v4)),
            std::net::IpAddr::V6(v6) => RData::AAAA(AAAA(v6)),
        };
        self.entry(host, |e| e.records.push(data))
    }

    /// Adds an SRV record (priority and weight 0).
    pub fn srv(&self, service: &str, target: &str, port: u16) -> &Self {
        self.srv_weighted(service, 0, 0, target, port)
    }

    /// Adds an SRV record with this priority and weight.
    pub fn srv_weighted(
        &self,
        service: &str,
        priority: u16,
        weight: u16,
        target: &str,
        port: u16,
    ) -> &Self {
        let data = RData::SRV(SRV::new(priority, weight, port, name(target)));
        self.entry(service, |e| e.records.push(data))
    }

    /// Adds a TXT record of one string.
    pub fn txt(&self, host: &str, text: &str) -> &Self {
        let data = RData::TXT(
            TXT::try_new(std::iter::once(text.as_bytes().to_vec())).expect("a short TXT string"),
        );
        self.entry(host, |e| e.records.push(data))
    }

    /// Makes `alias` a CNAME for `target`.
    pub fn cname(&self, alias: &str, target: &str) -> &Self {
        let data = RData::CNAME(CNAME(name(target)));
        self.entry(alias, |e| e.records.push(data))
    }

    /// UDP replies for `host` are truncated (TC, no records).
    pub fn truncate(&self, host: &str) -> &Self {
        self.entry(host, |e| e.truncate = true)
    }

    /// Queries for `host` get `code` (SERVFAIL, REFUSED, ...).
    pub fn fail(&self, host: &str, code: ResponseCode) -> &Self {
        self.entry(host, |e| e.code = Some(code))
    }

    /// Queries for `host` get no reply at all.
    pub fn silent(&self, host: &str) -> &Self {
        self.entry(host, |e| e.silent = true)
    }

    /// Sends two garbage datagrams (a wrong id, then a packet too short for
    /// an id) before each real UDP reply.
    pub fn noisy(&self) -> &Self {
        self.table.borrow_mut().noise = true;
        self
    }

    /// The queries seen so far, as (name, type, over TCP).
    pub fn queries(&self) -> Vec<(String, RecordType, bool)> {
        self.table.borrow().log.clone()
    }
}

/// The reply to `query`, or `None` to stay silent.
fn answer(table: &RefCell<Table>, query: &[u8], tcp: bool) -> Option<Vec<u8>> {
    let request = Message::from_vec(query).ok()?;
    let question = request.queries.first()?.clone();
    let qname = key(&question.name().to_ascii());
    let qtype = question.query_type();
    let mut table = table.borrow_mut();
    table.log.push((qname.clone(), qtype, tcp));
    let mut reply = Message::new(request.metadata.id, MessageType::Response, OpCode::Query);
    reply.metadata.recursion_desired = request.metadata.recursion_desired;
    reply.metadata.recursion_available = true;
    reply.add_query(question.clone());
    let Some(entry) = table.names.get(&qname).cloned() else {
        reply.metadata.response_code = ResponseCode::NXDomain;
        return Some(reply.to_vec().expect("encode"));
    };
    if entry.silent {
        return None;
    }
    if let Some(code) = entry.code {
        reply.metadata.response_code = code;
        return Some(reply.to_vec().expect("encode"));
    }
    if entry.truncate && !tcp {
        reply.metadata.truncation = true;
        return Some(reply.to_vec().expect("encode"));
    }
    // The records of the type asked, after any CNAMEs.
    let mut current = qname;
    let mut entry = Some(entry);
    for _ in 0..10 {
        let Some(e) = entry.take() else { break };
        let owner = name(&current);
        let mut alias = None;
        for data in &e.records {
            if data.record_type() == qtype {
                reply.add_answer(Record::from_rdata(owner.clone(), 60, data.clone()));
            } else if let RData::CNAME(target) = data {
                reply.add_answer(Record::from_rdata(owner.clone(), 60, data.clone()));
                alias = Some(key(&target.0.to_ascii()));
            }
        }
        if let Some(target) = alias {
            entry = table.names.get(&target).cloned();
            current = target;
        }
    }
    Some(reply.to_vec().expect("encode"))
}

async fn serve_udp(socket: rt::UdpSocket, table: Rc<RefCell<Table>>) {
    loop {
        let Ok((query, from)) = socket.recv_from(4096).await else {
            return;
        };
        let Some(reply) = answer(&table, &query, false) else {
            continue;
        };
        if table.borrow().noise {
            let mut wrong = reply.clone();
            wrong[0] ^= 0xff;
            let _ = socket.send_to(wrong, from).await;
            let _ = socket.send_to(vec![0], from).await;
        }
        let _ = socket.send_to(reply, from).await;
    }
}

async fn serve_tcp(listener: rt::TcpListener, table: Rc<RefCell<Table>>) {
    loop {
        let Ok((mut stream, _)) = listener.accept().await else {
            return;
        };
        let table = table.clone();
        rt::spawn(async move {
            let mut length = [0; 2];
            if stream.read_exact(&mut length).await.is_err() {
                return;
            }
            let mut query = vec![0; usize::from(u16::from_be_bytes(length))];
            if stream.read_exact(&mut query).await.is_err() {
                return;
            }
            let Some(reply) = answer(&table, &query, true) else {
                return;
            };
            let mut framed = (reply.len() as u16).to_be_bytes().to_vec();
            framed.extend_from_slice(&reply);
            let _ = stream.write_all(&framed).await;
            let _ = stream.flush().await;
        })
        .detach();
    }
}
