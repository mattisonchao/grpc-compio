use super::*;

/// The largest UDP reply read. Queries carry no EDNS, so a server answers in
/// 512 bytes or sets TC; the margin tolerates servers that send more.
pub(super) const MAX_UDP_REPLY: usize = 4096;

/// The most CNAMEs followed inside one answer.
pub(super) const MAX_CNAMES: usize = 8;

/// One query, and how to read its replies: the sans-IO step.
#[derive(Debug)]
pub(crate) struct Question {
    pub(super) id: u16,
    pub(super) name: Name,
    pub(super) record_type: RecordType,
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
    pub(super) fn answers(&self, answers: Vec<Record>) -> Vec<Record> {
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

/// One try at `server`: over UDP, then TCP if the answer was truncated.
pub(super) async fn exchange(
    question: &Question,
    server: SocketAddr,
) -> Result<Vec<Record>, DnsError> {
    match exchange_udp(question, server).await? {
        Some(records) => Ok(records),
        None => exchange_tcp(question, server).await,
    }
}

/// Asks over UDP; `None` if the reply was truncated. Datagrams from other
/// addresses or with another id are ignored.
pub(super) async fn exchange_udp(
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
pub(super) async fn exchange_tcp(
    question: &Question,
    server: SocketAddr,
) -> Result<Vec<Record>, DnsError> {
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
