//! HTTP CONNECT proxies (gRFC A1): which proxy a connection goes through,
//! and the CONNECT handshake that opens a tunnel through it, as a sans-IO
//! state machine.

use std::fmt;
use std::future::poll_fn;
use std::io;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::task::{Context, Poll};

use base64::Engine;
use bytes::{Bytes, BytesMut};
use http::Uri;
use percent_encoding::percent_decode_str;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::routing::CoreId;

/// The longest CONNECT response head accepted.
const MAX_HEAD: usize = 16 * 1024;

/// An HTTP proxy that connections are tunneled through with `CONNECT`.
///
/// ```
/// use grpc_compio::client::{Endpoint, Proxy};
///
/// let proxy = Proxy::new("http://user:secret@proxy.internal:3128")?;
/// let endpoint = Endpoint::from_static("http://api.example.com").proxy(proxy);
/// # Ok::<(), grpc_compio::client::ProxyError>(())
/// ```
#[derive(Clone, PartialEq, Eq)]
pub struct Proxy {
    host: String,
    port: u16,
    auth: Option<(String, String)>,
}

/// A proxy address that can't be used.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
#[must_use]
pub enum ProxyError {
    /// The address can't be parsed or used; `why` says why.
    #[error("invalid proxy {address:?}: {why}")]
    Invalid {
        /// The address given.
        address: String,
        /// What is wrong with it.
        why: &'static str,
    },
}

impl fmt::Debug for Proxy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        // Never the password.
        f.debug_struct("Proxy")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("user", &self.auth.as_ref().map(|(user, _)| user))
            .finish()
    }
}

impl Proxy {
    /// A proxy from `http://[user:password@]host[:port]`, or `host[:port]`.
    /// The port defaults to 80. A user and password in the address are
    /// sent as `Proxy-Authorization: Basic`; they may be percent-encoded.
    pub fn new(address: &str) -> Result<Self, ProxyError> {
        let error = |why| ProxyError::Invalid {
            address: address.to_owned(),
            why,
        };
        let rest = match address.split_once("://") {
            Some((scheme, rest)) if scheme.eq_ignore_ascii_case("http") => rest,
            Some(_) => return Err(error("only http:// proxies are supported")),
            None => address,
        };
        // Drop any path.
        let rest = rest.split('/').next().unwrap_or_default();
        let (auth, host_port) = match rest.rsplit_once('@') {
            Some((auth, host_port)) => {
                let (user, password) = auth.split_once(':').unwrap_or((auth, ""));
                let decode = |s: &str| {
                    percent_decode_str(s)
                        .decode_utf8()
                        .map(|s| s.into_owned())
                        .map_err(|_| error("the user or password is not UTF-8"))
                };
                (Some((decode(user)?, decode(password)?)), host_port)
            }
            None => (None, rest),
        };
        if host_port.is_empty() {
            return Err(error("no host"));
        }
        let (host, port) = match host_port.strip_prefix('[') {
            Some(v6) => {
                let (ip, after) = v6
                    .split_once(']')
                    .ok_or_else(|| error("bad IPv6 address"))?;
                ip.parse::<std::net::Ipv6Addr>()
                    .map_err(|_| error("bad IPv6 address"))?;
                (format!("[{ip}]"), after.strip_prefix(':'))
            }
            None => match host_port.split_once(':') {
                Some((host, port)) => (host.to_owned(), Some(port)),
                None => (host_port.to_owned(), None),
            },
        };
        if host.is_empty() || (!host.starts_with('[') && host.contains([' ', '@'])) {
            return Err(error("bad host"));
        }
        let port = match port {
            Some(port) => port.parse().map_err(|_| error("bad port"))?,
            None => 80,
        };
        Ok(Proxy { host, port, auth })
    }

    /// Sends `Proxy-Authorization: Basic` with `user` and `password`.
    pub fn basic_auth(mut self, user: impl Into<String>, password: impl Into<String>) -> Self {
        self.auth = Some((user.into(), password.into()));
        self
    }

    /// The proxy's host, as given (IPv6 addresses keep their brackets).
    pub fn host(&self) -> &str {
        &self.host
    }

    /// The proxy's port.
    pub fn port(&self) -> u16 {
        self.port
    }

    /// The host without IPv6 brackets, for resolving.
    pub(crate) fn bare_host(&self) -> &str {
        self.host.trim_start_matches('[').trim_end_matches(']')
    }

    /// Everything that tells proxies apart, as one string.
    pub(crate) fn key(&self) -> String {
        match &self.auth {
            None => format!("{}:{}", self.host, self.port),
            Some((user, password)) => {
                format!("{}:{}:{user:?}:{password:?}", self.host, self.port)
            }
        }
    }
}

impl From<SocketAddr> for Proxy {
    /// A proxy at `address`, with no credentials: as xDS gives one per
    /// endpoint (gRFC A86).
    fn from(address: SocketAddr) -> Self {
        Proxy {
            host: match address.ip() {
                IpAddr::V4(ip) => ip.to_string(),
                IpAddr::V6(ip) => format!("[{ip}]"),
            },
            port: address.port(),
            auth: None,
        }
    }
}

/// Where a channel's proxy comes from.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub(crate) enum ProxySetting {
    /// From the environment, as gRPC does (the default).
    #[default]
    Env,
    Explicit(Proxy),
    /// Never through a proxy.
    Off,
}

impl ProxySetting {
    /// The proxy a connection to `host:port` goes through, if any.
    pub(crate) fn for_target(&self, host: &str, port: u16) -> Option<Proxy> {
        match self {
            ProxySetting::Off => None,
            ProxySetting::Explicit(proxy) => Some(proxy.clone()),
            ProxySetting::Env => from_env(|name| std::env::var(name).ok(), host, port)
                .unwrap_or_else(|error| {
                    tracing::warn!(%error, "ignoring the proxy environment variable");
                    None
                }),
        }
    }
}

/// The proxy that `env` names for a connection to `host:port`: from
/// `grpc_proxy`, else `https_proxy`, else `http_proxy` (each also in upper
/// case), unless `no_grpc_proxy` (else `no_proxy`) excludes the target.
pub(crate) fn from_env(
    env: impl Fn(&str) -> Option<String>,
    host: &str,
    port: u16,
) -> Result<Option<Proxy>, ProxyError> {
    let get = |name: &str| {
        env(name)
            .or_else(|| env(&name.to_ascii_uppercase()))
            .filter(|v| !v.trim().is_empty())
    };
    let Some(address) = ["grpc_proxy", "https_proxy", "http_proxy"]
        .into_iter()
        .find_map(get)
    else {
        return Ok(None);
    };
    let excluded = ["no_grpc_proxy", "no_proxy"]
        .into_iter()
        .find_map(get)
        .is_some_and(|list| excluded(&list, host, port));
    if excluded {
        return Ok(None);
    }
    Proxy::new(address.trim()).map(Some)
}

/// Whether the `no_proxy` list `list` excludes `host:port`. Entries are
/// separated by commas or spaces:
///
/// - `*` excludes everything;
/// - a domain (`example.com` or `.example.com`) excludes it and its
///   subdomains;
/// - an IP address excludes that address, and `ip/prefix` a whole range;
/// - any of those with `:port` excludes only that port.
pub(crate) fn excluded(list: &str, host: &str, port: u16) -> bool {
    let host = host
        .trim_start_matches('[')
        .trim_end_matches(']')
        .trim_end_matches('.')
        .to_ascii_lowercase();
    let ip = host.parse::<IpAddr>().ok();
    list.split([',', ' '])
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
        .any(|entry| {
            if entry == "*" {
                return true;
            }
            let (entry, entry_port) = split_port(entry);
            if entry_port.is_some_and(|p| p != port) {
                return false;
            }
            let entry = entry.to_ascii_lowercase();
            if let Some((net, prefix)) = entry.split_once('/') {
                return match (ip, net.parse::<IpAddr>(), prefix.parse::<u32>()) {
                    (Some(ip), Ok(net), Ok(prefix)) => in_range(ip, net, prefix),
                    _ => false,
                };
            }
            let entry = entry.trim_end_matches('.');
            if let Ok(entry_ip) = entry.parse::<IpAddr>() {
                return ip == Some(entry_ip);
            }
            let domain = entry.trim_start_matches("*.").trim_start_matches('.');
            !domain.is_empty()
                && (host == domain
                    || host
                        .strip_suffix(domain)
                        .is_some_and(|rest| rest.ends_with('.')))
        })
}

/// `host:port`, `[v6]:port`, or no port.
fn split_port(entry: &str) -> (&str, Option<u16>) {
    if let Some(rest) = entry.strip_prefix('[') {
        return match rest.split_once(']') {
            Some((ip, port)) => (ip, port.strip_prefix(':').and_then(|p| p.parse().ok())),
            None => (entry, None),
        };
    }
    match entry.rsplit_once(':') {
        // One colon: a port. More: a bare IPv6 address.
        Some((host, port)) if !host.contains(':') => match port.parse() {
            Ok(port) => (host, Some(port)),
            Err(_) => (entry, None),
        },
        _ => (entry, None),
    }
}

fn in_range(ip: IpAddr, net: IpAddr, prefix: u32) -> bool {
    match (ip, net) {
        (IpAddr::V4(ip), IpAddr::V4(net)) if prefix <= 32 => {
            let mask = u32::MAX.checked_shl(32 - prefix).unwrap_or(0);
            u32::from(ip) & mask == u32::from(net) & mask
        }
        (IpAddr::V6(ip), IpAddr::V6(net)) if prefix <= 128 => {
            let mask = u128::MAX.checked_shl(128 - prefix).unwrap_or(0);
            u128::from(ip) & mask == u128::from(net) & mask
        }
        _ => false,
    }
}

/// The `host:port` a CONNECT asks for: `uri`'s, with the scheme's default
/// port.
pub(crate) fn authority_of(uri: &Uri, tls: bool) -> (String, u16) {
    let host = uri.host().unwrap_or_default().to_owned();
    let port = uri.port_u16().unwrap_or(if tls { 443 } else { 80 });
    (host, port)
}

/// The CONNECT handshake: the request to send, then the response read
/// until its head ends.
pub(crate) struct Handshake {
    head: BytesMut,
}

/// How the handshake went with what has been read so far.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Progress {
    /// The response head hasn't ended yet: read more.
    More,
    /// The tunnel is open. `rest` came after the head, from the server.
    Open { rest: Bytes },
    /// The proxy refused, or answered something that isn't HTTP.
    Failed(String),
}

impl Handshake {
    pub(crate) fn new() -> Self {
        Handshake {
            head: BytesMut::new(),
        }
    }

    /// The request that asks `proxy` for a tunnel to `host:port`.
    pub(crate) fn request(proxy: &Proxy, host: &str, port: u16) -> Bytes {
        let mut request = format!(
            "CONNECT {host}:{port} HTTP/1.1\r\nHost: {host}:{port}\r\nUser-Agent: grpc-compio/{}\r\n",
            env!("CARGO_PKG_VERSION")
        );
        if let Some((user, password)) = &proxy.auth {
            let token =
                base64::engine::general_purpose::STANDARD.encode(format!("{user}:{password}"));
            request.push_str(&format!("Proxy-Authorization: Basic {token}\r\n"));
        }
        request.push_str("\r\n");
        Bytes::from(request)
    }

    /// The request that steers a connection to server core `core`, through
    /// `port`, the port dialed: `CONNECT core-<core>:<port>`, exactly as
    /// the core-routing wire spec writes it.
    pub(crate) fn steer_request(core: CoreId, port: u16) -> Bytes {
        let target = format!("core-{core}:{port}");
        Bytes::from(format!(
            "CONNECT {target} HTTP/1.1\r\nHost: {target}\r\n\r\n"
        ))
    }

    /// The status code of the response head, once [`read`](Self::read)
    /// reported [`Progress::Open`].
    pub(crate) fn status(&self) -> Option<u16> {
        let line = self.head[..].split(|&b| b == b'\n').next()?;
        let code = line.split(|&b| b == b' ').nth(1)?;
        std::str::from_utf8(code).ok()?.parse().ok()
    }

    /// The value of header `name` in the response head, once
    /// [`read`](Self::read) reported [`Progress::Open`].
    pub(crate) fn header(&self, name: &str) -> Option<&[u8]> {
        let head = self.head.strip_suffix(b"\r\n\r\n")?;
        head.split(|&b| b == b'\n').skip(1).find_map(|line| {
            let line = line.strip_suffix(b"\r").unwrap_or(line);
            let colon = line.iter().position(|&b| b == b':')?;
            let (key, value) = (&line[..colon], &line[colon + 1..]);
            key.eq_ignore_ascii_case(name.as_bytes())
                .then(|| value.trim_ascii())
        })
    }

    /// Takes bytes read from the proxy.
    pub(crate) fn read(&mut self, bytes: &[u8]) -> Progress {
        let start = self.head.len().saturating_sub(3);
        self.head.extend_from_slice(bytes);
        let Some(end) = self.head[start..]
            .windows(4)
            .position(|w| w == b"\r\n\r\n")
            .map(|i| start + i + 4)
        else {
            if self.head.len() > MAX_HEAD {
                return Progress::Failed("the proxy's response head is too long".into());
            }
            return Progress::More;
        };
        let rest = self.head.split_off(end).freeze();
        let head = String::from_utf8_lossy(&self.head);
        let status_line = head.lines().next().unwrap_or_default();
        let mut parts = status_line.splitn(3, ' ');
        let (version, code, reason) = (parts.next(), parts.next(), parts.next());
        if !version.is_some_and(|v| v.starts_with("HTTP/1.")) {
            return Progress::Failed(format!("the proxy didn't answer HTTP: {status_line:?}"));
        }
        match code.and_then(|c| c.parse::<u16>().ok()) {
            Some(200..=299) => Progress::Open { rest },
            Some(code) => Progress::Failed(format!(
                "the proxy refused the tunnel: {code} {}",
                reason.unwrap_or_default()
            )),
            None => Progress::Failed(format!("bad status line from the proxy: {status_line:?}")),
        }
    }
}

/// Opens a tunnel to `host:port` through `proxy` on `io`, a connection to
/// it. Gives back what the server sent right after the proxy's answer.
pub(crate) async fn tunnel<I>(
    io: &mut I,
    proxy: &Proxy,
    host: &str,
    port: u16,
) -> Result<Bytes, String>
where
    I: AsyncRead + AsyncWrite + Unpin,
{
    let request = Handshake::request(proxy, host, port);
    exchange(io, request).await.map(|(rest, _)| rest)
}

/// Sends a CONNECT `request` on `io` and reads the response up to the end
/// of its head. Gives back what came after the head, and the handshake,
/// whose [`header`](Handshake::header)s can then be read.
pub(crate) async fn exchange<I>(io: &mut I, request: Bytes) -> Result<(Bytes, Handshake), String>
where
    I: AsyncRead + AsyncWrite + Unpin,
{
    let mut written = 0;
    poll_fn(|cx| {
        while written < request.len() {
            match Pin::new(&mut *io).poll_write(cx, &request[written..]) {
                Poll::Ready(Ok(0)) => return Poll::Ready(Err(io::ErrorKind::WriteZero.into())),
                Poll::Ready(Ok(n)) => written += n,
                Poll::Ready(Err(e)) => return Poll::Ready(Err(e)),
                Poll::Pending => return Poll::Pending,
            }
        }
        Pin::new(&mut *io).poll_flush(cx)
    })
    .await
    .map_err(|e| format!("sending CONNECT: {e}"))?;
    let mut handshake = Handshake::new();
    let mut buf = [0u8; 1024];
    loop {
        let n = poll_fn(|cx| {
            let mut read = ReadBuf::new(&mut buf);
            match Pin::new(&mut *io).poll_read(cx, &mut read) {
                Poll::Ready(Ok(())) => Poll::Ready(Ok(read.filled().len())),
                Poll::Ready(Err(e)) => Poll::Ready(Err(e)),
                Poll::Pending => Poll::Pending,
            }
        })
        .await
        .map_err(|e| format!("reading the proxy's answer: {e}"))?;
        if n == 0 {
            return Err("the proxy closed the connection before answering".into());
        }
        match handshake.read(&buf[..n]) {
            Progress::More => {}
            Progress::Open { rest } => return Ok((rest, handshake)),
            Progress::Failed(why) => return Err(why),
        }
    }
}

/// A connection with bytes already read from it put back in front.
pub(crate) struct Prefixed<I> {
    prefix: Bytes,
    io: I,
}

impl<I> Prefixed<I> {
    pub(crate) fn new(prefix: Bytes, io: I) -> Self {
        Prefixed { prefix, io }
    }
}

impl<I: AsyncRead + Unpin> AsyncRead for Prefixed<I> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        if !self.prefix.is_empty() {
            let n = self.prefix.len().min(buf.remaining());
            let head = self.prefix.split_to(n);
            buf.put_slice(&head);
            return Poll::Ready(Ok(()));
        }
        Pin::new(&mut self.io).poll_read(cx, buf)
    }
}

impl<I: AsyncWrite + Unpin> AsyncWrite for Prefixed<I> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.io).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        Pin::new(&mut self.io).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.io.is_write_vectored()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn parses_proxy_addresses() {
        let p = Proxy::new("http://proxy.internal:3128").unwrap();
        assert_eq!(
            (p.host(), p.port(), p.auth.clone()),
            ("proxy.internal", 3128, None)
        );
        let p = Proxy::new("proxy.internal").unwrap();
        assert_eq!((p.host(), p.port()), ("proxy.internal", 80));
        let p = Proxy::new("HTTP://u%40x:p%3Aw@10.0.0.1:8080/").unwrap();
        assert_eq!(p.host(), "10.0.0.1");
        assert_eq!(p.auth, Some(("u@x".into(), "p:w".into())));
        let p = Proxy::new("http://user@[::1]:9").unwrap();
        assert_eq!((p.host(), p.bare_host(), p.port()), ("[::1]", "::1", 9));
        assert_eq!(p.auth, Some(("user".into(), String::new())));
        assert!(Proxy::new("https://proxy:443").is_err());
        assert!(Proxy::new("socks5://proxy:1080").is_err());
        assert!(Proxy::new("http://").is_err());
        assert!(Proxy::new("http://host:port").is_err());
    }

    #[test]
    fn debug_hides_the_password() {
        let p = Proxy::new("http://me:hunter2@proxy:1").unwrap();
        let shown = format!("{p:?}");
        assert!(
            shown.contains("me") && !shown.contains("hunter2"),
            "{shown}"
        );
    }

    /// gRFC A86: xDS gives a proxy as an address.
    #[test]
    fn a_proxy_from_an_address() {
        let v4 = Proxy::from(SocketAddr::from(([10, 0, 0, 1], 3128)));
        assert_eq!((v4.host(), v4.port()), ("10.0.0.1", 3128));
        assert_eq!(v4, Proxy::new("10.0.0.1:3128").unwrap());
        let v6 = Proxy::from("[::1]:8080".parse::<SocketAddr>().unwrap());
        assert_eq!(
            (v6.host(), v6.bare_host(), v6.port()),
            ("[::1]", "::1", 8080)
        );
        // Keys tell proxies apart, credentials included.
        let authed = v4.clone().basic_auth("u", "p");
        assert_eq!(v4.key(), "10.0.0.1:3128");
        assert_ne!(authed.key(), v4.key());
        assert_ne!(authed.key(), v4.clone().basic_auth("u", "q").key());
    }

    fn env(vars: &[(&str, &str)]) -> impl Fn(&str) -> Option<String> {
        let vars: HashMap<String, String> = vars
            .iter()
            .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
            .collect();
        move |name| vars.get(name).cloned()
    }

    fn chosen(vars: &[(&str, &str)], host: &str, port: u16) -> Option<String> {
        from_env(env(vars), host, port)
            .unwrap()
            .map(|p| format!("{}:{}", p.host(), p.port()))
    }

    #[test]
    fn environment_order() {
        assert_eq!(chosen(&[], "a", 1), None);
        let all = [
            ("grpc_proxy", "g:1"),
            ("https_proxy", "s:2"),
            ("http_proxy", "h:3"),
        ];
        assert_eq!(chosen(&all, "a", 1).as_deref(), Some("g:1"));
        assert_eq!(chosen(&all[1..], "a", 1).as_deref(), Some("s:2"));
        assert_eq!(chosen(&all[2..], "a", 1).as_deref(), Some("h:3"));
        // Upper case works too; the lower-case name wins.
        assert_eq!(
            chosen(&[("HTTPS_PROXY", "S:2")], "a", 1).as_deref(),
            Some("S:2")
        );
        assert_eq!(
            chosen(&[("grpc_proxy", "g:1"), ("GRPC_PROXY", "G:1")], "a", 1).as_deref(),
            Some("g:1")
        );
        // Empty is unset.
        assert_eq!(
            chosen(&[("grpc_proxy", " "), ("http_proxy", "h:3")], "a", 1).as_deref(),
            Some("h:3")
        );
        assert!(from_env(env(&[("grpc_proxy", "ftp://x")]), "a", 1).is_err());
    }

    #[test]
    fn no_proxy_excludes() {
        let via = |no: &str, host: &str, port: u16| {
            chosen(&[("grpc_proxy", "p:1"), ("no_proxy", no)], host, port).is_some()
        };
        assert!(!via("*", "anything", 1));
        assert!(!via("example.com", "example.com", 1));
        assert!(!via("example.com", "api.EXAMPLE.com", 1));
        assert!(!via(".example.com", "api.example.com", 1));
        assert!(!via("*.example.com", "api.example.com", 1));
        assert!(via("example.com", "notexample.com", 1));
        assert!(via("api.example.com", "example.com", 1));
        assert!(!via("other, 10.0.0.5", "10.0.0.5", 1));
        assert!(via("10.0.0.5", "10.0.0.6", 1));
        assert!(!via("10.0.0.0/8", "10.200.1.1", 1));
        assert!(via("10.0.0.0/8", "11.0.0.1", 1));
        assert!(!via("fd00::/8", "[fd12::1]", 1));
        assert!(!via("::1", "[::1]", 1));
        assert!(!via("[::1]:50051", "[::1]", 50051));
        assert!(via("[::1]:50051", "[::1]", 50052));
        assert!(!via("localhost:50051", "localhost", 50051));
        assert!(via("localhost:50051", "localhost", 1));
        // no_grpc_proxy is read first.
        let both = [
            ("grpc_proxy", "p:1"),
            ("no_grpc_proxy", "a"),
            ("no_proxy", "b"),
        ];
        assert_eq!(chosen(&both, "a", 1), None);
        assert!(chosen(&both, "b", 1).is_some());
    }

    #[test]
    fn connect_request() {
        let p = Proxy::new("p:1").unwrap();
        let request = Handshake::request(&p, "api.example.com", 443);
        let text = std::str::from_utf8(&request).unwrap();
        assert!(
            text.starts_with(
                "CONNECT api.example.com:443 HTTP/1.1\r\nHost: api.example.com:443\r\n"
            )
        );
        assert!(text.ends_with("\r\n\r\n"));
        assert!(!text.contains("Proxy-Authorization"));
        let p = p.basic_auth("Aladdin", "open sesame");
        let request = Handshake::request(&p, "[::1]", 8080);
        let text = std::str::from_utf8(&request).unwrap();
        assert!(text.starts_with("CONNECT [::1]:8080 HTTP/1.1\r\n"));
        assert!(text.contains("Proxy-Authorization: Basic QWxhZGRpbjpvcGVuIHNlc2FtZQ==\r\n"));
    }

    #[test]
    fn response_in_pieces_with_bytes_after() {
        let mut h = Handshake::new();
        assert_eq!(h.read(b"HTTP/1.1 200 Connection est"), Progress::More);
        assert_eq!(h.read(b"ablished\r\nVia: x\r"), Progress::More);
        assert_eq!(h.read(b"\n"), Progress::More);
        assert_eq!(
            h.read(b"\r\nPRI * HTTP/2"),
            Progress::Open {
                rest: Bytes::from_static(b"PRI * HTTP/2")
            }
        );
        let mut h = Handshake::new();
        assert_eq!(
            h.read(b"HTTP/1.0 200 OK\r\n\r\n"),
            Progress::Open { rest: Bytes::new() }
        );
    }

    #[test]
    fn prefixed_reads_the_put_back_bytes_first() {
        let inner: &[u8] = b" world";
        let mut io = Prefixed::new(Bytes::from_static(b"hello"), inner);
        let mut cx = Context::from_waker(std::task::Waker::noop());
        let mut out = Vec::new();
        let mut buf = [0u8; 3];
        loop {
            let mut read = ReadBuf::new(&mut buf);
            match Pin::new(&mut io).poll_read(&mut cx, &mut read) {
                Poll::Ready(Ok(())) if read.filled().is_empty() => break,
                Poll::Ready(Ok(())) => out.extend_from_slice(read.filled()),
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(out, b"hello world");
    }

    #[test]
    fn refusals() {
        let fail = |bytes: &[u8]| match Handshake::new().read(bytes) {
            Progress::Failed(why) => why,
            other => panic!("{other:?}"),
        };
        assert_eq!(
            fail(b"HTTP/1.1 407 Proxy Authentication Required\r\n\r\n"),
            "the proxy refused the tunnel: 407 Proxy Authentication Required"
        );
        assert!(fail(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n").contains("502"));
        assert!(fail(b"SSH-2.0-OpenSSH\r\n\r\n").contains("didn't answer HTTP"));
        assert!(fail(b"HTTP/1.1 abc\r\n\r\n").contains("bad status line"));
        let mut h = Handshake::new();
        let big = vec![b'a'; MAX_HEAD + 1];
        assert!(matches!(h.read(&big), Progress::Failed(_)));
    }

    #[test]
    fn steering_request_and_the_served_core() {
        assert_eq!(
            Handshake::steer_request(CoreId::new(3), 50051),
            &b"CONNECT core-3:50051 HTTP/1.1\r\nHost: core-3:50051\r\n\r\n"[..]
        );
        let mut h = Handshake::new();
        assert_eq!(
            h.read(b"HTTP/1.1 200 OK\r\nx-core-id:  2 \r\n"),
            Progress::More
        );
        let rest = Bytes::from_static(b"\x00\x00");
        assert_eq!(h.read(b"Other: 1\r\n\r\n\x00\x00"), Progress::Open { rest });
        assert_eq!(h.status(), Some(200));
        assert_eq!(h.header("X-Core-Id"), Some(&b"2"[..]));
        assert_eq!(h.header("other"), Some(&b"1"[..]));
        assert_eq!(h.header("missing"), None);
    }

    /// Why `address` is refused.
    fn refused(address: &str) -> &'static str {
        match Proxy::new(address) {
            Err(ProxyError::Invalid { why, .. }) => why,
            Ok(proxy) => panic!("{address}: accepted as {proxy:?}"),
        }
    }

    #[test]
    fn refuses_bad_proxy_addresses() {
        let cases = [
            ("http://%ff:pw@proxy:1", "the user or password is not UTF-8"),
            (
                "http://user:%fe@proxy:1",
                "the user or password is not UTF-8",
            ),
            ("http://[::1:3128", "bad IPv6 address"),
            ("http://[not-v6]:3128", "bad IPv6 address"),
            ("http://pro xy:3128", "bad host"),
            ("http://:3128", "bad host"),
        ];
        for (address, want) in cases {
            assert_eq!(refused(address), want, "{address}");
        }
    }

    #[test]
    fn exclusions_that_cant_match() {
        // A range whose prefix isn't a number, or whose family isn't the
        // host's.
        assert!(!excluded("10.0.0.0/eight", "10.0.0.1", 80));
        assert!(!excluded("::/0", "10.0.0.1", 80));
        // An unclosed bracket, or a port that isn't a number: the entry as
        // a whole, which names no host.
        assert!(!excluded("[::1", "::1", 80));
        assert!(!excluded("example.com:http", "example.com", 80));
    }

    /// A connection that fails as its mode says.
    enum Broken {
        /// Writes take nothing.
        WritesNothing,
        /// Writes fail.
        WriteFails,
        /// Reads fail.
        ReadFails,
        /// Reads end at once.
        Closes,
    }

    impl AsyncWrite for Broken {
        fn poll_write(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            Poll::Ready(match *self {
                Broken::WritesNothing => Ok(0),
                Broken::WriteFails => Err(io::ErrorKind::BrokenPipe.into()),
                _ => Ok(buf.len()),
            })
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    impl AsyncRead for Broken {
        fn poll_read(
            self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            _buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Poll::Ready(match *self {
                Broken::ReadFails => Err(io::ErrorKind::ConnectionReset.into()),
                _ => Ok(()),
            })
        }
    }

    #[test]
    fn a_broken_connection_fails_the_tunnel() {
        crate::rt::test(|| async {
            let proxy = Proxy::new("proxy:1").unwrap();
            let cases = [
                (Broken::WritesNothing, "sending CONNECT: "),
                (Broken::WriteFails, "sending CONNECT: "),
                (Broken::ReadFails, "reading the proxy's answer: "),
                (
                    Broken::Closes,
                    "the proxy closed the connection before answering",
                ),
            ];
            for (mut io, want) in cases {
                let why = tunnel(&mut io, &proxy, "server", 443).await.unwrap_err();
                assert!(why.starts_with(want), "{want}: {why}");
            }
        });
    }

    #[test]
    fn a_prefixed_connection_writes_as_its_connection() {
        let prefixed = Prefixed::new(Bytes::new(), Broken::Closes);
        assert!(!prefixed.is_write_vectored());
    }

    /// Takes nothing on its first write (asking to be polled again), then
    /// answers the CONNECT.
    struct Slow {
        waited: bool,
        answer: &'static [u8],
    }

    impl AsyncWrite for Slow {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            if !std::mem::replace(&mut self.waited, true) {
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            Poll::Ready(Ok(buf.len()))
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }
    }

    impl AsyncRead for Slow {
        fn poll_read(
            mut self: Pin<&mut Self>,
            _cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            let answer = std::mem::take(&mut self.answer);
            buf.put_slice(answer);
            Poll::Ready(Ok(()))
        }
    }

    #[test]
    fn a_connection_not_ready_to_write_is_waited_for() {
        crate::rt::test(|| async {
            let proxy = Proxy::new("proxy:1").unwrap();
            let mut io = Slow {
                waited: false,
                answer: b"HTTP/1.1 200 OK\r\n\r\nrest",
            };
            let rest = tunnel(&mut io, &proxy, "server", 443).await.unwrap();
            assert_eq!(rest, Bytes::from_static(b"rest"));
        });
    }
}
