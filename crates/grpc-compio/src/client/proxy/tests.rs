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
        text.starts_with("CONNECT api.example.com:443 HTTP/1.1\r\nHost: api.example.com:443\r\n")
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
fn steering_request_and_the_served_slot() {
    assert_eq!(
        Handshake::steer_request(SlotId::new(3), 50051),
        &b"CONNECT slot-3:50051 HTTP/1.1\r\nHost: slot-3:50051\r\n\r\n"[..]
    );
    let mut h = Handshake::new();
    assert_eq!(
        h.read(b"HTTP/1.1 200 OK\r\nx-slot-id:  2 \r\n"),
        Progress::More
    );
    let rest = Bytes::from_static(b"\x00\x00");
    assert_eq!(h.read(b"Other: 1\r\n\r\n\x00\x00"), Progress::Open { rest });
    assert_eq!(h.status(), Some(200));
    assert_eq!(h.header("X-Slot-Id"), Some(&b"2"[..]));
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
