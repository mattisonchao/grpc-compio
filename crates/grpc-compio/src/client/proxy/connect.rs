use super::*;

/// The longest CONNECT response head accepted.
pub(super) const MAX_HEAD: usize = 16 * 1024;

/// port.
pub(crate) fn authority_of(uri: &Uri, tls: bool) -> (String, u16) {
    let host = uri.host().unwrap_or_default().to_owned();
    let port = uri.port_u16().unwrap_or(if tls { 443 } else { 80 });
    (host, port)
}

/// The CONNECT handshake: the request to send, then the response read
/// until its head ends.
pub(crate) struct Handshake {
    pub(super) head: BytesMut,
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
    pub(super) prefix: Bytes,
    pub(super) io: I,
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
