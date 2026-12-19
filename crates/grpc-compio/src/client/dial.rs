//! Dialing: from an endpoint (and maybe a resolved address) to a
//! connection calls can be opened on.

use std::net::SocketAddr;
use std::rc::Rc;

use tokio::io::{AsyncRead, AsyncWrite};
use tracing::field::{Empty, display};
use tracing::{Instrument, Span};

use super::connector::{ConnectorSource, DialTarget};
use super::endpoint::{Endpoint, Target};
use super::http2::Http2;
use super::proxy::{self, Proxy};
use super::transport::{ClientTransport, Peer};
use crate::channelz::Security;
use crate::{Status, rt};

fn unavailable(message: String) -> Status {
    Status::unavailable(format!("connection error: desc = \"transport: {message}\""))
}

/// A new connection, and what channelz reports about it.
pub(crate) struct Dialed {
    pub(crate) transport: Rc<dyn ClientTransport>,
    pub(crate) local: Option<SocketAddr>,
    pub(crate) remote: Option<SocketAddr>,
    pub(crate) security: Option<Security>,
}

impl Dialed {
    fn new(
        (transport, security): (Rc<dyn ClientTransport>, Option<Security>),
        local: Option<SocketAddr>,
        remote: Option<SocketAddr>,
    ) -> Self {
        Dialed {
            transport,
            local,
            remote,
            security,
        }
    }
}

/// Dials `endpoint`, at the first of `addresses` that answers when a
/// resolver found some, and starts HTTP/2 (or HTTP/3, when the endpoint asks for it) on the connection,
/// in a connection span of its own.
pub(crate) async fn dial(endpoint: &Endpoint, addresses: &[SocketAddr]) -> Result<Dialed, Status> {
    let span = tracing::debug_span!(
        "grpc.client.connection",
        target = %endpoint.uri(),
        peer = Empty,
    );
    let dialed = dial_in(endpoint, addresses, &span)
        .instrument(span.clone())
        .await;
    if let Err(status) = &dialed {
        tracing::debug!(parent: &span, reason = %status, "connect failed");
    }
    dialed
}

async fn dial_in(
    endpoint: &Endpoint,
    addresses: &[SocketAddr],
    span: &Span,
) -> Result<Dialed, Status> {
    if let Target::Custom(source) = endpoint.target() {
        return through_connector(endpoint, source, addresses).await;
    }
    #[cfg(feature = "http3")]
    if endpoint.is_http3() {
        #[cfg(not(grpc_compio_sim))]
        {
            let address = addresses.first().copied();
            let transport = super::http3::connect(endpoint, address, None).await?;
            return Ok(Dialed::new((transport, None), None, address));
        }
        // The simulator has no QUIC.
        #[cfg(grpc_compio_sim)]
        return Err(unavailable(format!(
            "dial {}: HTTP/3 is not available under the simulator",
            endpoint.uri()
        )));
    }
    #[cfg(all(feature = "http3", not(grpc_compio_sim)))]
    if let Some(transport) = try_http3(endpoint, addresses.first().copied()).await {
        return Ok(Dialed::new(
            (transport, None),
            None,
            addresses.first().copied(),
        ));
    }
    let uri = endpoint.uri();
    let dialed = match endpoint.target() {
        Target::Tcp => {
            let (host, port) = proxy::authority_of(uri, endpoint.is_tls());
            let bare = host.trim_start_matches('[').trim_end_matches(']');
            if let Some(proxy) = endpoint.proxy_setting().for_target(bare, port) {
                let first = addresses.first().copied();
                return through_proxy(endpoint, &proxy, first, host, port, span).await;
            }
            let addresses = match addresses {
                [] => endpoint
                    .resolve()
                    .await
                    .map_err(|e| unavailable(format!("resolve {uri}: {e}")))?,
                listed => listed.to_vec(),
            };
            let mut last = format!("dial {uri}: no addresses");
            let mut stream = None;
            for address in addresses {
                if endpoint.is_local_only() && !address.ip().is_loopback() {
                    last = format!("local credentials: {address} is not a loopback address");
                    continue;
                }
                tracing::debug!(%address, "connecting");
                match rt::TcpStream::connect_with(address, endpoint.tcp_options()).await {
                    Ok(connected) => {
                        span.record("peer", display(address));
                        stream = Some((connected, address));
                        break;
                    }
                    Err(e) => {
                        tracing::debug!(%address, error = %e, "connect attempt failed");
                        last = format!("dial tcp {address}: {e}");
                    }
                }
            }
            let (stream, remote) = stream.ok_or_else(|| unavailable(last))?;
            tracing::debug!("connected");
            let local = stream.local_addr();
            Dialed::new(
                secure(stream, endpoint, Some(remote)).await?,
                Some(local),
                Some(remote),
            )
        }
        #[cfg(unix)]
        Target::Unix(path) => {
            let stream = rt::UnixStream::connect(path)
                .await
                .map_err(|e| unavailable(format!("dial unix:{}: {e}", path.display())))?;
            Dialed::new(secure(stream, endpoint, None).await?, None, None)
        }
        #[cfg(feature = "server")]
        Target::InProcess(id) => {
            let stream = crate::transport::in_process::connect(*id)
                .map_err(|e| unavailable(format!("dial in-process listener {id}: {e}")))?;
            Dialed::new(secure(stream, endpoint, None).await?, None, None)
        }
        #[cfg(feature = "tls")]
        Target::Unusable(reason) => return Err(unavailable(format!("cannot dial: {reason}"))),
        Target::Custom(_) => unreachable!("connectors dial above"),
    };
    Ok(dialed)
}

/// Dials `endpoint` with the application's connector, and starts TLS and
/// HTTP/2 on the stream it opens.
async fn through_connector(
    endpoint: &Endpoint,
    source: &ConnectorSource,
    addresses: &[SocketAddr],
) -> Result<Dialed, Status> {
    let uri = endpoint.uri();
    #[cfg(feature = "http3")]
    if endpoint.is_http3() {
        return Err(unavailable(format!(
            "dial {uri}: HTTP/3 needs UDP and doesn't run over a connector"
        )));
    }
    let connector = source
        .get()
        .map_err(|e| unavailable(format!("dial {uri}: {e}")))?;
    let target = DialTarget::new(uri.clone(), addresses.to_vec(), endpoint.is_tls());
    tracing::debug!("connecting with the endpoint's connector");
    let io = connector
        .connect_boxed(target)
        .await
        .map_err(|e| unavailable(format!("dial {uri} with the connector: {e}")))?;
    tracing::debug!("connected");
    // The stream has no address grpc-compio knows; a resolved one is the
    // peer the connector was asked for.
    let remote = addresses.first().copied();
    Ok(Dialed::new(
        secure(io, endpoint, remote).await?,
        None,
        remote,
    ))
}

/// Dials `endpoint` through `proxy`: connects to the proxy, asks it for a
/// tunnel to the resolved `address` if there is one, else to `host:port`
/// (the proxy resolves the name), and starts TLS and HTTP/2 through it.
async fn through_proxy(
    endpoint: &Endpoint,
    proxy: &Proxy,
    address: Option<SocketAddr>,
    host: String,
    port: u16,
    span: &Span,
) -> Result<Dialed, Status> {
    let proxied = format!("proxy {}:{}", proxy.host(), proxy.port());
    let proxies = rt::lookup_host(proxy.bare_host(), proxy.port())
        .await
        .map_err(|e| unavailable(format!("resolve {proxied}: {e}")))?;
    let mut last = format!("dial {proxied}: no addresses");
    let mut stream = None;
    for at in proxies {
        tracing::debug!(proxy = %at, "connecting to the proxy");
        // The tunnel runs on this connection, so it gets the endpoint's
        // TCP options.
        match rt::TcpStream::connect_with(at, endpoint.tcp_options()).await {
            Ok(connected) => {
                stream = Some((connected, at));
                break;
            }
            Err(e) => last = format!("dial {proxied} at {at}: {e}"),
        }
    }
    let (mut stream, remote) = stream.ok_or_else(|| unavailable(last))?;
    let local = stream.local_addr();
    let (host, port) = match address {
        Some(address) => (address.ip().to_string(), address.port()),
        None => (host, port),
    };
    let host = match host.parse::<std::net::Ipv6Addr>() {
        Ok(v6) => format!("[{v6}]"),
        Err(_) => host,
    };
    let rest = proxy::tunnel(&mut stream, proxy, &host, port)
        .await
        .map_err(|why| unavailable(format!("{proxied} to {host}:{port}: {why}")))?;
    span.record("peer", display(format_args!("{host}:{port} via {proxied}")));
    tracing::debug!("tunnel open");
    // The connection is to the proxy: channelz reports its address.
    let secured = secure(proxy::Prefixed::new(rest, stream), endpoint, address).await?;
    Ok(Dialed::new(secured, Some(local), Some(remote)))
}

/// Starts HTTP/2 on `io` (connected to `remote`, when it has an address),
/// through TLS when the endpoint has it.
async fn secure<I>(
    io: I,
    endpoint: &Endpoint,
    remote: Option<SocketAddr>,
) -> Result<(Rc<dyn ClientTransport>, Option<Security>), Status>
where
    I: AsyncRead + AsyncWrite + Unpin + 'static,
{
    #[cfg(feature = "tls")]
    if let Some(tls) = endpoint.tls() {
        let (io, certs) = tls.connect(io).await.map_err(|e| {
            tracing::debug!(error = %e, "TLS handshake failed");
            unavailable(format!("authentication handshake failed: {e}"))
        })?;
        tracing::debug!("TLS handshake done");
        let security = io.security();
        let peer = Peer {
            addr: remote,
            certs,
        };
        return Ok((Http2::handshake(io, endpoint, peer).await?, Some(security)));
    }
    if endpoint.is_tls() {
        return Err(unavailable(format!(
            "{}: an https endpoint needs a TLS config (Endpoint::tls_config)",
            endpoint.uri()
        )));
    }
    // Without TLS, `addr` is the only field.
    #[allow(clippy::needless_update)]
    let peer = Peer {
        addr: remote,
        ..Peer::default()
    };
    Ok((Http2::handshake(io, endpoint, peer).await?, None))
}

/// The longest an HTTP/3 attempt may take before the dial falls back to h2;
/// it also gets at most half the connect timeout, so h2 still fits in it.
#[cfg(all(feature = "http3", not(grpc_compio_sim)))]
const HTTP3_ATTEMPT: std::time::Duration = std::time::Duration::from_secs(3);

/// HTTP/3 to a server that advertised it, unless a backoff holds it back:
/// `None` to dial h2 instead (nothing advertised, or QUIC failed, which
/// backs off the next attempt).
#[cfg(all(feature = "http3", not(grpc_compio_sim)))]
async fn try_http3(
    endpoint: &Endpoint,
    address: Option<SocketAddr>,
) -> Option<Rc<dyn ClientTransport>> {
    use super::alt_svc::with_cache;
    let key = endpoint.discovery_key()?;
    let port = with_cache(|cache| cache.http3_port(&key, rt::now()))?;
    let limit = (endpoint.connect_timeout_value() / 2).min(HTTP3_ATTEMPT);
    match rt::timeout(limit, super::http3::connect(endpoint, address, Some(port))).await {
        Ok(Ok(transport)) => {
            tracing::debug!(port, "connected over HTTP/3, as the server advertised");
            with_cache(|cache| cache.succeeded(&key));
            Some(transport)
        }
        failed => {
            let reason = match failed {
                Ok(Err(status)) => status.message().to_owned(),
                _ => format!("no QUIC handshake in {limit:?}"),
            };
            tracing::debug!(port, %reason, "HTTP/3 failed; staying on h2");
            with_cache(|cache| cache.failed(&key, rt::now()));
            None
        }
    }
}
