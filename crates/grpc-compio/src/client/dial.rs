//! Dialing: from an endpoint (and maybe a resolved address) to a
//! connection calls can be opened on.

use std::net::SocketAddr;
use std::rc::Rc;

use tokio::io::{AsyncRead, AsyncWrite};
use tracing::field::{Empty, display};
use tracing::{Instrument, Span};

use super::endpoint::{Endpoint, Target};
use super::http2::Http2;
use super::transport::{ClientTransport, Peer};
use crate::{Status, rt};

fn unavailable(message: String) -> Status {
    Status::unavailable(format!("connection error: desc = \"transport: {message}\""))
}

/// Dials `endpoint`, at `address` when a resolver found one, and starts
/// HTTP/2 (or HTTP/3, when the endpoint asks for it) on the connection,
/// in a connection span of its own.
pub(crate) async fn dial(
    endpoint: &Endpoint,
    address: Option<SocketAddr>,
) -> Result<Rc<dyn ClientTransport>, Status> {
    let span = tracing::debug_span!(
        "grpc.client.connection",
        target = %endpoint.uri(),
        peer = Empty,
    );
    let dialed = dial_in(endpoint, address, &span)
        .instrument(span.clone())
        .await;
    if let Err(status) = &dialed {
        tracing::debug!(parent: &span, reason = %status, "connect failed");
    }
    dialed
}

async fn dial_in(
    endpoint: &Endpoint,
    address: Option<SocketAddr>,
    span: &Span,
) -> Result<Rc<dyn ClientTransport>, Status> {
    #[cfg(feature = "http3")]
    if endpoint.is_http3() {
        #[cfg(not(grpc_compio_sim))]
        return super::http3::connect(endpoint, address, None).await;
        // The simulator has no QUIC.
        #[cfg(grpc_compio_sim)]
        return Err(unavailable(format!(
            "dial {}: HTTP/3 is not available under the simulator",
            endpoint.uri()
        )));
    }
    #[cfg(all(feature = "http3", not(grpc_compio_sim)))]
    if let Some(transport) = try_http3(endpoint, address).await {
        return Ok(transport);
    }
    let uri = endpoint.uri();
    let http2 = match endpoint.target() {
        Target::Tcp => {
            let addresses = match address {
                Some(address) => vec![address],
                None => endpoint
                    .resolve()
                    .await
                    .map_err(|e| unavailable(format!("resolve {uri}: {e}")))?,
            };
            let mut last = format!("dial {uri}: no addresses");
            let mut stream = None;
            for address in addresses {
                if endpoint.is_local_only() && !address.ip().is_loopback() {
                    last = format!("local credentials: {address} is not a loopback address");
                    continue;
                }
                tracing::debug!(%address, "connecting");
                match rt::TcpStream::connect(address).await {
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
            secure(stream, endpoint, Some(remote)).await?
        }
        #[cfg(unix)]
        Target::Unix(path) => {
            let stream = rt::UnixStream::connect(path)
                .await
                .map_err(|e| unavailable(format!("dial unix:{}: {e}", path.display())))?;
            secure(stream, endpoint, None).await?
        }
        #[cfg(feature = "server")]
        Target::InProcess(id) => {
            let stream = crate::transport::in_process::connect(*id)
                .map_err(|e| unavailable(format!("dial in-process listener {id}: {e}")))?;
            secure(stream, endpoint, None).await?
        }
    };
    Ok(http2)
}

/// Starts HTTP/2 on `io` (connected to `remote`, when it has an address),
/// through TLS when the endpoint has it.
async fn secure<I>(
    io: I,
    endpoint: &Endpoint,
    remote: Option<SocketAddr>,
) -> Result<Rc<dyn ClientTransport>, Status>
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
        let peer = Peer {
            addr: remote,
            certs,
        };
        return Ok(Http2::handshake(io, endpoint, peer).await?);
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
    Ok(Http2::handshake(io, endpoint, peer).await?)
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
