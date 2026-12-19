//! Dialing: from an endpoint (and maybe a resolved address) to a
//! connection calls can be opened on.

use std::net::SocketAddr;
use std::rc::Rc;

use tokio::io::{AsyncRead, AsyncWrite};

use super::endpoint::{Endpoint, Target};
use super::http2::Http2;
use super::transport::ClientTransport;
use crate::{Status, rt};

fn unavailable(message: String) -> Status {
    Status::unavailable(format!("connection error: desc = \"transport: {message}\""))
}

/// Dials `endpoint`, at `address` when a resolver found one, and starts
/// HTTP/2 (or HTTP/3, when the endpoint asks for it) on the connection.
pub(crate) async fn dial(
    endpoint: &Endpoint,
    address: Option<SocketAddr>,
) -> Result<Rc<dyn ClientTransport>, Status> {
    #[cfg(all(feature = "http3", not(grpc_compio_sim)))]
    if endpoint.is_http3() {
        return super::http3::connect(endpoint, address).await;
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
                match rt::TcpStream::connect(address).await {
                    Ok(connected) => {
                        stream = Some((connected, address));
                        break;
                    }
                    Err(e) => last = format!("dial tcp {address}: {e}"),
                }
            }
            let (stream, remote) = stream.ok_or_else(|| unavailable(last))?;
            secure(stream, endpoint, Some(remote)).await?
        }
        #[cfg(unix)]
        Target::Unix(path) => {
            let stream = rt::UnixStream::connect(path)
                .await
                .map_err(|e| unavailable(format!("dial unix:{}: {e}", path.display())))?;
            secure(stream, endpoint, None).await?
        }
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
        let io = tls
            .connect(io)
            .await
            .map_err(|e| unavailable(format!("authentication handshake failed: {e}")))?;
        return Ok(Http2::handshake(io, endpoint, remote).await?);
    }
    if endpoint.is_tls() {
        return Err(unavailable(format!(
            "{}: an https endpoint needs a TLS config (Endpoint::tls_config)",
            endpoint.uri()
        )));
    }
    Ok(Http2::handshake(io, endpoint, remote).await?)
}
