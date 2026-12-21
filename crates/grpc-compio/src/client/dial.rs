//! Dialing: from an endpoint (and maybe a resolved address) to a
//! connection calls can be opened on.

use std::cell::RefCell;
use std::future::{Future, poll_fn};
use std::net::SocketAddr;
use std::pin::{Pin, pin};
use std::rc::Rc;
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use tokio::io::{AsyncRead, AsyncWrite};
use tracing::field::{Empty, display};
use tracing::{Instrument, Span};

use super::connector::{ConnectorSource, DialTarget};
use super::endpoint::{Endpoint, Target};
use super::hints::parse_owner_core;
use super::http2::Http2;
use super::owner::happy_eyeballs::{Family, Next, Race, interleave_by};
use super::proxy::{self, Proxy};
use super::transport::{ClientTransport, Peer};
use crate::channelz::Security;
use crate::transport::BoxedIo;
#[cfg(feature = "tls")]
use crate::transport::tls::telemetry;
use crate::{Status, rt};

fn unavailable(message: String) -> Status {
    Status::unavailable(format!("connection error: desc = \"transport: {message}\""))
}

/// What a dial reports to its subchannel's metrics: the TLS handshakes it
/// made, each as its result and whether it was resumed (gRFC A118; several
/// when its Happy Eyeballs attempts race), and where its TCP connections
/// record theirs (gRFC A80).
#[derive(Debug, Default)]
pub(crate) struct Handshakes {
    handshakes: RefCell<Vec<(&'static str, &'static str)>>,
    /// A scope without `grpc.target`, for the TCP metrics.
    tcp: crate::metrics::MetricsScope,
}

impl Handshakes {
    /// A dial whose TCP connections record into `tcp`.
    pub(crate) fn new(tcp: crate::metrics::MetricsScope) -> Self {
        Handshakes {
            tcp,
            ..Self::default()
        }
    }

    #[cfg_attr(not(feature = "tls"), allow(dead_code))]
    fn push(&self, result: &'static str, resumed: &'static str) {
        self.handshakes.borrow_mut().push((result, resumed));
    }

    /// The handshakes since the last call.
    pub(crate) fn take(&self) -> Vec<(&'static str, &'static str)> {
        std::mem::take(&mut self.handshakes.borrow_mut())
    }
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

/// Dials `endpoint` at `addresses` when a resolver found some (else at what
/// its host resolves to), and starts HTTP/2 (or HTTP/3, when the endpoint
/// asks for it) on the connection, in a connection span of its own. Over
/// TCP the addresses race with Happy Eyeballs ([`race`]), their families
/// interleaved.
pub(crate) async fn dial(
    endpoint: &Endpoint,
    addresses: &[SocketAddr],
    log: &Handshakes,
) -> Result<Dialed, Status> {
    let span = tracing::debug_span!(
        "grpc.client.connection",
        target = %endpoint.uri(),
        peer = Empty,
    );
    let dialed = dial_in(endpoint, addresses, &span, log)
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
    log: &Handshakes,
) -> Result<Dialed, Status> {
    if let Target::Custom(source) = endpoint.target() {
        return through_connector(endpoint, source, addresses, log).await;
    }
    #[cfg(feature = "http3")]
    if endpoint.is_http3() && endpoint.handshaker().is_some() {
        return Err(unavailable(format!(
            "dial {}: HTTP/3 doesn't run over a handshaker",
            endpoint.uri()
        )));
    }
    #[cfg(feature = "http3")]
    if endpoint.is_http3() {
        {
            // Steered: the first Initial names the core. With no answer to
            // read, each dial tries the core again.
            let steer = endpoint.steering().map(|to| {
                to.redialed();
                to.core()
            });
            let transport = super::http3::connect(endpoint, addresses, None, steer).await?;
            let remote = transport.peer().addr;
            return Ok(Dialed::new((transport, None), None, remote));
        }
        // The simulator has no QUIC.
    }
    // A steered connection over TCP stays on TCP: an advertised HTTP/3
    // port isn't steered.
    #[cfg(feature = "http3")]
    if endpoint.steering().is_none()
        && let Some(transport) = try_http3(endpoint, addresses).await
    {
        let remote = transport.peer().addr;
        return Ok(Dialed::new((transport, None), None, remote));
    }
    let uri = endpoint.uri();
    let dialed = match endpoint.target() {
        Target::Tcp => {
            let (host, port) = proxy::authority_of(uri, endpoint.is_tls());
            let bare = host.trim_start_matches('[').trim_end_matches(']');
            if let Some(proxy) = endpoint.proxy_setting().for_target(bare, port) {
                let first = addresses.first().copied();
                return through_proxy(endpoint, &proxy, first, host, port, span, log).await;
            }
            let addresses = match addresses {
                [] => endpoint
                    .resolve()
                    .await
                    .map_err(|e| unavailable(format!("resolve {uri}: {e}")))?,
                listed => listed.to_vec(),
            };
            let mut last = unavailable(format!("dial {uri}: no addresses"));
            let mut usable = Vec::with_capacity(addresses.len());
            for address in addresses {
                if endpoint.is_local_only() && !address.ip().is_loopback() {
                    last = unavailable(format!(
                        "local credentials: {address} is not a loopback address"
                    ));
                    continue;
                }
                usable.push(address);
            }
            let addresses = interleave_by(usable, Family::of);
            let dialed = race(
                &addresses,
                endpoint.happy_eyeballs_delay_value(),
                |address| connect_tcp(endpoint, address, log),
            )
            .await
            .map_err(|failed| failed.unwrap_or(last))?;
            span.record("peer", display(dialed.remote.expect("TCP has a peer")));
            dialed
        }
        #[cfg(unix)]
        Target::Unix(path) => {
            let stream = rt::UnixStream::connect(path)
                .await
                .map_err(|e| unavailable(format!("dial unix:{}: {e}", path.display())))?;
            Dialed::new(secure(stream, endpoint, None, log).await?, None, None)
        }
        #[cfg(any(target_os = "linux", target_os = "android"))]
        Target::UnixAbstract(name) => {
            let stream = rt::UnixStream::connect_abstract(name).await.map_err(|e| {
                unavailable(format!(
                    "dial unix-abstract:{}: {e}",
                    String::from_utf8_lossy(name)
                ))
            })?;
            Dialed::new(secure(stream, endpoint, None, log).await?, None, None)
        }
        #[cfg(target_os = "linux")]
        Target::Vsock { cid, port } => {
            let stream = rt::UnixStream::connect_vsock(*cid, *port)
                .await
                .map_err(|e| unavailable(format!("dial vsock:{cid}:{port}: {e}")))?; // coverage: unreachable (os: a vsock connect fails (CI hosts have no vsock transport))
            Dialed::new(secure(stream, endpoint, None, log).await?, None, None) // coverage: platform (only on hosts with vsock loopback; CI runners have none, so the vsock test skips)
        }
        #[cfg(feature = "server")]
        Target::InProcess(id) => {
            let stream = crate::transport::in_process::connect(*id)
                .map_err(|e| unavailable(format!("dial in-process listener {id}: {e}")))?;
            Dialed::new(secure(stream, endpoint, None, log).await?, None, None)
        }
        #[cfg(feature = "tls")]
        Target::Unusable(reason) => return Err(unavailable(format!("cannot dial: {reason}"))),
        Target::Custom(_) => unreachable!("connectors dial above"), // coverage: unreachable (custom targets dial through their connector)
    };
    Ok(dialed)
}

/// Dials `endpoint` with the application's connector, and starts TLS and
/// HTTP/2 on the stream it opens.
async fn through_connector(
    endpoint: &Endpoint,
    source: &ConnectorSource,
    addresses: &[SocketAddr],
    log: &Handshakes,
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
        secure(io, endpoint, remote, log).await?,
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
    log: &Handshakes,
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
        match rt::TcpStream::connect_with(at, &endpoint.tcp_options()).await {
            Ok(connected) => {
                stream = Some((connected, at));
                break;
            }
            Err(e) => last = format!("dial {proxied} at {at}: {e}"),
        }
    }
    let (mut stream, remote) = stream.ok_or_else(|| unavailable(last))?;
    crate::transport::tcp_metrics::observe(&mut stream, &log.tcp);
    let local = stream.local_addr();
    let (host, port) = match address {
        Some(address) => (address.ip().to_string(), address.port()),
        None => (host, port),
    };
    let host = match host.parse::<std::net::Ipv6Addr>() {
        Ok(v6) => format!("[{v6}]"), // coverage: unreachable (untested: a proxy to an IPv6 literal (#185))
        Err(_) => host,
    };
    let rest = proxy::tunnel(&mut stream, proxy, &host, port)
        .await
        .map_err(|why| unavailable(format!("{proxied} to {host}:{port}: {why}")))?;
    span.record("peer", display(format_args!("{host}:{port} via {proxied}")));
    tracing::debug!("tunnel open");
    // The connection is to the proxy: channelz reports its address.
    let tunnel = proxy::Prefixed::new(rest, stream);
    let secured = match endpoint.steering() {
        // Steering runs inside the tunnel, to the port it goes to.
        // coverage: unreachable (untested: steering through a proxy (#185))
        Some(_) => {
            let mut tunnel = tunnel;
            let rest = steer(&mut tunnel, endpoint, port).await?;
            secure(proxy::Prefixed::new(rest, tunnel), endpoint, address, log).await?
        }
        None => secure(tunnel, endpoint, address, log).await?,
    };
    Ok(Dialed::new(secured, Some(local), Some(remote)))
}

/// Steers `io`, a new connection to the server through `port`, to the core
/// `endpoint` steers to: sends `CONNECT core-K` and reads the reply up to
/// the end of its head, then records the core the reply names
/// (`X-Core-Id`). Gives back what the server sent after the head. Anything
/// but a 2xx fails the dial, which backs the connection off.
async fn steer<I>(io: &mut I, endpoint: &Endpoint, port: u16) -> Result<Bytes, Status>
where
    I: AsyncRead + AsyncWrite + Unpin,
{
    let Some(to) = endpoint.steering() else {
        return Ok(Bytes::new()); // coverage: unreachable (callers steer only when the endpoint steers)
    };
    let core = to.core();
    let request = proxy::Handshake::steer_request(core, port);
    let (rest, answer) = proxy::exchange(io, request)
        .await
        .map_err(|why| unavailable(format!("steering to core {core}: {why}")))?;
    // The wire spec: anything but `200` is a failed connection.
    if answer.status() != Some(200) {
        // coverage: unreachable (untested: a steering reply with a 2xx other than 200 (#185))
        return Err(unavailable(format!(
            "steering to core {core}: the server answered {:?}, not 200",
            answer.status()
        )));
    }
    let served = answer.header("x-core-id").and_then(parse_owner_core);
    to.served_by(served);
    match served {
        Some(served) if served == core => tracing::debug!(%core, "steered"),
        // coverage: unreachable (tracing arg: evaluated only when a subscriber takes the level)
        _ => tracing::debug!(
            %core,
            served = served.map(display),
            "steered connection served by another core"
        ),
    }
    Ok(rest)
}

/// Starts HTTP/2 on `io` (connected to `remote`, when it has an address),
/// through TLS or the handshaker when the endpoint has one.
async fn secure<I>(
    io: I,
    endpoint: &Endpoint,
    remote: Option<SocketAddr>,
    log: &Handshakes,
) -> Result<(Rc<dyn ClientTransport>, Option<Security>), Status>
where
    I: AsyncRead + AsyncWrite + Unpin + 'static,
{
    if let Some(handshaker) = endpoint.handshaker() {
        let target = DialTarget::new(endpoint.uri().clone(), remote.into_iter().collect(), false);
        let (io, _) = handshaker
            .get()
            .handshake_boxed(BoxedIo::new(io), &target)
            .await
            .map_err(|e| {
                tracing::debug!(error = %e, "handshake failed");
                unavailable(format!("authentication handshake failed: {e}"))
            })?
            .into_parts();
        tracing::debug!("handshake done");
        // A handshaker leaves `addr` the only field, as plaintext does.
        #[allow(clippy::needless_update)]
        let peer = Peer {
            addr: remote,
            ..Peer::default()
        };
        return Ok((Http2::handshake(io, endpoint, peer).await?, None));
    }
    #[cfg(feature = "tls")]
    if let Some(tls) = endpoint.tls() {
        let handshake = tls.connect(io);
        let connected = match endpoint.get_tls_handshake_timeout() {
            Some(limit) => rt::timeout(limit, handshake).await.unwrap_or_else(|_| {
                Err(std::io::Error::new(
                    std::io::ErrorKind::TimedOut,
                    format!("the TLS handshake took longer than {limit:?}"),
                ))
            }),
            None => handshake.await,
        };
        let (io, certs) = connected.map_err(|e| {
            tracing::debug!(error = %e, "TLS handshake failed");
            log.push(telemetry::result_of(&e), telemetry::resumption(None));
            unavailable(format!("authentication handshake failed: {e}"))
        })?;
        tracing::debug!("TLS handshake done");
        log.push(telemetry::SUCCESS, io.resumption());
        let security = io.security();
        let peer = Peer {
            addr: remote,
            certs,
        };
        return Ok((Http2::handshake(io, endpoint, peer).await?, Some(security)));
    }
    #[cfg(not(feature = "tls"))]
    let _ = log;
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
#[cfg(feature = "http3")]
const HTTP3_ATTEMPT: std::time::Duration = std::time::Duration::from_secs(3);

/// HTTP/3 to a server that advertised it, unless a backoff holds it back:
/// `None` to dial h2 instead (nothing advertised, or QUIC failed, which
/// backs off the next attempt).
#[cfg(feature = "http3")]
async fn try_http3(
    endpoint: &Endpoint,
    addresses: &[SocketAddr],
) -> Option<Rc<dyn ClientTransport>> {
    use super::alt_svc::with_cache;
    let key = endpoint.discovery_key()?;
    let port = with_cache(|cache| cache.http3_port(&key, rt::now()))?;
    let limit = (endpoint.connect_timeout_value() / 2).min(HTTP3_ATTEMPT);
    match rt::timeout(
        limit,
        super::http3::connect(endpoint, addresses, Some(port), None),
    )
    .await
    {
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

/// Connects to `address` over TCP and starts TLS and HTTP/2 on it: one
/// attempt of a [`race`].
async fn connect_tcp(
    endpoint: &Endpoint,
    address: SocketAddr,
    log: &Handshakes,
) -> Result<Dialed, Status> {
    let mut stream = rt::TcpStream::connect_with(address, &endpoint.tcp_options())
        .await
        .map_err(|e| unavailable(format!("dial tcp {address}: {e}")))?;
    crate::transport::tcp_metrics::observe(&mut stream, &log.tcp);
    tracing::debug!(%address, "connected");
    let local = stream.local_addr();
    let secured = match endpoint.steering() {
        Some(_) => {
            let rest = steer(&mut stream, endpoint, address.port()).await?;
            let stream = proxy::Prefixed::new(rest, stream);
            secure(stream, endpoint, Some(address), log).await?
        }
        None => secure(stream, endpoint, Some(address), log).await?,
    };
    Ok(Dialed::new(secured, Some(local), Some(address)))
}

/// Dials `addresses` with Happy Eyeballs (gRFC A61, RFC 8305): an attempt
/// (`attempt`, which ends once the connection is ready for calls) on the
/// first address, another on the next address each time `delay` passes
/// with no attempt done or the latest one fails, and the first that
/// succeeds wins; the others are dropped, which gives them up. Fails with
/// the last failure, or `None` when there are no addresses.
pub(super) async fn race<T, F, Fut>(
    addresses: &[SocketAddr],
    delay: Duration,
    attempt: F,
) -> Result<T, Option<Status>>
where
    F: Fn(SocketAddr) -> Fut,
    Fut: Future<Output = Result<T, Status>>,
{
    let mut race = Race::new(addresses.len(), delay);
    // The attempts running, by address index: a few at most.
    let mut running: Vec<(usize, Pin<Box<Fut>>)> = Vec::new();
    let mut last = None;
    let mut next = race.start(rt::now());
    loop {
        match next {
            Next::Attempt(index) => {
                let address = addresses[index];
                tracing::debug!(%address, "connecting");
                running.push((index, Box::pin(attempt(address))));
            }
            Next::AllFailed => return Err(last),
            Next::Wait => {} // coverage: unreachable (untested: a Happy Eyeballs race whose first attempt outlasts the delay (#185))
        }
        let timer = race.poll_timeout();
        if running.is_empty() && timer.is_none() {
            // Not reached: a race waits only on an attempt or its timer.
            return Err(last); // coverage: unreachable (the loop returns from inside for every non-empty address list; an empty list is rejected earlier)
        }
        let mut sleep = pin!(async {
            match timer {
                Some(at) => rt::sleep_until(at).await,
                None => std::future::pending().await,
            }
        });
        let ended = poll_fn(|cx| {
            let done = running
                .iter_mut()
                .enumerate()
                .find_map(|(k, (_, dialing))| match dialing.as_mut().poll(cx) {
                    Poll::Ready(result) => Some((k, result)),
                    Poll::Pending => None,
                });
            if let Some((k, result)) = done {
                let (index, _) = running.swap_remove(k);
                return Poll::Ready(Some((index, result)));
            }
            sleep.as_mut().poll(cx).map(|()| None)
        })
        .await;
        next = match ended {
            Some((_, Ok(dialed))) => return Ok(dialed),
            Some((index, Err(status))) => {
                tracing::debug!(address = %addresses[index], reason = %status, "connect attempt failed");
                last = Some(status);
                race.failed(index, rt::now())
            }
            None => race.tick(rt::now()),
        };
    }
}
