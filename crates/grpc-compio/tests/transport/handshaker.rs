//! Transport security handshakes other than TLS: a client and a server
//! handshaker secure each connection before HTTP/2, handlers see what the
//! handshake learned, call credentials go by the handshaker's security level,
//! and failed, slow or misconfigured handshakes fail as TLS ones do.
//!
//! The handshaker here is a toy: the client names itself on one line, the
//! server answers with a key byte, and every byte after that is XORed with the
//! key, so HTTP/2 only works through the stream the handshake returns.

use crate::common;

use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::task::{Context, Poll};
use std::time::Duration;

use common::start;
use grpc_compio::client::{Channel, DialTarget, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::credentials::SecurityLevel;
use grpc_compio::credentials::{AuthInfo, AuthType, BearerToken, ChannelCredentials};
use grpc_compio::rt;
use grpc_compio::server::{Admission, IncomingConnection, Server};
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::{AsyncRead, AsyncWrite, BoxedIo, ClientHandshaker, ReadBuf};
use grpc_compio::transport::{Handshaken, ServerHandshaker};
use grpc_compio::{Code, Request, Response, Status};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

// --- The toy handshake ------------------------------------------------------

/// A stream whose bytes are XORed with `key` both ways.
struct Xor<S> {
    io: S,
    key: u8,
    /// Encoded bytes not written yet, from a write the stream took part of.
    pending: Vec<u8>,
}

impl<S: AsyncRead + Unpin> AsyncRead for Xor<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let before = buf.filled().len();
        let key = self.key;
        std::task::ready!(Pin::new(&mut self.io).poll_read(cx, buf))?;
        for byte in &mut buf.filled_mut()[before..] {
            *byte ^= key;
        }
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncWrite + Unpin> Xor<S> {
    fn poll_pending(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while !self.pending.is_empty() {
            let n = std::task::ready!(Pin::new(&mut self.io).poll_write(cx, &self.pending))?;
            if n == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            self.pending.drain(..n);
        }
        Poll::Ready(Ok(()))
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for Xor<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        data: &[u8],
    ) -> Poll<io::Result<usize>> {
        std::task::ready!(self.poll_pending(cx))?;
        let key = self.key;
        self.pending.extend(data.iter().map(|b| b ^ key));
        // Taken whole: what isn't written yet goes out on the next call.
        let _ = self.poll_pending(cx)?;
        Poll::Ready(Ok(data.len()))
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        std::task::ready!(self.poll_pending(cx))?;
        Pin::new(&mut self.io).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        std::task::ready!(self.poll_pending(cx))?;
        Pin::new(&mut self.io).poll_shutdown(cx)
    }
}

/// Reads one line, a byte at a time: nothing past it is taken from `io`,
/// since the peer's HTTP/2 may follow in the same segment.
async fn read_line(io: &mut BoxedIo) -> io::Result<String> {
    let mut line = Vec::new();
    loop {
        match io.read_u8().await? {
            b'\n' => return Ok(String::from_utf8_lossy(&line).into_owned()),
            byte => line.push(byte),
        }
    }
}

/// What the server learned about its peer, for handlers.
#[derive(Clone, Debug, PartialEq)]
struct PeerName(String);

/// The client side: says `hello <name>`, reads the key.
pub(crate) struct ToyClient {
    pub(crate) name: &'static str,
    pub(crate) attempts: Arc<AtomicU32>,
}

impl ClientHandshaker for ToyClient {
    const AUTH_INFO: AuthInfo = AuthInfo::ALTS;

    async fn handshake(&self, mut io: BoxedIo, target: &DialTarget) -> io::Result<Handshaken> {
        self.attempts.fetch_add(1, Ordering::Relaxed);
        assert_eq!(target.host(), "127.0.0.1", "the target is the endpoint's");
        io.write_all(format!("hello {}\n", self.name).as_bytes())
            .await?;
        io.flush().await?;
        let line = read_line(&mut io).await?;
        let key = line
            .strip_prefix("key ")
            .and_then(|k| k.trim().parse::<u8>().ok())
            .ok_or_else(|| io::Error::other(format!("refused: {}", line.trim())))?;
        Ok(Handshaken::new(Xor {
            io,
            key,
            pending: Vec::new(),
        })
        .with_extension(PeerName("dropped on clients".into())))
    }
}

/// A client that never says anything: the server's timeout closes it.
struct Silent;

impl ClientHandshaker for Silent {
    const AUTH_INFO: AuthInfo = AuthInfo::ALTS;

    async fn handshake(&self, mut io: BoxedIo, _: &DialTarget) -> io::Result<Handshaken> {
        let mut byte = [0];
        match io.read(&mut byte).await? {
            0 => Err(io::Error::other("the server closed the connection")),
            _ => Err(io::Error::other("the server said something")),
        }
    }
}

/// The server side: accepts names on `allowed`, answers with the key.
pub(crate) struct ToyServer {
    pub(crate) allowed: &'static [&'static str],
}

impl ServerHandshaker for ToyServer {
    const AUTH_INFO: AuthInfo = AuthInfo::ALTS;

    async fn handshake(
        &self,
        mut io: BoxedIo,
        peer: &IncomingConnection,
    ) -> io::Result<Handshaken> {
        assert!(peer.remote_addr().is_some(), "TCP has a peer");
        let line = read_line(&mut io).await?;
        let name = line.trim().strip_prefix("hello ").unwrap_or_default();
        if !self.allowed.contains(&name) {
            io.write_all(b"no\n").await?;
            io.flush().await?;
            return Err(io::Error::other(format!("{name:?} is not allowed")));
        }
        io.write_all(b"key 90\n").await?;
        io.flush().await?;
        Ok(Handshaken::new(Xor {
            io,
            key: 90,
            pending: Vec::new(),
        })
        .with_extension(PeerName(name.to_owned())))
    }
}

/// A handshaker whose connections are signed but readable.
struct IntegrityOnly;

impl ClientHandshaker for IntegrityOnly {
    const AUTH_INFO: AuthInfo = AuthInfo::new(AuthType::Alts, SecurityLevel::IntegrityOnly);

    async fn handshake(&self, io: BoxedIo, target: &DialTarget) -> io::Result<Handshaken> {
        let client = ToyClient {
            name: "alice",
            attempts: Arc::default(),
        };
        client.handshake(io, target).await
    }
}

// --- The service ------------------------------------------------------------

#[derive(Clone, PartialEq, prost::Message)]
struct Reply {
    /// `<auth type>/<security level>`.
    #[prost(string, tag = "1")]
    auth: String,
    /// The peer's name, as the handshake found it; empty without one.
    #[prost(string, tag = "2")]
    peer: String,
    /// The `authorization` metadata.
    #[prost(string, tag = "3")]
    authorization: String,
}

#[derive(Clone, PartialEq, prost::Message)]
struct Empty {}

type Codec = ProstCodec<Empty, Reply>;

struct Whoami;

impl NamedService for Whoami {
    const NAME: &'static str = "test.Whoami";
}

impl Service for Whoami {
    async fn call(&self, call: Call) -> Status {
        Grpc::new(ProstCodec::<Reply, Empty>::default())
            .unary(call, |req: Request<Empty>| async move {
                let auth = req.auth_info().expect("servers know the auth info");
                Ok(Response::new(Reply {
                    auth: format!("{:?}/{:?}", auth.auth_type(), auth.security_level()),
                    peer: req
                        .extensions()
                        .get::<PeerName>()
                        .map(|p| p.0.clone())
                        .unwrap_or_default(),
                    authorization: req
                        .metadata()
                        .get("authorization")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or_default()
                        .to_owned(),
                }))
            })
            .await
    }
}

async fn whoami(channel: &Channel) -> Result<Reply, Status> {
    Client::new(channel.clone())
        .unary(Request::new(Empty {}), "/test.Whoami/Get", Codec::default())
        .await
        .map(Response::into_inner)
}

fn toy_server() -> Server {
    Server::builder()
        .handshaker_with(|| ToyServer {
            allowed: &["alice"],
        })
        .unwrap()
}

fn toy_endpoint(addr: std::net::SocketAddr, name: &'static str) -> (Endpoint, Arc<AtomicU32>) {
    let attempts = Arc::new(AtomicU32::new(0));
    let counted = attempts.clone();
    let endpoint = Endpoint::from_shared(format!("http://{addr}"))
        .unwrap()
        .handshaker_with(move || ToyClient {
            name,
            attempts: counted.clone(),
        })
        .unwrap();
    (endpoint, attempts)
}

// --- Tests ------------------------------------------------------------------

#[test]
fn calls_run_over_the_handshakers_stream_and_see_what_it_learned() {
    rt::test(|| async {
        let server = start(Whoami, toy_server()).await;
        let (endpoint, attempts) = toy_endpoint(server.addr, "alice");
        let channel = endpoint.connect_lazy();
        let reply = whoami(&channel).await.unwrap();
        assert_eq!(reply.auth, "Alts/PrivacyAndIntegrity");
        assert_eq!(reply.peer, "alice");
        let again = whoami(&channel).await.unwrap();
        assert_eq!(again.peer, "alice", "every request carries the extensions");
        assert_eq!(
            attempts.load(Ordering::Relaxed),
            1,
            "one connection, one handshake"
        );
        drop(channel);
        server.shutdown().await;
    });
}

#[test]
fn call_credentials_that_need_privacy_go_over_a_private_handshaker() {
    rt::test(|| async {
        let server = start(Whoami, toy_server()).await;
        let (endpoint, _) = toy_endpoint(server.addr, "alice");
        let channel = endpoint
            .call_credentials(BearerToken::new("t0ken").unwrap())
            .connect_lazy();
        let reply = whoami(&channel).await.unwrap();
        assert_eq!(reply.authorization, "Bearer t0ken");

        let signed_only = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .handshaker_with(|| IntegrityOnly)
            .unwrap()
            .call_credentials(BearerToken::new("t0ken").unwrap())
            .connect_lazy();
        let refused = whoami(&signed_only).await.unwrap_err();
        assert_eq!(refused.code(), Code::Unauthenticated, "{refused:?}");
        drop((channel, signed_only));
        server.shutdown().await;
    });
}

#[test]
fn a_refused_handshake_fails_the_dial_and_is_retried() {
    rt::test(|| async {
        let server = start(Whoami, toy_server()).await;
        let (endpoint, attempts) = toy_endpoint(server.addr, "mallory");
        let channel = endpoint.connect_lazy();
        let failed = whoami(&channel).await.unwrap_err();
        assert_eq!(failed.code(), Code::Unavailable, "{failed:?}");
        assert!(
            failed
                .message()
                .contains("authentication handshake failed: refused: no"),
            "{failed:?}"
        );
        // The channel backs off (1 s first) and dials again.
        rt::sleep(Duration::from_secs(3)).await;
        let _ = whoami(&channel).await;
        assert!(
            attempts.load(Ordering::Relaxed) >= 2,
            "dialed again: {}",
            attempts.load(Ordering::Relaxed)
        );
        drop(channel);
        server.shutdown().await;
    });
}

#[test]
fn a_server_closes_a_connection_that_does_not_handshake_in_time() {
    rt::test(|| async {
        let server = start(
            Whoami,
            toy_server().handshake_timeout(Duration::from_millis(500)),
        )
        .await;
        let started = rt::now();
        let channel = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .handshaker_with(|| Silent)
            .unwrap()
            .connect_lazy();
        let failed = whoami(&channel).await.unwrap_err();
        assert_eq!(failed.code(), Code::Unavailable, "{failed:?}");
        assert!(
            failed
                .message()
                .contains("the server closed the connection"),
            "{failed:?}"
        );
        let waited = rt::now() - started;
        assert!(
            waited >= Duration::from_millis(500) && waited < Duration::from_secs(5),
            "closed by the handshake timeout: {waited:?}"
        );
        drop(channel);
        server.shutdown().await;
    });
}

#[test]
fn a_gate_that_picks_plaintext_skips_the_handshaker() {
    rt::test(|| async {
        let server = start(
            Whoami,
            toy_server().connection_gate(|_: &IncomingConnection| Admission::serve().plaintext()),
        )
        .await;
        let plain = Endpoint::from_shared(format!("http://{}", server.addr))
            .unwrap()
            .connect_lazy();
        let reply = whoami(&plain).await.unwrap();
        assert_eq!(reply.auth, "Insecure/NoSecurity");
        assert_eq!(reply.peer, "");
        drop(plain);
        server.shutdown().await;
    });
}

#[test]
fn a_connection_is_secured_once() {
    // Credentials replace the handshaker, as they replace TLS.
    let replaced = Endpoint::from_static("http://example.com")
        .handshaker_with(|| Silent)
        .unwrap()
        .credentials(ChannelCredentials::insecure())
        .unwrap();
    assert!(replaced.handshaker_with(|| Silent).is_ok());
    #[cfg(feature = "tls")]
    {
        use grpc_compio::transport::Error;

        let both = |e: Result<Endpoint, Error>| match e {
            Err(Error::Config(message)) => assert!(message.contains("not both"), "{message}"),
            other => panic!("expected a config error: {:?}", other.map(|_| ())),
        };
        // An https endpoint is TLS, so it takes no handshaker.
        both(Endpoint::from_static("https://example.com").handshaker_with(|| Silent));
        let pki = crate::certs::Pki::new();
        let tls = || pki.client();
        both(
            Endpoint::from_static("http://example.com")
                .handshaker_with(|| Silent)
                .unwrap()
                .tls_config(tls()),
        );
        both(
            Endpoint::from_static("http://example.com")
                .tls_config(tls())
                .unwrap()
                .handshaker_with(|| Silent),
        );
        let server_both = |e: Result<Server, Error>| match e {
            Err(Error::Config(message)) => assert!(message.contains("not both"), "{message}"),
            other => panic!("expected a config error: {:?}", other.map(|_| ())),
        };
        server_both(toy_server().tls_config(pki.server()));
        server_both(
            Server::builder()
                .tls_config(pki.server())
                .unwrap()
                .handshaker_with(|| ToyServer { allowed: &[] }),
        );
    }
}

#[cfg(feature = "http3")]
#[test]
fn http3_does_not_run_over_a_handshaker() {
    rt::test(|| async {
        let channel = Endpoint::from_static("http://127.0.0.1:1")
            .handshaker_with(|| Silent)
            .unwrap()
            .http3(true)
            .connect_lazy();
        let failed = whoami(&channel).await.unwrap_err();
        assert_eq!(failed.code(), Code::Unavailable, "{failed:?}");
        assert!(
            failed
                .message()
                .contains("HTTP/3 doesn't run over a handshaker")
        );
    });
}
