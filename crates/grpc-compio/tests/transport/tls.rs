//! TLS: the server's handshake, ALPN, mutual TLS and the peer's
//! certificates. Runs on compio and on compio-sim, with
//! certificates made at test time.

use crate::common;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use common::*;
use grpc_compio::client::{Channel, Endpoint, GrpcService};
use grpc_compio::codec::ProstCodec;
use grpc_compio::metadata::MetadataValue;
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::{
    Certificate, ClientTlsConfig, Error, Identity, PrivateKeySigner, PrivateKeySignerError,
    ServerTlsConfig, SignatureAlgorithm,
};
use grpc_compio::{Code, Request, Response, Status};
use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair, PKCS_ED25519,
};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

// --- Certificates -----------------------------------------------------------

/// A certificate and its key, in PEM.
#[derive(Clone)]
pub(super) struct Pem {
    pub(super) cert: String,
    pub(super) key: String,
}

impl Pem {
    pub(super) fn identity(&self) -> Identity {
        Identity::from_pem(&self.cert, &self.key)
    }

    fn der(&self) -> CertificateDer<'static> {
        CertificateDer::from_pem_slice(self.cert.as_bytes()).unwrap()
    }
}

/// A CA, with the server and client certificates it signed.
///
/// Ed25519 keys: their signatures have a fixed size, so the handshake's
/// bytes have the same lengths on every run, and compio-sim
/// replays a seed exactly.
#[derive(Clone)]
struct Pki {
    ca: String,
    server: Pem,
    client: Pem,
}

pub(super) fn key() -> KeyPair {
    KeyPair::generate_for(&PKCS_ED25519).unwrap()
}

pub(super) fn ca(name: &str) -> CertifiedIssuer<'static, KeyPair> {
    let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
    params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    params.distinguished_name.push(DnType::CommonName, name);
    CertifiedIssuer::self_signed(params, key()).unwrap()
}

fn leaf(ca: &CertifiedIssuer<'static, KeyPair>, names: &[&str]) -> Pem {
    let params =
        CertificateParams::new(names.iter().map(|n| n.to_string()).collect::<Vec<_>>()).unwrap();
    let key = key();
    let cert = params.signed_by(&key, ca).unwrap();
    Pem {
        cert: cert.pem(),
        key: key.serialize_pem(),
    }
}

impl Pki {
    fn new() -> Pki {
        Pki::with_server_names(&["localhost", "127.0.0.1"])
    }

    fn with_server_names(names: &[&str]) -> Pki {
        static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let ca = ca(&format!("test CA {n}"));
        Pki {
            ca: ca.pem(),
            server: leaf(&ca, names),
            client: leaf(&ca, &["client"]),
        }
    }
}

// --- The service ------------------------------------------------------------

#[derive(Clone, PartialEq, prost::Message)]
pub(super) struct Num {
    #[prost(int64, tag = "1")]
    pub(super) value: i64,
}

/// Echoes, and answers with the number of the client's certificates (-1 for
/// none), its leaf certificate in `x-peer-cert-bin` and the call's authority
/// in `x-authority`.
pub(super) struct Svc;

impl NamedService for Svc {
    const NAME: &'static str = "test.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        let on_call = call.peer_certs().map(|c| c.len());
        let authority = call.authority().unwrap_or("-").to_owned();
        let mut grpc = Grpc::new(ProstCodec::<Num, Num>::default());
        grpc.unary(call, move |req| async move {
            let certs = req.peer_certs();
            assert_eq!(certs.as_ref().map(|c| c.len()), on_call);
            let count = certs.as_ref().map_or(-1, |c| c.len() as i64);
            let mut resp = Response::new(Num { value: count });
            resp.metadata_mut()
                .insert("x-authority", authority.parse().unwrap());
            if let Some(leaf) = certs.as_ref().and_then(|c| c.first()) {
                resp.metadata_mut()
                    .insert_bin("x-peer-cert-bin", MetadataValue::from_bytes(leaf.as_ref()));
            }
            Ok(resp)
        })
        .await
    }
}

fn tls_server(pki: &Pki) -> ServerTlsConfig {
    ServerTlsConfig::new().identity(pki.server.identity())
}

fn mtls_server(pki: &Pki) -> ServerTlsConfig {
    tls_server(pki).client_ca_root(Certificate::from_pem(&pki.ca))
}

pub(super) async fn start_tls(config: ServerTlsConfig) -> Running {
    start(Svc, Server::builder().tls_config(config).unwrap()).await
}

// --- A raw TLS client: tokio-rustls and h2 ----------------------------------

fn roots(ca: &str) -> rustls::RootCertStore {
    let mut roots = rustls::RootCertStore::empty();
    roots
        .add(CertificateDer::from_pem_slice(ca.as_bytes()).unwrap())
        .unwrap();
    roots
}

#[allow(deprecated)]
pub(super) fn provider() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// A rustls client config trusting `ca`, presenting `identity`, offering
/// `alpn`.
fn client_config(ca: &str, identity: Option<&Pem>, alpn: &[&[u8]]) -> rustls::ClientConfig {
    let builder = rustls::ClientConfig::builder_with_provider(provider())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots(ca));
    let mut config = match identity {
        None => builder.with_no_client_auth(),
        Some(pem) => builder
            .with_client_auth_cert(
                vec![pem.der()],
                PrivateKeyDer::from_pem_slice(pem.key.as_bytes()).unwrap(),
            )
            .unwrap(),
    };
    config.alpn_protocols = alpn.iter().map(|p| p.to_vec()).collect();
    config
}

type ClientTls = tokio_rustls::client::TlsStream<rt::TcpStream>;

async fn tls_connect(addr: SocketAddr, config: rustls::ClientConfig) -> std::io::Result<ClientTls> {
    let tcp = rt::TcpStream::connect(addr).await?;
    let name = ServerName::try_from("localhost").unwrap();
    tokio_rustls::TlsConnector::from(Arc::new(config))
        .connect(name, tcp)
        .await
}

/// One unary call over `io`: the answer, or the h2 error on the way.
async fn h2_call(io: ClientTls) -> Result<Answer, h2::Error> {
    let (send, conn) = h2::client::handshake(io).await?;
    rt::spawn(async move {
        let _ = conn.await;
    })
    .detach();
    let mut send = send.ready().await?;
    let (response, mut stream) = send.send_request(request("/test.Svc/Echo", &[]), false)?;
    stream
        .send_data(framed_msg(&Num { value: 1 }), true)
        .unwrap();
    let response = response.await?;
    let (parts, mut body) = response.into_parts();
    let mut data = Vec::new();
    while let Some(chunk) = body.data().await {
        data.extend_from_slice(&chunk?);
    }
    let trailers = body.trailers().await?;
    Ok(Answer {
        status: parts.status.as_u16(),
        headers: parts.headers,
        data: Bytes::from(data),
        trailers,
    })
}

// --- Tests ------------------------------------------------------------------

#[test]
fn round_trip_over_tls() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(tls_server(&pki)).await;
            let io = tls_connect(server.addr, client_config(&pki.ca, None, &[b"h2"]))
                .await
                .unwrap();
            let answer = h2_call(io).await.unwrap();
            assert_eq!(answer.code(), Code::Ok);
            // No client CA: the server asks for no certificate.
            assert_eq!(answer.decoded::<Num>(), vec![Num { value: -1 }]);
            server.shutdown().await;
        }
    });
}

#[test]
fn mutual_tls_gives_the_handler_the_peer_certs() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(mtls_server(&pki)).await;
            let config = client_config(&pki.ca, Some(&pki.client), &[b"h2"]);
            let io = tls_connect(server.addr, config).await.unwrap();
            let answer = h2_call(io).await.unwrap();
            assert_eq!(answer.code(), Code::Ok);
            assert_eq!(answer.decoded::<Num>(), vec![Num { value: 1 }]);
            let leaf = answer.headers.get("x-peer-cert-bin").unwrap();
            let leaf = base64_decode(leaf.to_str().unwrap());
            assert_eq!(leaf, pki.client.der().as_ref());
            server.shutdown().await;
        }
    });
}

#[test]
fn mutual_tls_refuses_a_client_without_a_certificate() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(mtls_server(&pki)).await;
            // TLS 1.3: the client's handshake may complete before the server
            // checks its (missing) certificate, so the refusal shows up on
            // the connection.
            let refused =
                match tls_connect(server.addr, client_config(&pki.ca, None, &[b"h2"])).await {
                    Err(_) => true,
                    Ok(io) => h2_call(io).await.is_err(),
                };
            assert!(refused);
            server.shutdown().await;
        }
    });
}

#[test]
fn optional_client_auth_takes_a_client_without_a_certificate() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(mtls_server(&pki).client_auth_optional(true)).await;
            let io = tls_connect(server.addr, client_config(&pki.ca, None, &[b"h2"]))
                .await
                .unwrap();
            let answer = h2_call(io).await.unwrap();
            assert_eq!(answer.decoded::<Num>(), vec![Num { value: -1 }]);
            server.shutdown().await;
        }
    });
}

#[test]
fn mutual_tls_refuses_a_client_certificate_of_another_ca() {
    let pki = Pki::new();
    let other = Pki::new();
    rt::test(|| {
        let (pki, other) = (pki.clone(), other.clone());
        async move {
            let server = start_tls(mtls_server(&pki)).await;
            let config = client_config(&pki.ca, Some(&other.client), &[b"h2"]);
            let refused = match tls_connect(server.addr, config).await {
                Err(_) => true,
                Ok(io) => h2_call(io).await.is_err(),
            };
            assert!(refused);
            server.shutdown().await;
        }
    });
}

#[test]
fn a_server_certificate_of_another_ca_is_refused() {
    let pki = Pki::new();
    let other = Pki::new();
    rt::test(|| {
        let (pki, other) = (pki.clone(), other.clone());
        async move {
            let server = start_tls(tls_server(&pki)).await;
            let config = client_config(&other.ca, None, &[b"h2"]);
            let error = tls_connect(server.addr, config).await.unwrap_err();
            assert!(error.to_string().contains("UnknownIssuer"), "{error}");
            server.shutdown().await;
        }
    });
}

#[test]
fn a_server_certificate_for_another_name_is_refused() {
    let pki = Pki::with_server_names(&["elsewhere.example"]);
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(tls_server(&pki)).await;
            let config = client_config(&pki.ca, None, &[b"h2"]);
            let error = tls_connect(server.addr, config).await.unwrap_err();
            assert!(error.to_string().contains("not valid for name"), "{error}");
            server.shutdown().await;
        }
    });
}

#[test]
fn a_client_without_alpn_h2_is_refused() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(tls_server(&pki)).await;
            // No ALPN at all: the handshake completes, then the server closes.
            let io = tls_connect(server.addr, client_config(&pki.ca, None, &[]))
                .await
                .unwrap();
            assert!(h2_call(io).await.is_err());
            // Another protocol only: rustls refuses it in the handshake.
            let config = client_config(&pki.ca, None, &[b"http/1.1"]);
            let refused = match tls_connect(server.addr, config).await {
                Err(_) => true,
                Ok(io) => h2_call(io).await.is_err(),
            };
            assert!(refused);
            server.shutdown().await;
        }
    });
}

#[test]
fn a_client_that_sends_nothing_is_dropped_after_the_handshake_timeout() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let timeout = Duration::from_millis(300);
            let server = start_tls(tls_server(&pki).handshake_timeout(timeout)).await;
            let started = rt::now();
            let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
            let mut buf = [0u8; 16];
            // The server closes the connection: the read ends (or fails).
            let read = rt::timeout(Duration::from_secs(10), tcp.read(&mut buf))
                .await
                .expect("the server should close the connection");
            assert!(matches!(read, Ok(0) | Err(_)), "{read:?}");
            assert!(rt::now() - started >= timeout);
            // The server still serves others.
            let io = tls_connect(server.addr, client_config(&pki.ca, None, &[b"h2"]))
                .await
                .unwrap();
            assert_eq!(h2_call(io).await.unwrap().code(), Code::Ok);
            server.shutdown().await;
        }
    });
}

#[test]
fn plain_h2c_still_works_without_tls() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let mut send = connect(server.addr).await;
        let answer = call(
            &mut send,
            request("/test.Svc/Echo", &[]),
            framed_msg(&Num { value: 1 }),
        )
        .await;
        assert_eq!(answer.decoded::<Num>(), vec![Num { value: -1 }]);
        server.shutdown().await;
    });
}

#[test]
fn a_tls_server_refuses_plain_h2c() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server =
                start_tls(tls_server(&pki).handshake_timeout(Duration::from_millis(300))).await;
            let mut tcp = rt::TcpStream::connect(server.addr).await.unwrap();
            tcp.write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
                .await
                .unwrap();
            let mut buf = [0u8; 64];
            // rustls reads the preface as a TLS record header and waits for
            // the rest, so the handshake times out; or it alerts. Never
            // HTTP/2.
            let read = tcp.read(&mut buf).await;
            if let Ok(n) = read {
                assert!(n == 0 || buf[0] == 0x15, "{:?}", &buf[..n]);
            }
            server.shutdown().await;
        }
    });
}

#[test]
fn bad_server_configs_are_refused_up_front() {
    let pki = Pki::new();
    let no_identity = Server::builder().tls_config(ServerTlsConfig::new());
    assert!(matches!(no_identity, Err(Error::Tls(_))));
    let bad_cert = Server::builder()
        .tls_config(ServerTlsConfig::new().identity(Identity::from_pem("junk", &pki.server.key)));
    assert!(matches!(bad_cert, Err(Error::Tls(_))));
    let bad_key = Server::builder()
        .tls_config(ServerTlsConfig::new().identity(Identity::from_pem(&pki.server.cert, "junk")));
    assert!(matches!(bad_key, Err(Error::Tls(_))));
    let wrong_key = Server::builder().tls_config(
        ServerTlsConfig::new().identity(Identity::from_pem(&pki.server.cert, &pki.client.key)),
    );
    assert!(matches!(wrong_key, Err(Error::Tls(_))));
    let bad_ca = Server::builder()
        .tls_config(tls_server(&pki).client_ca_root(Certificate::from_pem("-----BEGIN nothing")));
    assert!(matches!(bad_ca, Err(Error::Tls(_))));
}

/// gRPC's `-bin` metadata: standard base64, maybe without padding.
fn base64_decode(s: &str) -> Vec<u8> {
    use base64::Engine;
    base64::engine::general_purpose::STANDARD_NO_PAD
        .decode(s.trim_end_matches('='))
        .unwrap()
}

// --- grpc-compio's client ---------------------------------------------------

pub(super) type Client = grpc_compio::client::Grpc<Channel>;

fn client_tls(pki: &Pki) -> ClientTlsConfig {
    ClientTlsConfig::new().ca_certificate(Certificate::from_pem(&pki.ca))
}

pub(super) fn client(addr: SocketAddr, tls: ClientTlsConfig) -> Client {
    let endpoint = Endpoint::from_shared(format!("https://{addr}"))
        .unwrap()
        .tls_config(tls)
        .unwrap();
    Client::new(endpoint.connect_lazy())
}

pub(super) async fn echo(client: &Client) -> Result<Response<Num>, Status> {
    client
        .unary(
            Request::new(Num { value: 1 }),
            "/test.Svc/Echo",
            ProstCodec::<Num, Num>::default(),
        )
        .await
}

#[test]
fn client_round_trip_over_tls() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(tls_server(&pki)).await;
            let c = client(server.addr, client_tls(&pki));
            let resp = echo(&c).await.unwrap();
            // The client sees the certificate the server presented.
            let chain = resp.peer_certs().expect("the server's certificates");
            assert_eq!(chain[0].as_ref(), pki.server.der().as_ref());
            assert_eq!(resp.remote_addr(), Some(server.addr));
            assert_eq!(resp.into_inner().value, -1);
            // A wrapper around the channel sees them on the call.
            let stream =
                GrpcService::call(c.inner(), "/test.Svc/Echo", Request::new(()), usize::MAX)
                    .await
                    .unwrap();
            let chain = stream.peer_certs().unwrap();
            assert_eq!(chain[0].as_ref(), pki.server.der().as_ref());
            drop(stream);
            // Again, on the same connection.
            assert_eq!(echo(&c).await.unwrap().into_inner().value, -1);
            server.shutdown().await;
        }
    });
}

#[test]
fn client_mutual_tls_with_peer_certs() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(mtls_server(&pki)).await;
            let c = client(
                server.addr,
                client_tls(&pki).identity(pki.client.identity()),
            );
            let resp = echo(&c).await.unwrap();
            // Each side sees the other's certificate.
            let chain = resp.peer_certs().expect("the server's certificates");
            assert_eq!(chain[0].as_ref(), pki.server.der().as_ref());
            let leaf = resp.metadata().get_bin("x-peer-cert-bin").unwrap();
            assert_eq!(leaf.to_bytes().unwrap().as_ref(), pki.client.der().as_ref());
            assert_eq!(resp.into_inner().value, 1);
            // Without an identity, the server refuses the client.
            let c = client(server.addr, client_tls(&pki));
            assert_eq!(echo(&c).await.unwrap_err().code(), Code::Unavailable);
            server.shutdown().await;
        }
    });
}

#[test]
fn client_refuses_a_server_of_another_ca() {
    let pki = Pki::new();
    let other = Pki::new();
    rt::test(|| {
        let (pki, other) = (pki.clone(), other.clone());
        async move {
            let server = start_tls(tls_server(&pki)).await;
            let err = echo(&client(server.addr, client_tls(&other)))
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::Unavailable);
            assert!(
                err.message().contains("authentication handshake failed"),
                "{err:?}"
            );
            assert!(err.message().contains("UnknownIssuer"), "{err:?}");
            server.shutdown().await;
        }
    });
}

#[test]
fn client_domain_name_overrides_the_host() {
    let pki = Pki::with_server_names(&["elsewhere.example"]);
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(tls_server(&pki)).await;
            let err = echo(&client(server.addr, client_tls(&pki)))
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::Unavailable);
            let c = client(
                server.addr,
                client_tls(&pki).domain_name("elsewhere.example"),
            );
            assert_eq!(echo(&c).await.unwrap().into_inner().value, -1);
            server.shutdown().await;
        }
    });
}

/// The authority the server saw for one call on `c`, naming `authority`.
async fn authority_seen(c: &Client, authority: Option<&str>) -> Result<String, Status> {
    let mut req = Request::new(Num { value: 1 });
    if let Some(authority) = authority {
        req.set_authority(authority.parse().unwrap());
    }
    let resp = c
        .unary(req, "/test.Svc/Echo", ProstCodec::<Num, Num>::default())
        .await?;
    Ok(resp
        .metadata()
        .get("x-authority")
        .unwrap()
        .to_str()
        .unwrap()
        .to_owned())
}

#[test]
fn client_authority_overrides_keep_the_tls_name() {
    let pki = Pki::with_server_names(&["127.0.0.1", "tenant.example"]);
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(tls_server(&pki)).await;
            // The channel's default authority changes only the header: the
            // handshake still checks the address the endpoint names.
            let endpoint = Endpoint::from_shared(format!("https://{}", server.addr))
                .unwrap()
                .authority("virtual.example".parse().unwrap())
                .tls_config(client_tls(&pki))
                .unwrap();
            let c = Client::new(endpoint.connect_lazy());
            assert_eq!(authority_seen(&c, None).await.unwrap(), "virtual.example");
            // A call may name a host the server's certificate is valid for.
            assert_eq!(
                authority_seen(&c, Some("tenant.example:443"))
                    .await
                    .unwrap(),
                "tenant.example:443"
            );
            assert_eq!(
                authority_seen(&c, Some("127.0.0.1:1")).await.unwrap(),
                "127.0.0.1:1"
            );
            // Any other fails before it is sent, as in gRPC C++.
            let err = authority_seen(&c, Some("evil.example")).await.unwrap_err();
            assert_eq!(err.code(), Code::Unauthenticated, "{err:?}");
            assert!(err.message().contains("evil.example"), "{err:?}");
            // The connection is fine for the calls that follow.
            assert_eq!(authority_seen(&c, None).await.unwrap(), "virtual.example");
            server.shutdown().await;
        }
    });
}

#[test]
fn client_authority_matches_the_domain_name() {
    let pki = Pki::with_server_names(&["elsewhere.example"]);
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(tls_server(&pki)).await;
            let c = client(
                server.addr,
                client_tls(&pki).domain_name("elsewhere.example"),
            );
            // Without an override, the address is the authority, as before.
            assert_eq!(
                authority_seen(&c, None).await.unwrap(),
                server.addr.to_string()
            );
            // The name the handshake checked is always allowed.
            assert_eq!(
                authority_seen(&c, Some("elsewhere.example")).await.unwrap(),
                "elsewhere.example"
            );
            server.shutdown().await;
        }
    });
}

#[test]
fn client_refuses_a_server_that_does_not_select_h2() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            // A TLS server with no ALPN at all.
            let config = rustls::ServerConfig::builder_with_provider(provider())
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(
                    vec![pki.server.der()],
                    PrivateKeyDer::from_pem_slice(pki.server.key.as_bytes()).unwrap(),
                )
                .unwrap();
            let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
            let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
            let addr = listener.local_addr().unwrap();
            let serving = rt::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                // The client may give up before the server's side is done.
                let Ok(mut tls) = acceptor.accept(tcp).await else {
                    return;
                };
                // Hold the connection until the client gives up.
                let mut buf = [0u8; 64];
                while matches!(tls.read(&mut buf).await, Ok(n) if n > 0) {}
            });
            let err = echo(&client(addr, client_tls(&pki))).await.unwrap_err();
            assert_eq!(err.code(), Code::Unavailable);
            assert!(
                err.message()
                    .contains("credentials: cannot check peer: missing selected ALPN property"),
                "{err:?}"
            );
            serving.await.unwrap();
        }
    });
}

#[test]
fn assume_http2_calls_through_a_tls_proxy_without_alpn() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start(Svc, Server::builder()).await;
            let backend = server.addr;
            // A load balancer that ends TLS without ALPN and forwards the
            // bytes to a plaintext gRPC server.
            let config = rustls::ServerConfig::builder_with_provider(provider())
                .with_safe_default_protocol_versions()
                .unwrap()
                .with_no_client_auth()
                .with_single_cert(
                    vec![pki.server.der()],
                    PrivateKeyDer::from_pem_slice(pki.server.key.as_bytes()).unwrap(),
                )
                .unwrap();
            let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
            let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
            let addr = listener.local_addr().unwrap();
            let proxying = rt::spawn(async move {
                let (tcp, _) = listener.accept().await.unwrap();
                let mut tls = acceptor.accept(tcp).await.unwrap();
                assert_eq!(tls.get_ref().1.alpn_protocol(), None);
                let mut upstream = rt::TcpStream::connect(backend).await.unwrap();
                let _ = tokio::io::copy_bidirectional(&mut tls, &mut upstream).await;
            });
            let assumed = client(addr, client_tls(&pki).assume_http2(true));
            assert_eq!(echo(&assumed).await.unwrap().into_inner().value, -1);
            drop(assumed);
            server.shutdown().await;
            proxying.await.unwrap();
        }
    });
}

#[test]
fn tls_handshake_timeout_fails_a_stalled_handshake() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            // A server that accepts TCP and never answers the ClientHello.
            let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
                .await
                .unwrap();
            let addr = listener.local_addr().unwrap();
            let stalling = rt::spawn(async move {
                let (mut tcp, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 1024];
                while matches!(tcp.read(&mut buf).await, Ok(n) if n > 0) {}
            });
            let limit = Duration::from_millis(300);
            let endpoint = Endpoint::from_shared(format!("https://{addr}"))
                .unwrap()
                .connect_timeout(Duration::from_secs(20))
                .tls_handshake_timeout(limit)
                .tls_config(client_tls(&pki))
                .unwrap();
            assert_eq!(endpoint.get_tls_handshake_timeout(), Some(limit));
            let stalled = Client::new(endpoint.connect_lazy());
            let started = rt::now();
            let err = echo(&stalled).await.unwrap_err();
            let took = rt::now() - started;
            assert_eq!(err.code(), Code::Unavailable);
            assert!(
                err.message()
                    .contains("the TLS handshake took longer than 300ms"),
                "{err:?}"
            );
            assert!(took >= limit && took < Duration::from_secs(5), "{took:?}");
            drop(stalled);
            stalling.await.unwrap();
        }
    });
}
#[test]
fn client_tls_against_a_plain_server_fails() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start(Svc, Server::builder()).await;
            let err = echo(&client(server.addr, client_tls(&pki)))
                .await
                .unwrap_err();
            assert_eq!(err.code(), Code::Unavailable);
            server.shutdown().await;
        }
    });
}

#[test]
fn client_https_without_a_tls_config_fails() {
    rt::test(|| async {
        let server = start(Svc, Server::builder()).await;
        let endpoint = Endpoint::from_shared(format!("https://{}", server.addr)).unwrap();
        let err = echo(&Client::new(endpoint.connect_lazy()))
            .await
            .unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert!(err.message().contains("TLS config"), "{err:?}");
        server.shutdown().await;
    });
}

#[test]
fn bad_client_configs_are_refused_up_front() {
    let pki = Pki::new();
    let endpoint = Endpoint::from_static("https://localhost:1");
    let no_ca = endpoint
        .clone()
        .tls_config(ClientTlsConfig::new().default_roots(false));
    assert!(matches!(no_ca, Err(Error::Tls(_))));
    let bad_ca = endpoint
        .clone()
        .tls_config(ClientTlsConfig::new().ca_certificate(Certificate::from_pem("junk")));
    assert!(matches!(bad_ca, Err(Error::Tls(_))));
    let bad_identity = endpoint
        .clone()
        .tls_config(client_tls(&pki).identity(Identity::from_pem(&pki.client.cert, "junk")));
    assert!(matches!(bad_identity, Err(Error::Tls(_))));
    let bad_name = endpoint.tls_config(client_tls(&pki).domain_name("not a name"));
    assert!(matches!(bad_name, Err(Error::Tls(_))));
}

// --- Trust roots ------------------------------------------------------------

#[test]
fn a_client_without_default_roots_needs_roots() {
    let endpoint = Endpoint::from_static("https://localhost:1");
    let Err(err) = endpoint
        .clone()
        .tls_config(ClientTlsConfig::new().default_roots(false))
    else {
        panic!("a client with no roots at all was built");
    };
    assert!(err.to_string().contains("default roots are off"), "{err}");
    // The provider's roots are the only ones: one with none fails too.
    let store = Arc::new(
        grpc_compio::transport::CertificateStore::new(grpc_compio::transport::KeyMaterial::new())
            .unwrap(),
    );
    let provider_only = endpoint.clone().tls_config(
        ClientTlsConfig::new()
            .certificate_provider(store)
            .default_roots(false),
    );
    assert!(matches!(provider_only, Err(Error::Tls(_))));
    // A rustls config of one's own says which roots it trusts.
    let pki = Pki::new();
    let own = ClientTlsConfig::from_rustls(Arc::new(client_config(&pki.ca, None, &[b"h2"])));
    for conflicting in [own.clone().with_native_roots(), own.default_roots(false)] {
        let err = endpoint.clone().tls_config(conflicting).unwrap_err();
        assert!(err.to_string().contains("replaces"), "{err}");
    }
}

/// Mozilla's roots don't include the test CA: alone they refuse the test
/// server, and next to its CA they change nothing.
#[cfg(feature = "tls-webpki-roots")]
#[test]
fn webpki_roots_are_added_to_the_given_ones() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(tls_server(&pki)).await;
            let webpki_only = client(server.addr, ClientTlsConfig::new().with_webpki_roots());
            let err = echo(&webpki_only).await.unwrap_err();
            assert_eq!(err.code(), Code::Unavailable);
            assert!(err.message().contains("UnknownIssuer"), "{err:?}");
            let both = client(server.addr, client_tls(&pki).with_webpki_roots());
            assert_eq!(echo(&both).await.unwrap().into_inner().value, -1);
            server.shutdown().await;
        }
    });
}

// --- Key logs ---------------------------------------------------------------

/// A file for this process, under the temp dir.
fn temp_file(name: &str) -> std::path::PathBuf {
    std::env::temp_dir().join(format!("grpc-compio-tls-{}-{name}", std::process::id()))
}

/// The key log lines of a file: (label, client random, secret).
fn key_log_lines(path: &std::path::Path) -> Vec<(String, String, String)> {
    let Ok(text) = crate::common::real_fs::read_to_string(path) else {
        return Vec::new();
    };
    text.lines()
        .map(|line| {
            let fields: Vec<&str> = line.split(' ').collect();
            assert_eq!(fields.len(), 3, "not a key log line: {line:?}");
            assert_eq!(fields[1].len(), 64, "a client random is 32 bytes: {line:?}");
            assert!(
                fields[1..]
                    .iter()
                    .all(|f| f.bytes().all(|b| b.is_ascii_hexdigit())),
                "{line:?}"
            );
            (fields[0].into(), fields[1].into(), fields[2].into())
        })
        .collect()
}

/// The traffic secrets one handshake logged: what either side must agree on.
fn traffic_secrets(lines: &[(String, String, String)]) -> Vec<(String, String, String)> {
    let mut secrets: Vec<_> = lines
        .iter()
        .filter(|(label, _, _)| label.ends_with("TRAFFIC_SECRET_0"))
        .cloned()
        .collect();
    secrets.sort();
    secrets
}

#[test]
fn key_log_paths_get_both_sides_secrets() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let (server_log, client_log) =
                (temp_file("server-keys.log"), temp_file("client-keys.log"));
            let _ = crate::common::real_fs::remove_file(&server_log);
            let _ = crate::common::real_fs::remove_file(&client_log);
            let server = start_tls(tls_server(&pki).key_log_path(&server_log)).await;
            let c = client(server.addr, client_tls(&pki).key_log_path(&client_log));
            assert_eq!(echo(&c).await.unwrap().into_inner().value, -1);
            // TLS 1.3: the client and the server traffic secrets, the same on
            // both sides.
            let client_lines = key_log_lines(&client_log);
            let secrets = traffic_secrets(&client_lines);
            let labels: Vec<&str> = secrets.iter().map(|(l, _, _)| l.as_str()).collect();
            assert_eq!(
                labels,
                ["CLIENT_TRAFFIC_SECRET_0", "SERVER_TRAFFIC_SECRET_0"],
                "{client_lines:?}"
            );
            assert_eq!(traffic_secrets(&key_log_lines(&server_log)), secrets);
            // A client without a key log writes nothing; the server still logs.
            let plain = client(server.addr, client_tls(&pki));
            assert_eq!(echo(&plain).await.unwrap().into_inner().value, -1);
            assert_eq!(key_log_lines(&client_log), client_lines);
            assert_eq!(traffic_secrets(&key_log_lines(&server_log)).len(), 4);
            server.shutdown().await;
            let _ = crate::common::real_fs::remove_file(&server_log);
            let _ = crate::common::real_fs::remove_file(&client_log);
        }
    });
}

#[test]
fn an_unopenable_key_log_path_is_refused_up_front() {
    let pki = Pki::new();
    let path = temp_file("no-such-dir").join("keys.log");
    let err = Endpoint::from_static("https://localhost:1")
        .tls_config(client_tls(&pki).key_log_path(&path))
        .unwrap_err();
    assert!(err.to_string().contains("key log"), "{err}");
    let err = Server::builder()
        .tls_config(tls_server(&pki).key_log_path(&path))
        .unwrap_err();
    assert!(err.to_string().contains("key log"), "{err}");
}

// --- The environment: default roots and SSLKEYLOGFILE -----------------------
//
// The environment is read once per process, so these run in a child process
// of this test binary with the variables set.

/// Set in the child: its test runs only there.
const CHILD: &str = "GRPC_COMPIO_TEST_TLS_ENV_CHILD";
const SERVER_CERT: &str = "GRPC_COMPIO_TEST_SERVER_CERT";
const SERVER_KEY: &str = "GRPC_COMPIO_TEST_SERVER_KEY";

/// Runs the test `name` of this module in a child process with `env`.
fn run_child(name: &str, env: &[(&str, &std::path::Path)]) {
    let module = module_path!().split_once("::").map_or("", |(_, m)| m);
    let output = std::process::Command::new(std::env::current_exe().unwrap())
        .args([&format!("{module}::{name}"), "--exact", "--nocapture"])
        .env(CHILD, "1")
        .env_remove("SSLKEYLOGFILE")
        .env_remove("GRPC_NOT_USE_SYSTEM_SSL_ROOTS")
        .envs(env.iter().map(|(k, v)| (k, v.as_os_str())))
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        output.status.success(),
        "the child failed:\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        stdout.contains("1 passed"),
        "the child ran no test:\n{stdout}"
    );
}

/// The default roots come from `GRPC_DEFAULT_SSL_ROOTS_FILE_PATH`, ahead of
/// the OS trust store; `SSLKEYLOGFILE` is used only when asked.
#[test]
fn the_environment_sets_default_roots_and_the_key_log() {
    let pki = Pki::new();
    let files = [
        (temp_file("env-ca.pem"), &pki.ca),
        (temp_file("env-server.pem"), &pki.server.cert),
        (temp_file("env-server.key"), &pki.server.key),
    ];
    for (path, pem) in &files {
        crate::common::real_fs::write(path, pem).unwrap();
    }
    let key_log = temp_file("env-keys.log");
    run_child(
        "environment_child",
        &[
            ("GRPC_DEFAULT_SSL_ROOTS_FILE_PATH", &files[0].0),
            (SERVER_CERT, &files[1].0),
            (SERVER_KEY, &files[2].0),
            ("SSLKEYLOGFILE", &key_log),
        ],
    );
    for (path, _) in &files {
        let _ = crate::common::real_fs::remove_file(path);
    }
    let _ = crate::common::real_fs::remove_file(&key_log);
}

#[test]
fn environment_child() {
    if std::env::var_os(CHILD).is_none() {
        return;
    }
    let read =
        |var: &str| crate::common::real_fs::read_to_string(std::env::var_os(var).unwrap()).unwrap();
    let identity = Identity::from_pem(read(SERVER_CERT), read(SERVER_KEY));
    let key_log = std::path::PathBuf::from(std::env::var_os("SSLKEYLOGFILE").unwrap());
    let other = Pki::new();
    rt::test(|| {
        let (identity, key_log, other) = (identity.clone(), key_log.clone(), other.clone());
        async move {
            let _ = crate::common::real_fs::remove_file(&key_log);
            let server = start_tls(ServerTlsConfig::new().identity(identity.clone())).await;
            // No roots given: the file's, which trust the server.
            let defaults = client(server.addr, ClientTlsConfig::new());
            assert_eq!(echo(&defaults).await.unwrap().into_inner().value, -1);
            // Given roots replace the defaults.
            let given = client(server.addr, client_tls(&other));
            assert_eq!(echo(&given).await.unwrap_err().code(), Code::Unavailable);
            // SSLKEYLOGFILE is set, but nothing asked for a key log.
            assert!(
                !crate::common::real_fs::exists(&key_log),
                "keys were logged without use_key_log"
            );
            server.shutdown().await;

            let server = start_tls(ServerTlsConfig::new().identity(identity).use_key_log()).await;
            let logged = client(server.addr, ClientTlsConfig::new().use_key_log());
            assert_eq!(echo(&logged).await.unwrap().into_inner().value, -1);
            // Both sides logged the one handshake's secrets.
            let secrets = traffic_secrets(&key_log_lines(&key_log));
            assert_eq!(secrets.len(), 4, "{secrets:?}");
            assert_eq!(secrets[0], secrets[1]);
            assert_eq!(secrets[2], secrets[3]);
            server.shutdown().await;
        }
    });
    let _ = crate::common::real_fs::remove_file(&key_log);
}

/// An empty OS trust store isn't an error while other roots are given:
/// only a config left with no roots at all fails, naming what it tried.
#[test]
fn native_roots_with_an_empty_os_store_use_the_other_roots() {
    let pki = Pki::new();
    let ca = temp_file("empty-store-ca.pem");
    std::fs::write(&ca, &pki.ca).unwrap();
    let empty_file = temp_file("empty-store.pem");
    std::fs::write(&empty_file, "").unwrap();
    let empty_dir = temp_file("empty-store-dir");
    std::fs::create_dir_all(&empty_dir).unwrap();
    run_child(
        "empty_os_store_child",
        &[
            ("SSL_CERT_FILE", &empty_file),
            ("SSL_CERT_DIR", &empty_dir),
            (SERVER_CERT, &ca),
        ],
    );
    let _ = std::fs::remove_file(&ca);
    let _ = std::fs::remove_file(&empty_file);
    let _ = std::fs::remove_dir(&empty_dir);
}

#[test]
fn empty_os_store_child() {
    if std::env::var_os(CHILD).is_none() {
        return;
    }
    let ca = std::fs::read_to_string(std::env::var_os(SERVER_CERT).unwrap()).unwrap();
    let with_ca = Endpoint::from_static("https://localhost:1").tls_config(
        ClientTlsConfig::new()
            .with_native_roots()
            .ca_certificate(Certificate::from_pem(ca)),
    );
    assert!(with_ca.is_ok(), "{:?}", with_ca.err());
    #[cfg(feature = "tls-webpki-roots")]
    {
        let with_webpki = Endpoint::from_static("https://localhost:1").tls_config(
            ClientTlsConfig::new()
                .with_native_roots()
                .with_webpki_roots(),
        );
        assert!(with_webpki.is_ok(), "{:?}", with_webpki.err());
    }
    let err = Endpoint::from_static("https://localhost:1")
        .tls_config(ClientTlsConfig::new().with_native_roots())
        .unwrap_err();
    let err = err.to_string();
    assert!(err.contains("no trust roots"), "{err}");
    assert!(err.contains("OS trust store"), "{err}");
}

// --- Private key offload (gRFC A107) ----------------------------------------

/// A signer holding the key in memory, as an HSM would elsewhere: it counts
/// its signatures, and fails them when told to.
#[derive(Debug)]
struct InProcessSigner {
    key: Arc<dyn rustls::sign::SigningKey>,
    algorithms: Vec<SignatureAlgorithm>,
    signed: std::sync::atomic::AtomicUsize,
    fail: bool,
}

impl InProcessSigner {
    fn new(pem: &Pem) -> InProcessSigner {
        let der = PrivateKeyDer::from_pem_slice(pem.key.as_bytes()).unwrap();
        InProcessSigner {
            key: rustls::crypto::ring::sign::any_supported_type(&der).unwrap(),
            algorithms: vec![SignatureAlgorithm::Ed25519],
            signed: std::sync::atomic::AtomicUsize::new(0),
            fail: false,
        }
    }

    fn signed(&self) -> usize {
        self.signed.load(std::sync::atomic::Ordering::Relaxed)
    }
}

impl PrivateKeySigner for InProcessSigner {
    fn sign(
        &self,
        data: &[u8],
        algorithm: SignatureAlgorithm,
    ) -> Result<Vec<u8>, PrivateKeySignerError> {
        assert_eq!(algorithm, SignatureAlgorithm::Ed25519);
        if self.fail {
            return Err(PrivateKeySignerError::Failed("the HSM is offline".into()));
        }
        self.signed
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let signer = self
            .key
            .choose_scheme(&[rustls::SignatureScheme::ED25519])
            .unwrap();
        signer
            .sign(data)
            .map_err(|e| PrivateKeySignerError::Failed(e.to_string()))
    }

    fn algorithms(&self) -> &[SignatureAlgorithm] {
        &self.algorithms
    }
}

#[test]
fn a_server_signs_its_handshakes_with_a_private_key_signer() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let signer = Arc::new(InProcessSigner::new(&pki.server));
            let identity = Identity::from_signer(&pki.server.cert, signer.clone());
            assert!(format!("{identity:?}").contains("InProcessSigner"));
            let server = start_tls(ServerTlsConfig::new().identity(identity)).await;
            let c = client(server.addr, client_tls(&pki));
            let resp = echo(&c).await.unwrap();
            let chain = resp.peer_certs().expect("the server's certificates");
            assert_eq!(chain[0].as_ref(), pki.server.der().as_ref());
            assert_eq!(signer.signed(), 1);
            server.shutdown().await;
        }
    });
}

#[test]
fn a_client_signs_for_mutual_tls_with_a_private_key_signer() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let server = start_tls(mtls_server(&pki)).await;
            let signer = Arc::new(InProcessSigner::new(&pki.client));
            let identity = Identity::from_signer(&pki.client.cert, signer.clone());
            let c = client(server.addr, client_tls(&pki).identity(identity));
            let resp = echo(&c).await.unwrap();
            let leaf = resp.metadata().get_bin("x-peer-cert-bin").unwrap();
            assert_eq!(leaf.to_bytes().unwrap().as_ref(), pki.client.der().as_ref());
            assert_eq!(signer.signed(), 1);
            server.shutdown().await;
        }
    });
}

#[test]
fn a_failing_private_key_signer_fails_the_handshake() {
    let pki = Pki::new();
    rt::test(|| {
        let pki = pki.clone();
        async move {
            let mut signer = InProcessSigner::new(&pki.server);
            signer.fail = true;
            let identity = Identity::from_signer(&pki.server.cert, Arc::new(signer));
            let server = start_tls(ServerTlsConfig::new().identity(identity)).await;
            let c = client(server.addr, client_tls(&pki));
            assert_eq!(echo(&c).await.unwrap_err().code(), Code::Unavailable);
            server.shutdown().await;
        }
    });
}

#[test]
fn a_private_key_signer_without_algorithms_is_refused_up_front() {
    let pki = Pki::new();
    let mut signer = InProcessSigner::new(&pki.server);
    signer.algorithms.clear();
    let signer = Arc::new(signer);
    let server = Server::builder().tls_config(
        ServerTlsConfig::new().identity(Identity::from_signer(&pki.server.cert, signer.clone())),
    );
    assert!(matches!(server, Err(Error::Tls(_))));
    let client = Endpoint::from_static("https://localhost:1").tls_config(
        client_tls(&pki).identity(Identity::from_signer(&pki.client.cert, signer.clone())),
    );
    assert!(matches!(client, Err(Error::Tls(_))));
    let bad_cert = Server::builder()
        .tls_config(ServerTlsConfig::new().identity(Identity::from_signer("junk", signer)));
    assert!(matches!(bad_cert, Err(Error::Tls(_))));
}
