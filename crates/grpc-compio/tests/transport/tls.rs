//! TLS: the server's handshake, ALPN, mutual TLS and the peer's certificates.
//! Certificates are made at test time.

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
use grpc_compio::transport::{Certificate, ClientTlsConfig, Error, Identity, ServerTlsConfig};
use grpc_compio::{Code, Request, Response, Status};
use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair, PKCS_ED25519,
};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

mod client;
mod environment;
mod roots;
mod server;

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
/// bytes have the same lengths on every run.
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
