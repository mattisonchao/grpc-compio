//! Security over TLS: composite credentials (TLS with call credentials),
//! authorization by principal, and certificates replaced at runtime under load.
//! Certificates are made at test time.

use crate::common;

use std::cell::Cell;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use common::*;
use grpc_compio::authz::AuthorizationPolicy;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::credentials::{AuthType, BearerToken, ChannelCredentials, SecurityLevel};
use grpc_compio::rt;
use grpc_compio::server::Server;
use grpc_compio::server::{Call, Grpc, NamedService, Service};
use grpc_compio::transport::{
    Certificate, CertificateStore, ClientTlsConfig, Identity, KeyMaterial, PemFileWatcher,
    ServerTlsConfig,
};
use grpc_compio::{Code, Request, Response, Status};
use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, DnType, IsCa, KeyPair, PKCS_ED25519,
    SanType,
};
use rustls::pki_types::CertificateDer;
use rustls::pki_types::pem::PemObject;

mod per_endpoint;
mod principals;
mod reloading;
mod rustls_configs;

// --- Certificates -----------------------------------------------------------

/// A certificate and its key, in PEM.
#[derive(Clone)]
struct Pem {
    cert: String,
    key: String,
}

impl Pem {
    fn identity(&self) -> Identity {
        Identity::from_pem(&self.cert, &self.key)
    }

    fn der(&self) -> Vec<u8> {
        CertificateDer::from_pem_slice(self.cert.as_bytes())
            .unwrap()
            .to_vec()
    }
}

/// A CA and what it signed: a server certificate, and client certificates
/// with SPIFFE IDs. Ed25519 keys, so handshakes replay exactly by seed.
#[derive(Clone)]
struct Pki {
    ca: String,
    server: Pem,
    admin: Pem,
    user: Pem,
}

fn key() -> KeyPair {
    KeyPair::generate_for(&PKCS_ED25519).unwrap()
}

fn leaf(ca: &CertifiedIssuer<'static, KeyPair>, dns: &[&str], uri: Option<&str>, cn: &str) -> Pem {
    let mut params =
        CertificateParams::new(dns.iter().map(|n| n.to_string()).collect::<Vec<_>>()).unwrap();
    if let Some(uri) = uri {
        params
            .subject_alt_names
            .push(SanType::URI(uri.try_into().unwrap()));
    }
    params.distinguished_name.push(DnType::CommonName, cn);
    let key = key();
    let cert = params.signed_by(&key, ca).unwrap();
    Pem {
        cert: cert.pem(),
        key: key.serialize_pem(),
    }
}

impl Pki {
    fn new() -> Pki {
        static NEXT: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(0);
        let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let mut params = CertificateParams::new(Vec::<String>::new()).unwrap();
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(DnType::CommonName, format!("test CA {n}"));
        let ca = CertifiedIssuer::self_signed(params, key()).unwrap();
        Pki {
            ca: ca.pem(),
            server: leaf(&ca, &["localhost", "127.0.0.1"], None, "server"),
            admin: leaf(&ca, &[], Some("spiffe://test.example/admin"), "admin"),
            user: leaf(&ca, &[], Some("spiffe://test.example/user"), "user"),
        }
    }

    fn ca(&self) -> Certificate {
        Certificate::from_pem(&self.ca)
    }
}

// --- The service ------------------------------------------------------------

#[derive(Clone, PartialEq, prost::Message)]
struct Reply {
    /// `<auth type>/<security level>`.
    #[prost(string, tag = "1")]
    auth: String,
    /// The `authorization` metadata.
    #[prost(string, repeated, tag = "2")]
    authorization: Vec<String>,
    /// The client's leaf certificate, DER; empty without one.
    #[prost(bytes = "vec", tag = "3")]
    peer_cert: Vec<u8>,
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
                let auth = req.auth_info().unwrap();
                let auth = match (auth.auth_type(), auth.security_level()) {
                    (AuthType::Tls, SecurityLevel::PrivacyAndIntegrity) => "tls/privacy",
                    (AuthType::Insecure, SecurityLevel::NoSecurity) => "insecure/none",
                    other => panic!("unexpected security: {other:?}"),
                };
                let authorization = req
                    .metadata()
                    .get_all("authorization")
                    .iter()
                    .map(|v| v.to_str().unwrap().to_owned())
                    .collect();
                let peer_cert = req
                    .peer_certs()
                    .and_then(|chain| chain.first().map(|c| c.to_vec()))
                    .unwrap_or_default();
                Ok(Response::new(Reply {
                    auth: auth.to_owned(),
                    authorization,
                    peer_cert,
                }))
            })
            .await
    }
}

fn endpoint(addr: SocketAddr) -> Endpoint {
    Endpoint::from_shared(format!("https://{addr}")).unwrap()
}

fn tls_channel(addr: SocketAddr, tls: ClientTlsConfig) -> Channel {
    endpoint(addr).tls_config(tls).unwrap().connect_lazy()
}

async fn whoami(channel: Channel) -> Result<Reply, Status> {
    Client::new(channel)
        .unary(Request::new(Empty {}), "/test.Whoami/Get", Codec::default())
        .await
        .map(Response::into_inner)
}

async fn call(channel: Channel, path: &str) -> Code {
    match Client::new(channel)
        .unary(Request::new(Empty {}), path, Codec::default())
        .await
    {
        Ok(_) => Code::Ok,
        Err(status) => status.code(),
    }
}
