//! TLS at its edges: a TLS 1.2 handshake under a server name check of the
//! client's own, and `SSLKEYLOGFILE` unset or naming a file that can't be
//! opened. On compio and on compio-sim.

use crate::certs;
use crate::common;
use crate::events::capture;

use std::sync::Arc;

use common::*;
use grpc_compio::client::{Endpoint, Grpc as Client};
use grpc_compio::codec::ProstCodec;
use grpc_compio::rt;
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::transport::{ClientTlsConfig, SanMatchers, ServerTlsConfig};
use grpc_compio::{Request, Response, Status};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

#[derive(Clone, PartialEq, prost::Message)]
struct Num {
    #[prost(int64, tag = "1")]
    value: i64,
}

/// Echoes `/t.Svc/Echo`.
struct Svc;

impl NamedService for Svc {
    const NAME: &'static str = "t.Svc";
}

impl Service for Svc {
    async fn call(&self, call: Call) -> Status {
        Grpc::new(ProstCodec::<Num, Num>::default())
            .unary(
                call,
                |req| async move { Ok(Response::new(req.into_inner())) },
            )
            .await
    }
}

async fn echo(endpoint: Endpoint, value: i64) -> Result<i64, Status> {
    Client::new(endpoint.connect_lazy())
        .unary(
            Request::new(Num { value }),
            "/t.Svc/Echo",
            ProstCodec::<Num, Num>::default(),
        )
        .await
        .map(|response| response.into_inner().value)
}

/// rustls's ring provider, as grpc-compio uses (deprecated in rustls 0.23.48).
#[allow(deprecated)]
fn ring() -> Arc<rustls::crypto::CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// A server config that speaks TLS 1.2 only.
fn tls12_server(pki: &certs::Pki) -> Arc<rustls::ServerConfig> {
    let cert = CertificateDer::from_pem_slice(pki.cert.as_bytes()).unwrap();
    let key = PrivateKeyDer::from_pem_slice(pki.key.as_bytes()).unwrap();
    let config = rustls::ServerConfig::builder_with_provider(ring())
        .with_protocol_versions(&[&rustls::version::TLS12])
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert], key)
        .unwrap();
    Arc::new(config)
}

/// A TLS 1.2 server's handshake signature is checked by the client's
/// verifier when a server name check replaces the host name check.
#[test]
fn a_tls12_server_passes_a_server_name_check() {
    let pki = certs::Pki::new();
    rt::test(|| {
        let server_tls = ServerTlsConfig::from_rustls(tls12_server(&pki));
        let client_tls = pki.client().server_name_check(SanMatchers::default());
        async move {
            let server = start(Svc, Server::builder().tls_config(server_tls).unwrap()).await;
            let endpoint = Endpoint::from_shared(format!("https://{}", server.addr))
                .unwrap()
                .tls_config(client_tls)
                .unwrap();
            assert_eq!(echo(endpoint, 12).await.unwrap(), 12);
            server.shutdown().await;
        }
    });
}

// --- SSLKEYLOGFILE ------------------------------------------------------------
//
// The environment is the process's, so these run in a child process of this
// test binary with it set.

/// Set in the child: its test runs only there.
const CHILD: &str = "GRPC_COMPIO_TEST_KEY_LOG_CHILD";

/// Runs the test `name` of this module in a child process, with
/// `SSLKEYLOGFILE` set to `key_log` or unset.
fn run_child(name: &str, key_log: Option<&std::path::Path>) {
    let module = module_path!().split_once("::").map_or("", |(_, m)| m);
    let mut command = std::process::Command::new(std::env::current_exe().unwrap());
    command
        .args([&format!("{module}::{name}"), "--exact", "--nocapture"])
        .env(CHILD, "1")
        .env_remove("SSLKEYLOGFILE");
    if let Some(path) = key_log {
        command.env("SSLKEYLOGFILE", path);
    }
    let output = command.output().unwrap();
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

/// `use_key_log` without `SSLKEYLOGFILE`, or with one naming a file that
/// can't be opened, builds and serves without a key log; the second says
/// why with a warning.
#[test]
fn a_key_log_from_the_environment_is_optional() {
    run_child("key_log_child", None);
    let missing = std::env::temp_dir()
        .join(format!("grpc-compio-no-such-dir-{}", std::process::id()))
        .join("keys.log");
    run_child("key_log_child", Some(&missing));
}

#[test]
fn key_log_child() {
    if std::env::var_os(CHILD).is_none() {
        return;
    }
    let set = std::env::var_os("SSLKEYLOGFILE");
    let pki = certs::Pki::new();
    let ((), events) = capture(|_| {
        rt::test(|| {
            let server_tls = pki.server().use_key_log();
            let client_tls: ClientTlsConfig = pki.client().use_key_log();
            async move {
                let server = start(Svc, Server::builder().tls_config(server_tls).unwrap()).await;
                let endpoint = Endpoint::from_shared(format!("https://{}", server.addr))
                    .unwrap()
                    .tls_config(client_tls)
                    .unwrap();
                assert_eq!(echo(endpoint, 7).await.unwrap(), 7);
                server.shutdown().await;
            }
        });
    });
    if let Some(path) = set {
        assert!(!std::path::Path::new(&path).exists());
        assert!(
            !crate::events::RUNTIME_EVENTS
                || events.logged(&["cannot open the SSLKEYLOGFILE file", "keys.log"]),
            "{:?}",
            events.lines()
        );
    } else {
        assert!(!events.logged(&["SSLKEYLOGFILE"]), "{:?}", events.lines());
    }
}
