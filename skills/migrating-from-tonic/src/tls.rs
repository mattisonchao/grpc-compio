//! Mutual TLS: the server checks the client's certificate, and the handler
//! reads it.
//!
//! | tonic | grpc-compio |
//! |---|---|
//! | features `tls-ring` (+ `tls-native-roots`, `tls-webpki-roots`) | features `tls` (+ `tls-webpki-roots`) |
//! | `tonic::transport::{Certificate, Identity, ServerTlsConfig, ClientTlsConfig}` | `grpc_compio::transport::{..}`, the same names |
//! | `Server::builder().tls_config(cfg)?` | the same |
//! | `Endpoint::tls_config(cfg)?` | the same |
//! | `request.peer_certs()` (`Arc<Vec<CertificateDer>>`) | the same |
//!
//! The certificates are made here with rcgen; a real program reads PEM
//! files (`Identity::from_pem(std::fs::read("server.pem")?, ..)`).

use grpc_compio::client::Endpoint;
use grpc_compio::server::Server;
use grpc_compio::transport::{Certificate, ClientTlsConfig, Identity, ServerTlsConfig};
use grpc_compio::{Request, Response, Status};
use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair, PKCS_ED25519};

use crate::pb::echo_client::EchoClient;
use crate::pb::echo_server::{Echo, EchoServer};
use crate::pb::{EchoRequest, EchoResponse};
use crate::serve::with_server;

/// A certificate and its key, in PEM.
struct Pem {
    cert: String,
    key: String,
}

/// A CA, and a server and a client certificate it signed.
///
/// Ed25519 keys sign with a fixed size, so a handshake has the same bytes
/// on every run and compio-sim replays a seed exactly.
struct Pki {
    ca: String,
    server: Pem,
    client: Pem,
}

impl Pki {
    fn new() -> crate::Result<Pki> {
        let mut params = CertificateParams::new(Vec::<String>::new())?;
        params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = CertifiedIssuer::self_signed(params, KeyPair::generate_for(&PKCS_ED25519)?)?;
        let leaf = |names: &[&str]| -> crate::Result<Pem> {
            let key = KeyPair::generate_for(&PKCS_ED25519)?;
            let names = names.iter().map(|n| n.to_string()).collect::<Vec<_>>();
            let cert = CertificateParams::new(names)?.signed_by(&key, &ca)?;
            Ok(Pem {
                cert: cert.pem(),
                key: key.serialize_pem(),
            })
        };
        Ok(Pki {
            server: leaf(&["localhost"])?,
            client: leaf(&["client.example"])?,
            ca: ca.pem(),
        })
    }
}

/// Answers with the size of the client's certificate chain.
struct WhoAmI;

impl Echo for WhoAmI {
    async fn unary_echo(
        &self,
        request: Request<EchoRequest>,
    ) -> Result<Response<EchoResponse>, Status> {
        let Some(chain) = request.peer_certs() else {
            return Err(Status::unauthenticated("a client certificate is required"));
        };
        let message = format!("{} certificate(s)", chain.len());
        Ok(Response::new(EchoResponse { message }))
    }

    // `generate_default_stubs` would answer UNIMPLEMENTED for these; written
    // out here to keep the example's build settings plain.
    type ServerStreamingEchoStream = futures_util::stream::Empty<Result<EchoResponse, Status>>;

    async fn server_streaming_echo(
        &self,
        _: Request<EchoRequest>,
    ) -> Result<Response<Self::ServerStreamingEchoStream>, Status> {
        Err(Status::unimplemented("unary only"))
    }

    async fn client_streaming_echo(
        &self,
        _: Request<grpc_compio::codec::Streaming<EchoRequest>>,
    ) -> Result<Response<EchoResponse>, Status> {
        Err(Status::unimplemented("unary only"))
    }

    type BidirectionalStreamingEchoStream =
        futures_util::stream::Empty<Result<EchoResponse, Status>>;

    async fn bidirectional_streaming_echo(
        &self,
        _: Request<grpc_compio::codec::Streaming<EchoRequest>>,
    ) -> Result<Response<Self::BidirectionalStreamingEchoStream>, Status> {
        Err(Status::unimplemented("unary only"))
    }
}

/// Serves over mutual TLS and calls with and without a client certificate.
///
/// # Errors
///
/// If the certificates can't be made, or a call answers something else.
pub async fn run() -> crate::Result {
    let pki = Pki::new()?;
    let server_tls = ServerTlsConfig::new()
        .identity(Identity::from_pem(&pki.server.cert, &pki.server.key))
        .client_ca_root(Certificate::from_pem(&pki.ca));
    let router = Server::builder()
        .tls_config(server_tls)?
        .add_service(EchoServer::new(WhoAmI));

    let ca = pki.ca.clone();
    let client_identity = Identity::from_pem(&pki.client.cert, &pki.client.key);
    with_server(router, |addr| async move {
        // The address is an IP; the certificate is for `localhost`.
        let trust = || {
            ClientTlsConfig::new()
                .ca_certificate(Certificate::from_pem(&ca))
                .domain_name("localhost")
        };
        let uri = format!("https://{addr}");

        let channel = Endpoint::from_shared(uri.clone())?
            .tls_config(trust().identity(client_identity))?
            .connect()
            .await?;
        let reply = EchoClient::new(channel)
            .unary_echo(EchoRequest::default())
            .await?;
        assert_eq!(reply.into_inner().message, "1 certificate(s)");

        // Without a certificate, the server refuses the handshake.
        let channel = Endpoint::from_shared(uri)?
            .tls_config(trust())?
            .connect_lazy();
        let refused = EchoClient::new(channel)
            .unary_echo(EchoRequest::default())
            .await;
        assert!(refused.is_err(), "{refused:?}");
        crate::Result::Ok(())
    })
    .await?
}
