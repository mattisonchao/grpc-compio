//! The grpc-compio benchmark server: `serve_per_core`, one compio runtime per
//! core, each with its own listener on the same port (`SO_REUSEPORT`).
//!
//! ```text
//! cargo run --release -p benches --bin compio-server -- --addr 127.0.0.1:50051 --threads 4
//! ```
//!
//! `--transport h3` serves HTTP/3 as well as h2 (`serve_per_core_http3`),
//! with a new self-signed certificate written to `--tls-dir` for the client.
//! `--routing hop` or `steer` routes each call by its `bench-key` header to
//! the key's owner core (key `k` on core `k % threads`); the two differ only
//! in the client.

use futures_util::stream::{self, LocalBoxStream, StreamExt};
use grpc_compio::codec::Streaming;
use grpc_compio::routing::Core;
use grpc_compio::server::{Router, Server, serve_per_core, serve_per_core_http3};
use grpc_compio::transport::{Identity, ServerTlsConfig};
use grpc_compio::{Request, Response, Status};

use benches::{ModuloPlacement, Options, Routing, Transport};
use pb::bench_server::{Bench, BenchServer};
use pb::{Payload, StreamRequest};

#[allow(missing_docs)]
mod pb {
    grpc_compio::include_proto!("bench");
}

struct BenchService;

impl Bench for BenchService {
    async fn unary(&self, request: Request<Payload>) -> Result<Response<Payload>, Status> {
        Ok(Response::new(request.into_inner()))
    }

    type ServerStreamStream = stream::RepeatWith<Box<dyn FnMut() -> Result<Payload, Status>>>;

    async fn server_stream(
        &self,
        request: Request<StreamRequest>,
    ) -> Result<Response<Self::ServerStreamStream>, Status> {
        let payload = Payload {
            body: vec![0; request.into_inner().size as usize],
        };
        let next: Box<dyn FnMut() -> Result<Payload, Status>> =
            Box::new(move || Ok(payload.clone()));
        Ok(Response::new(stream::repeat_with(next)))
    }

    type PingPongStream = LocalBoxStream<'static, Result<Payload, Status>>;

    async fn ping_pong(
        &self,
        request: Request<Streaming<Payload>>,
    ) -> Result<Response<Self::PingPongStream>, Status> {
        Ok(Response::new(request.into_inner().boxed_local()))
    }
}

/// A new self-signed certificate for `localhost` and `127.0.0.1`, written
/// where the client reads it.
fn certificate(options: &Options) -> Result<ServerTlsConfig, Box<dyn std::error::Error>> {
    let rcgen::CertifiedKey { cert, signing_key } =
        rcgen::generate_simple_self_signed(vec!["localhost".into(), "127.0.0.1".into()])?;
    let cert = cert.pem();
    std::fs::create_dir_all(&options.tls_dir)?;
    std::fs::write(options.cert_path(), &cert)?;
    Ok(ServerTlsConfig::new().identity(Identity::from_pem(cert, signing_key.serialize_pem())))
}

/// The router of one core.
fn router(core: Core, options: &Options, tls: Option<&ServerTlsConfig>) -> Router {
    let mut server = Server::builder()
        .http2_adaptive_window(benches::adaptive_window())
        .tcp_tx_zerocopy(benches::tx_zerocopy());
    if options.routing != Routing::None {
        server = server
            .core(&core)
            .route_by(ModuloPlacement(core.count()), benches::key_router);
    }
    if let Some(tls) = tls {
        server = server.tls_config(tls.clone()).expect("server TLS config");
    }
    if let Some(layer) = benches::bench_layer() {
        server = server.layer(layer);
    }
    server.add_service(BenchServer::new(BenchService))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let options = Options::from_args()?;
    let server = match options.transport {
        Transport::H2 => {
            let o = options.clone();
            serve_per_core(options.threads, options.addr, move |core| {
                router(core, &o, None)
            })?
        }
        Transport::H3 => {
            let tls = certificate(&options)?;
            let o = options.clone();
            serve_per_core_http3(options.threads, options.addr, move |core| {
                router(core, &o, Some(&tls))
            })?
        }
    };
    eprintln!(
        "grpc-compio benchmark server on {} with {} cores ({}, routing {})",
        options.addr, options.threads, options.transport, options.routing
    );
    server.join()?;
    Ok(())
}
