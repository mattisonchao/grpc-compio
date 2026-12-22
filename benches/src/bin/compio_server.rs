//! The grpc-compio benchmark server: `PerSlot::serve`, one compio runtime per
//! slot, each with its own listener on the same port (`SO_REUSEPORT`).
//!
//! ```text
//! cargo run --release -p benches --bin compio-server -- --addr 127.0.0.1:50051 --threads 4
//! ```
//!
//! `--transport h3` serves HTTP/3 as well as h2 (`PerSlot` with `Server::http3(true)`),
//! with a new self-signed certificate written to `--tls-dir` for the client.
//! `--routing hop` or `steer` routes each call by its `bench-key` header to
//! the key's owner slot (key `k` on slot `k % threads`); the two differ only
//! in the client. `--routing bridge` sends every call across a bridge
//! (`Server::bridge`) to a second server, of one slot, on the next port.

use futures_util::stream::{self, LocalBoxStream, StreamExt};
use grpc_compio::codec::Streaming;
use grpc_compio::routing::{Route, RouteRequest, Slot};
use grpc_compio::server::{PerSlot, PerSlotServer, Router, Server, ServerBridge, SlotPlacement};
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

/// The router of one slot.
fn router(
    slot: Slot,
    options: &Options,
    tls: Option<&ServerTlsConfig>,
    bridge: &ServerBridge,
) -> Router {
    let mut server = Server::builder()
        .listen(options.addr)
        .http2_adaptive_window(benches::adaptive_window())
        .tcp_tx_zerocopy(benches::tx_zerocopy());
    match options.routing {
        Routing::None => {}
        Routing::Hop | Routing::Steer => {
            server = server
                .slot(&slot)
                .route_by(ModuloPlacement(slot.count()), benches::key_router);
        }
        Routing::Bridge => {
            server = server
                .slot(&slot)
                .route_by(ModuloPlacement(slot.count()), |_: &RouteRequest| {
                    Route::Bridge
                })
                .bridge(bridge);
        }
    }
    if let Some(tls) = tls {
        server = server
            .http3(true)
            .tls_config(tls.clone())
            .expect("server TLS config");
    }
    if let Some(layer) = benches::bench_layer() {
        server = server.layer(layer);
    }
    server.add_service(BenchServer::new(BenchService))
}

/// The CPU placement of the slots, from `GRPC_COMPIO_BENCH_CPU_PLACEMENT`:
/// `unpinned` (or unset), `spread`, `pack`, or a CPU list such as `2,3,4,5`.
fn slot_placement() -> Result<SlotPlacement, Box<dyn std::error::Error>> {
    let Ok(value) = std::env::var("GRPC_COMPIO_BENCH_CPU_PLACEMENT") else {
        return Ok(SlotPlacement::Unpinned);
    };
    Ok(match value.as_str() {
        "" | "unpinned" => SlotPlacement::Unpinned,
        "spread" => SlotPlacement::Spread,
        "pack" => SlotPlacement::Pack,
        list => SlotPlacement::Explicit(
            list.split(',')
                .map(str::parse::<usize>)
                .collect::<Result<_, _>>()?,
        ),
    })
}

/// The far end of `--routing bridge`'s bridge: one slot on the port after
/// `--addr`'s, serving the same service.
fn bridged_end(
    options: &Options,
    bridge: &ServerBridge,
) -> Result<PerSlotServer, Box<dyn std::error::Error>> {
    if options.transport != Transport::H2 {
        return Err("--routing bridge runs on h2 only: an HTTP/3 call can't cross a bridge".into());
    }
    let mut addr = options.addr;
    addr.set_port(addr.port() + 1);
    let bridge = bridge.clone();
    Ok(PerSlot::new(1).serve(move |_slot| {
        [Server::builder()
            .listen(addr)
            .bridge(&bridge)
            .add_service(BenchServer::new(BenchService))]
    })?)
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let options = Options::from_args()?;
    let bridge = ServerBridge::new().label("bench");
    let far_end = match options.routing {
        Routing::Bridge => Some(bridged_end(&options, &bridge)?),
        _ => None,
    };
    let per_slot = PerSlot::new(options.threads).slot_placement(slot_placement()?);
    let server = match options.transport {
        Transport::H2 => {
            let o = options.clone();
            per_slot.serve(move |slot| [router(slot, &o, None, &bridge)])?
        }
        Transport::H3 => {
            let tls = certificate(&options)?;
            let o = options.clone();
            per_slot.serve(move |slot| [router(slot, &o, Some(&tls), &bridge)])?
        }
    };
    eprintln!(
        "grpc-compio benchmark server on {} with {} slots ({}, routing {}, CPUs {:?})",
        options.addr,
        options.threads,
        options.transport,
        options.routing,
        server.cpus()
    );
    server.join()?;
    if let Some(far_end) = far_end {
        far_end.shutdown();
        far_end.join()?;
    }
    Ok(())
}
