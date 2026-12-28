//! The grpc-compio benchmark server: `Slots`, one compio runtime per slot,
//! each with its own listener on the same port (`SO_REUSEPORT`).
//!
//! ```text
//! cargo run --release -p benches --bin compio-server -- --addr 127.0.0.1:50051 --threads 4
//! ```
//!
//! `--transport h3` serves HTTP/3 as well as h2 (`Server::http3(true)`),
//! with a new self-signed certificate written to `--tls-dir` for the client.
//! `--routing hop` or `steer` routes each call by its `bench-key` header to
//! the key's owner slot (key `k` on slot `k % threads`); the two differ only
//! in the client. `--routing bridge` sends every call across a bridge
//! (`Server::bridge`) to a second server, of one slot, on the next port.
//! `--routing forward` forwards every call (`Server::remote_calls`) to such
//! a second server over plain h2 on the loopback. When the second server can't
//! start, nothing is served: every call would fail.

use futures_util::stream::{self, LocalBoxStream, StreamExt};
use grpc_compio::codec::Streaming;
use grpc_compio::routing::{Lookup, Placement, RemoteTarget, Route, RouteKey, RouteRequest};
use grpc_compio::server::{
    Cpus, RemoteCalls, Router, Server, ServerBridge, Slot, SlotContext, SlotHandle, Slots,
};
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
    slot: &SlotContext,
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
            server = server.route_by(ModuloPlacement(slot.count()), benches::key_router);
        }
        Routing::Message => {
            server = server.route_by(ModuloPlacement(slot.count()), benches::message_router);
        }
        Routing::Bridge => {
            server = server
                .route(|_: &RouteRequest| Route::Bridge)
                .bridge(bridge);
        }
        Routing::Forward => {
            let far = RemoteTarget::new(far_addr(options).to_string().parse().expect("an address"));
            server = server
                .route_by(Elsewhere(far), benches::key_router)
                .remote_calls(RemoteCalls::Forward);
        }
    }
    if let Some(tls) = tls {
        server = server
            .http3(true)
            .tls_config(tls.clone())
            .expect("server TLS config");
    }
    if let Some(interceptor) = benches::bench_interceptor() {
        server = server.interceptor(interceptor);
    }
    server.add_service(BenchServer::new(BenchService))
}

/// The CPUs of the slots, from `GRPC_COMPIO_BENCH_CPU_PLACEMENT`:
/// `unpinned` (or unset), `spread`, `pack`, or a CPU list such as `2,3,4,5`.
fn cpus() -> Result<Cpus, Box<dyn std::error::Error>> {
    let Ok(value) = std::env::var("GRPC_COMPIO_BENCH_CPU_PLACEMENT") else {
        return Ok(Cpus::Any);
    };
    Ok(match value.as_str() {
        "" | "unpinned" => Cpus::Any,
        "spread" => Cpus::Spread,
        "pack" => Cpus::Pack,
        list => Cpus::List(
            list.split(',')
                .map(str::parse::<usize>)
                .collect::<Result<_, _>>()?,
        ),
    })
}

/// Says the far end owns every key (`--routing forward`).
#[derive(Clone)]
struct Elsewhere(RemoteTarget);

impl Placement for Elsewhere {
    fn lookup(&self, _key: RouteKey) -> Lookup {
        Lookup::Remote(self.0.clone())
    }
}

/// The far end's address: the port after `--addr`'s.
fn far_addr(options: &Options) -> std::net::SocketAddr {
    let mut addr = options.addr;
    addr.set_port(addr.port() + 1);
    addr
}

/// The far end of `--routing bridge`'s bridge, or of `--routing forward`'s
/// forwarded calls: one slot on the port after `--addr`'s, serving the same
/// service. Bridged calls reach it across the bridge, over any transport;
/// forwarded ones on its port, over h2.
fn far_end(options: &Options, bridge: &ServerBridge) -> SlotHandle {
    let addr = far_addr(options);
    let bridge = (options.routing == Routing::Bridge).then(|| bridge.clone());
    Slot::new("far")
        .add_server(move |_slot| {
            let mut server = Server::builder().listen(addr);
            if let Some(bridge) = &bridge {
                server = server.bridge(bridge);
            }
            server.add_service(BenchServer::new(BenchService))
        })
        .serve()
}

#[compio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let options = Options::from_args()?;
    let bridge = ServerBridge::new().label("bench");
    let far_end = match options.routing {
        Routing::Bridge | Routing::Forward => {
            let far_end = far_end(&options, &bridge);
            far_end.ready().await?;
            Some(far_end)
        }
        _ => None,
    };
    let tls = match options.transport {
        Transport::H2 => None,
        Transport::H3 => Some(certificate(&options)?),
    };
    let of_slots = options.clone();
    let slots = Slots::new("bench", options.threads)
        .cpus(cpus()?)
        .add_server(move |slot| router(&slot, &of_slots, tls.as_ref(), &bridge))
        .serve();
    slots.ready().await?;
    let on: Vec<Option<usize>> = slots.stats().slots().map(|slot| slot.cpu).collect();
    eprintln!(
        "grpc-compio benchmark server on {} with {} slots ({}, routing {}, CPUs {on:?})",
        options.addr, options.threads, options.transport, options.routing,
    );
    slots.await?;
    if let Some(far_end) = far_end {
        far_end.shutdown();
        far_end.await?;
    }
    Ok(())
}
