//! `e2e-server`: the e2e service on every slot of one port, as a deployed
//! grpc-compio server runs.
//!
//! ```text
//! e2e-server [--addr 127.0.0.1:0] [--slots 2] [--name NAME]
//!            [--tls-dir DIR] [--http3] [--route]
//! ```
//!
//! - `--tls-dir DIR`: TLS with `DIR/cert.pem` and `DIR/key.pem`.
//! - `--http3`: HTTP/3 too, on the same port (needs `--tls-dir`), with
//!   connection-ID steering.
//! - `--route`: slot routing by the `shard-id` header, shard `k` owned by
//!   slot `k % slots`.
//!
//! It prints `LISTENING <addr>` once every slot listens. A `shutdown` line
//! on stdin, or stdin closing, starts a graceful shutdown (`SHUTTING-DOWN`);
//! it prints `STOPPED` and exits 0 once every call has ended.

use std::io::BufRead;
use std::io::Write;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;
use std::time::Duration;

use futures_util::stream::LocalBoxStream;
use futures_util::stream::StreamExt;
use grpc_compio::codec::Streaming;
use grpc_compio::routing::Lookup;
use grpc_compio::routing::Placement;
use grpc_compio::routing::Route;
use grpc_compio::routing::RouteKey;
use grpc_compio::routing::RouteRequest;
use grpc_compio::routing::Slot;
use grpc_compio::routing::SlotId;
use grpc_compio::server::Router;
use grpc_compio::server::Server;
use grpc_compio::server::{PerSlot, PerSlotServer};
use grpc_compio::service::CallInfo;
use grpc_compio::service::CallObserver;
use grpc_compio::service::CallSpan;
use grpc_compio::transport::Identity;
use grpc_compio::transport::ServerTlsConfig;
use grpc_compio::{Request, Response, Status};
use grpc_compio_e2e::flags::Flags;
use grpc_compio_e2e::pb::echo_server::{Echo, EchoServer};
use grpc_compio_e2e::pb::{Msg, StatsReply, StatsRequest, StreamRequest, Summary};

/// The server's counters, summed over its slots. Atomics: every slot's
/// observer adds to them, and `Stats` reads them from any slot.
#[derive(Default)]
struct Counters {
    calls: AtomicU64,
    hops: AtomicU64,
}

/// Counts every call, and the calls an owner slot ran for another slot.
#[derive(Clone)]
struct Count(Arc<Counters>);

/// A span that does nothing at the end of a call.
struct Untracked;

impl CallSpan for Untracked {
    fn on_end(self, _status: &Status, _elapsed: Duration) {}
}

impl CallObserver for Count {
    type Span = Untracked;

    fn on_start(&self, call: &CallInfo<'_>) -> Untracked {
        self.0.calls.fetch_add(1, Ordering::Relaxed);
        if call.is_handed_off() {
            self.0.hops.fetch_add(1, Ordering::Relaxed);
        }
        Untracked
    }
}

/// The e2e service on one slot.
struct EchoService {
    slot: u32,
    name: String,
    counters: Arc<Counters>,
}

impl EchoService {
    fn msg(&self, body: Vec<u8>) -> Msg {
        Msg {
            body,
            slot: self.slot,
            server: self.name.clone(),
        }
    }
}

impl Echo for EchoService {
    async fn unary(&self, request: Request<Msg>) -> Result<Response<Msg>, Status> {
        Ok(Response::new(self.msg(request.into_inner().body)))
    }

    type ServerStreamStream = LocalBoxStream<'static, Result<Msg, Status>>;

    async fn server_stream(
        &self,
        request: Request<StreamRequest>,
    ) -> Result<Response<Self::ServerStreamStream>, Status> {
        let request = request.into_inner();
        let template = self.msg(vec![7; request.size as usize]);
        let interval = Duration::from_millis(u64::from(request.interval_ms));
        let messages = futures_util::stream::unfold(0, move |sent| {
            let template = template.clone();
            async move {
                if sent == request.count {
                    return None;
                }
                if sent > 0 && !interval.is_zero() {
                    compio::time::sleep(interval).await;
                }
                Some((Ok(template), sent + 1))
            }
        });
        Ok(Response::new(messages.boxed_local()))
    }

    async fn client_stream(
        &self,
        request: Request<Streaming<Msg>>,
    ) -> Result<Response<Summary>, Status> {
        let mut messages = request.into_inner();
        let mut summary = Summary::default();
        while let Some(msg) = messages.message().await? {
            summary.messages += 1;
            summary.bytes += msg.body.len() as u64;
        }
        Ok(Response::new(summary))
    }

    type BidiStream = LocalBoxStream<'static, Result<Msg, Status>>;

    async fn bidi(
        &self,
        request: Request<Streaming<Msg>>,
    ) -> Result<Response<Self::BidiStream>, Status> {
        let (slot, name) = (self.slot, self.name.clone());
        let replies = request.into_inner().map(move |msg| {
            let msg = msg?;
            Ok(Msg {
                body: msg.body,
                slot,
                server: name.clone(),
            })
        });
        Ok(Response::new(replies.boxed_local()))
    }

    async fn stats(&self, _: Request<StatsRequest>) -> Result<Response<StatsReply>, Status> {
        Ok(Response::new(StatsReply {
            calls: self.counters.calls.load(Ordering::Relaxed),
            hops: self.counters.hops.load(Ordering::Relaxed),
        }))
    }
}

/// The router: the key is the `shard-id` header; calls without one run
/// where they arrive.
fn by_shard(req: &RouteRequest<'_>) -> Route {
    let metadata = req.metadata();
    match metadata.get("shard-id").map(|v| v.to_str()) {
        None => Route::Here,
        Some(Ok(id)) => match id.parse::<u64>() {
            Ok(id) => Route::Key(RouteKey::from(id)),
            Err(_) => Route::Reject(Status::invalid_argument("shard-id is not a number")),
        },
        Some(Err(_)) => Route::Reject(Status::invalid_argument("shard-id is not text")),
    }
}

/// Shard `k` lives on slot `k % slots`.
#[derive(Clone)]
struct Modulo(u32);

impl Placement for Modulo {
    fn lookup(&self, key: RouteKey) -> Lookup {
        let slot = key.get() % u64::from(self.0);
        Lookup::Slot(SlotId::new(
            u32::try_from(slot).expect("below the slot count"),
        ))
    }
}

/// What every slot serves.
#[derive(Clone)]
struct Settings {
    /// The address every slot listens on.
    addr: SocketAddr,
    /// Serves HTTP/3 too.
    http3: bool,
    name: String,
    tls: Option<ServerTlsConfig>,
    route: bool,
    counters: Arc<Counters>,
}

fn router(settings: &Settings, slot: Slot) -> Router {
    let mut server = Server::builder()
        .listen(settings.addr)
        .http3(settings.http3)
        .observer(Count(settings.counters.clone()));
    if let Some(tls) = &settings.tls {
        server = server
            .tls_config(tls.clone())
            .expect("the identity parsed at startup");
    }
    if settings.route {
        server = server.slot(&slot).route_by(Modulo(slot.count()), by_shard);
    }
    server.add_service(EchoServer::new(EchoService {
        slot: slot.id().get(),
        name: settings.name.clone(),
        counters: settings.counters.clone(),
    }))
}

fn start(flags: &Flags) -> Result<PerSlotServer, Box<dyn std::error::Error>> {
    let addr: SocketAddr = flags.parse_or("addr", "127.0.0.1:0".parse()?)?;
    let slots: usize = flags.parse_or("slots", 2)?;
    let tls = match flags.get("tls-dir") {
        None => None,
        Some(dir) => {
            let dir = std::path::Path::new(dir);
            let identity = Identity::from_pem(
                std::fs::read(dir.join("cert.pem"))?,
                std::fs::read(dir.join("key.pem"))?,
            );
            let tls = ServerTlsConfig::new().identity(identity);
            // Fail here, not on a slot, if the identity doesn't parse.
            Server::builder().tls_config(tls.clone())?;
            Some(tls)
        }
    };
    let http3 = flags.has("http3");
    if http3 && flags.get("tls-dir").is_none() {
        return Err("--http3 needs --tls-dir".into());
    }
    let settings = Settings {
        addr,
        http3,
        name: flags.get("name").unwrap_or("e2e").to_owned(),
        route: flags.has("route"),
        tls,
        counters: Arc::default(),
    };
    Ok(PerSlot::new(slots).serve(move |slot: Slot| [router(&settings, slot)])?)
}

fn main() {
    let flags = Flags::from_env();
    let server = match start(&flags) {
        Ok(server) => server,
        Err(error) => {
            eprintln!("e2e-server: {error}");
            std::process::exit(1);
        }
    };
    let addr = server
        .local_addr()
        .expect("PerSlot::serve binds the address");
    println!("LISTENING {addr}");
    let _ = std::io::stdout().flush();
    for line in std::io::stdin().lock().lines() {
        match line {
            Ok(line) if line.trim() == "shutdown" => break,
            Ok(_) => {}
            Err(_) => break,
        }
    }
    println!("SHUTTING-DOWN");
    let _ = std::io::stdout().flush();
    server.shutdown();
    match server.join() {
        Ok(()) => println!("STOPPED"),
        Err(error) => {
            eprintln!("e2e-server: {error}");
            std::process::exit(1);
        }
    }
}
