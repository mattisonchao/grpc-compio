//! `--slots=N`: the test service on `N` slots of one port, every call
//! routed by its first request message (`Route::ReadMessage`), so stock
//! clients of other gRPC implementations run their test cases through the
//! read, the hand-off between slots and the replay to the handler.
//!
//! The key is a hash of the whole first message, so a client's calls spread
//! over the slots, and each runs on the slot `hash % N`. A call without a
//! message runs where it arrives. Every call's start is logged to stderr
//! with the slot that ran it and whether it was handed off.

#[allow(clippy::wildcard_imports)]
use super::*;

use grpc_compio::routing::{Lookup, Placement, Route, RouteKey, RouteRequest, SlotId};
use grpc_compio::server::Slots;
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};

/// Key `k` lives on slot `k % slots`.
#[derive(Clone)]
struct Modulo(u32);

impl Placement for Modulo {
    fn lookup(&self, key: RouteKey) -> Lookup {
        Lookup::Slot(SlotId::new((key.get() % u64::from(self.0)) as u32))
    }
}

/// Reads the first message, and keys the call by its hash.
fn by_message(req: &RouteRequest<'_>) -> Route {
    match req.message() {
        None => Route::ReadMessage,
        Some(_) if req.message_missing() => Route::Here,
        Some(message) => Route::Key(RouteKey::from_bytes(message)),
    }
}

/// Logs where each call ran.
struct Where(u32);

struct Quiet;

impl CallSpan for Quiet {
    fn on_end(self, _status: &Status, _elapsed: Duration) {}
}

impl CallObserver for Where {
    type Span = Quiet;

    fn on_start(&self, call: &CallInfo<'_>) -> Quiet {
        eprintln!(
            "call {} on slot {} handed_off={}",
            call.path(),
            self.0,
            call.is_handed_off()
        );
        Quiet
    }
}

/// Serves the test service on `slots` slots of `port` until stopped.
pub(super) async fn serve(
    slots: usize,
    port: u16,
    hostname: String,
    default_behavior: Option<String>,
) -> Result<(), Box<dyn std::error::Error>> {
    let addr: SocketAddr = format!("[::]:{port}").parse()?;
    eprintln!("grpc-compio interop server listening on {addr}, {slots} slots routed by message");
    let server_metrics = ServerMetricRecorder::new();
    let handle = Slots::new("interop", slots)
        .add_server(move |slot| {
            let interop = Interop {
                hostname: hostname.clone(),
                default_behavior: default_behavior.clone(),
                server_metrics: server_metrics.clone(),
                oob: Rc::default(),
            };
            let behavior = RpcBehavior {
                hostname: hostname.clone(),
                default: default_behavior.clone(),
            };
            Server::builder()
                .listen(addr)
                .observer(Where(slot.id().get()))
                .route_by(Modulo(slot.count()), by_message)
                .add_service(WithCompression(TestServiceServer::new(interop), behavior))
        })
        .serve();
    handle.await?;
    Ok(())
}
