//! Serving on every slot.
//!
//! tonic serves on a multi-threaded tokio runtime: one `serve`, one
//! service value shared by every worker thread (so `Send + Sync`, with
//! `Arc` and locks for its state), and calls that move between threads.
//! grpc-compio runs one compio runtime per slot instead. A factory builds
//! each slot's services on that slot, every slot listens on the same port
//! (`SO_REUSEPORT`), and a connection and its calls stay on the slot that
//! accepted it.
//!
//! | tonic | grpc-compio |
//! |---|---|
//! | `#[tokio::main] async fn main()` | `#[compio::main] async fn main()` for one slot; `PerSlot::serve` or `PerSlot::start` for all |
//! | `Server::builder().listen(addr).add_service(svc).serve()` | `PerSlot::new(slots).serve(move \|slot\| [Server::builder().listen(addr).add_service(..)])` |
//! | state in `Arc<Mutex<..>>` | per-slot state in `Cell`/`RefCell`; what every slot shares in an `Arc`, made outside the factory |
//! | one `Channel`, cloned into every task | one `Channel` per slot (it is `!Send`), or `SlotAwareChannel` |

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use grpc_compio::client::Endpoint;
use grpc_compio::server::{PerSlot, Server};

use crate::echo::EchoService;
use crate::pb::EchoRequest;
use crate::pb::echo_client::EchoClient;
use crate::pb::echo_server::EchoServer;

/// Serves the echo service on two slots, calls it over a few connections,
/// and shuts down.
///
/// # Errors
///
/// If the server can't start, or a call fails.
pub async fn run() -> crate::Result {
    // Shared by every slot: made once, outside the factory, and `Sync`.
    let slots_started = Arc::new(AtomicUsize::new(0));
    let started = Arc::clone(&slots_started);

    // The factory runs on each slot and builds that slot's servers, so
    // `EchoService` (a `Cell` inside) never crosses threads.
    let addr = "127.0.0.1:0".parse()?;
    let server = PerSlot::new(2)
        .start(move |_slot| {
            started.fetch_add(1, Ordering::Relaxed);
            [Server::builder()
                .listen(addr)
                .add_service(EchoServer::new(EchoService::default()))]
        })
        .await?;
    let addr = server.local_addr().ok_or("the slots share one port")?;
    // `start` returns once every slot has run its factory and is ready.

    // Each `Endpoint::connect` makes its own connection, which the kernel
    // gives to one of the slots.
    for n in 0..4 {
        let channel = Endpoint::from_shared(format!("http://{addr}"))?
            .connect()
            .await?;
        let message = format!("call {n}");
        let reply = EchoClient::new(channel)
            .unary_echo(EchoRequest {
                message: message.clone(),
            })
            .await?;
        assert_eq!(reply.into_inner().message, message);
    }

    // Graceful: every slot stops accepting, finishes its calls and ends.
    server.shutdown();
    server.wait().await?;
    // Once every slot has ended, each one ran the factory exactly once.
    assert_eq!(slots_started.load(Ordering::Relaxed), 2);
    Ok(())
}
