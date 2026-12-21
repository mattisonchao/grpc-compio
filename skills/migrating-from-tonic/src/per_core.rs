//! Serving on every core.
//!
//! tonic serves on a multi-threaded tokio runtime: one `serve`, one
//! service value shared by every worker thread (so `Send + Sync`, with
//! `Arc` and locks for its state), and calls that move between threads.
//! grpc-compio runs one compio runtime per core instead. A factory builds
//! each core's services on that core, every core listens on the same port
//! (`SO_REUSEPORT`), and a connection and its calls stay on the core that
//! accepted it.
//!
//! | tonic | grpc-compio |
//! |---|---|
//! | `#[tokio::main] async fn main()` | `#[compio::main] async fn main()` for one core; `PerCore::serve` or `PerCore::start` for all |
//! | `Server::builder().add_service(svc).serve(addr)` | `PerCore::new(cores).serve(addr, \|core\| Server::builder().add_service(..))` |
//! | state in `Arc<Mutex<..>>` | per-core state in `Cell`/`RefCell`; what every core shares in an `Arc`, made outside the factory |
//! | one `Channel`, cloned into every task | one `Channel` per core (it is `!Send`), or `CoreAwareChannel` |

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use grpc_compio::client::Endpoint;
use grpc_compio::server::{PerCore, Server};

use crate::echo::EchoService;
use crate::pb::EchoRequest;
use crate::pb::echo_client::EchoClient;
use crate::pb::echo_server::EchoServer;

/// Serves the echo service on two cores, calls it over a few connections,
/// and shuts down.
///
/// # Errors
///
/// If the server can't start, or a call fails.
pub async fn run() -> crate::Result {
    // Shared by every core: made once, outside the factory, and `Sync`.
    let cores_started = Arc::new(AtomicUsize::new(0));
    let started = Arc::clone(&cores_started);

    // The factory runs on each core and builds that core's services, so
    // `EchoService` (a `Cell` inside) never crosses threads.
    let server = PerCore::new(2)
        .start("127.0.0.1:0".parse()?, move |_core| {
            started.fetch_add(1, Ordering::Relaxed);
            Server::builder().add_service(EchoServer::new(EchoService::default()))
        })
        .await?;
    let addr = server.local_addr().ok_or("the cores share one port")?;
    // `start` returns once every core listens; a core may still be running
    // its factory then, so don't count the cores here.

    // Each `Endpoint::connect` makes its own connection, which the kernel
    // gives to one of the cores.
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

    // Graceful: every core stops accepting, finishes its calls and ends.
    server.shutdown();
    server.wait().await?;
    // Once every core has ended, each one ran the factory exactly once.
    assert_eq!(cores_started.load(Ordering::Relaxed), 2);
    Ok(())
}
