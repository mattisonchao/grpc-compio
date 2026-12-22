//! `e2e-control-plane`: a small xDS management server for the scenarios.
//!
//! ```text
//! e2e-control-plane --scenario FILE [--addr 127.0.0.1:0]
//! ```
//!
//! It serves the scenario's resources (JSON, see
//! `grpc_compio_xds::control_plane::Scenario`) over ADS, prints
//! `LISTENING <addr>`, and runs until stdin closes.

use std::io::Read;
use std::io::Write;
use std::net::SocketAddr;

use grpc_compio::server::Listener;
use grpc_compio::server::ListenerOptions;
use grpc_compio::server::Server;
use grpc_compio_e2e::flags::Flags;
use grpc_compio_xds::control_plane::AdsServer;
use grpc_compio_xds::control_plane::Scenario;
use grpc_compio_xds::control_plane::Store;

/// Completes once stdin closes, read on a thread.
async fn stdin_closed() {
    let (tx, rx) = futures_channel::oneshot::channel::<()>();
    std::thread::spawn(move || {
        let _ = std::io::stdin().lock().read_to_end(&mut Vec::new());
        let _ = tx.send(());
    });
    let _ = rx.await;
}

async fn run(flags: &Flags) -> Result<(), Box<dyn std::error::Error>> {
    let addr: SocketAddr = flags.parse_or("addr", "127.0.0.1:0".parse()?)?;
    let scenario = Scenario::from_json(&std::fs::read_to_string(flags.need("scenario")?)?)?;
    let listener = Listener::bind(addr, ListenerOptions::new()).await?;
    println!("LISTENING {}", listener.local_addr()?);
    let _ = std::io::stdout().flush();
    Server::builder()
        .listener(listener)
        .add_service(AdsServer::new(Store::from_scenario(&scenario)))
        .serve_with_shutdown(stdin_closed())
        .await?;
    Ok(())
}

#[compio::main]
async fn main() {
    if let Err(error) = run(&Flags::from_env()).await {
        eprintln!("e2e-control-plane: {error}");
        std::process::exit(1);
    }
}
