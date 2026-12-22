//! The tonic load generator, as a baseline: a tokio multi-thread runtime
//! with one worker per slot, and one `Channel` (connection) per slot, with
//! the workers spread over them.
//!
//! ```text
//! cargo run --release -p benches --features tonic --bin tonic-client -- \
//!     --threads 4 --rpc unary --size 1024 --concurrency 16
//! ```

use std::time::Instant;

use futures_channel::mpsc;
use tonic::transport::{Channel, Endpoint};

use benches::{Options, Recorder, Rpc, Window};
use pb::bench_client::BenchClient;
use pb::{Payload, StreamRequest};

#[allow(missing_docs)]
mod pb {
    include!(concat!(env!("OUT_DIR"), "/tonic/bench.rs"));
}

/// Runs one worker until the window ends.
async fn worker(mut client: BenchClient<Channel>, options: Options, window: Window) -> Recorder {
    let mut recorder = Recorder::default();
    let payload = Payload {
        body: vec![0; options.size],
    };
    match options.rpc {
        Rpc::Unary => {
            while !window.done() {
                let start = Instant::now();
                match client.unary(payload.clone()).await {
                    Ok(_) => recorder.record(&window, start),
                    Err(_) => recorder.error(&window),
                }
            }
        }
        Rpc::ServerStream => {
            let request = StreamRequest {
                size: options.size as u32,
            };
            while !window.done() {
                let Ok(response) = client.server_stream(request).await else {
                    recorder.error(&window);
                    continue;
                };
                let mut messages = response.into_inner();
                let mut start = Instant::now();
                while !window.done() {
                    match messages.message().await {
                        Ok(Some(_)) => recorder.record(&window, start),
                        Ok(None) | Err(_) => {
                            recorder.error(&window);
                            break;
                        }
                    }
                    start = Instant::now();
                }
            }
        }
        Rpc::PingPong => {
            while !window.done() {
                // The first ping is queued before the call is awaited, as
                // the grpc-compio client does, so both measure the same.
                let (sender, requests) = mpsc::unbounded();
                let mut start = Instant::now();
                let _ = sender.unbounded_send(payload.clone());
                let Ok(response) = client.ping_pong(requests).await else {
                    recorder.error(&window);
                    continue;
                };
                let mut replies = response.into_inner();
                let mut first = true;
                while !window.done() {
                    if !std::mem::take(&mut first) {
                        start = Instant::now();
                        if sender.unbounded_send(payload.clone()).is_err() {
                            recorder.error(&window);
                            break;
                        }
                    }
                    match replies.message().await {
                        Ok(Some(_)) => recorder.record(&window, start),
                        Ok(None) | Err(_) => {
                            recorder.error(&window);
                            break;
                        }
                    }
                }
            }
        }
    }
    recorder
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let options = Options::from_args()?;
    options.h2_without_routing("tonic")?;
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(options.threads)
        .enable_all()
        .build()?;
    let recorder = runtime.block_on(async {
        let endpoint = Endpoint::from_shared(format!("http://{}", options.addr))?;
        let mut clients = Vec::new();
        for _ in 0..options.client_threads() {
            clients.push(BenchClient::new(endpoint.connect().await?));
        }
        let window = Window::new(&options);
        let workers: Vec<_> = (0..options.concurrency)
            .map(|n| {
                let client = clients[n % clients.len()].clone();
                tokio::spawn(worker(client, options.clone(), window))
            })
            .collect();
        let mut recorder = Recorder::default();
        for w in workers {
            recorder.merge(&w.await?);
        }
        Ok::<_, Box<dyn std::error::Error>>(recorder)
    })?;
    println!("{}", recorder.report("tonic", &options));
    Ok(())
}
