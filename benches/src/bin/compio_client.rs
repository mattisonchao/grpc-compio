//! The grpc-compio load generator: one compio runtime and one `Channel` per
//! core, with the workers of that core sharing its channel.
//!
//! ```text
//! cargo run --release -p benches --bin compio-client -- \
//!     --addr 127.0.0.1:50051 --threads 4 --rpc unary --size 1024 --concurrency 16
//! ```

use std::time::Instant;

use futures_channel::mpsc;
use grpc_compio::client::{Channel, Endpoint};

use benches::{Options, Recorder, Rpc, Window};
use pb::bench_client::BenchClient;
use pb::{Payload, StreamRequest};

#[allow(missing_docs)]
mod pb {
    grpc_compio::include_proto!("bench");
}

/// Runs one worker until the window ends.
async fn worker(client: BenchClient<Channel>, options: Options, window: Window) -> Recorder {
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
                // The first ping is queued before the call is awaited, so
                // its round trip includes opening the stream; the tonic
                // client does the same.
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

/// Runs the workers of one core on one channel.
async fn core(core: usize, options: Options, window: Window) -> Recorder {
    let endpoint = Endpoint::from_shared(format!("http://{}", options.addr))
        .expect("endpoint")
        .http2_adaptive_window(benches::adaptive_window());
    let mut channel = endpoint.connect().await.expect("connect");
    if let Some(layer) = benches::bench_layer() {
        channel = channel.layer(layer);
    }
    let client = BenchClient::new(channel);
    let workers: Vec<_> = (0..options.workers_on(core))
        .map(|_| compio::runtime::spawn(worker(client.clone(), options.clone(), window)))
        .collect();
    let mut recorder = Recorder::default();
    for w in workers {
        recorder.merge(&w.await.expect("worker panicked"));
    }
    recorder
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let options = Options::from_args()?;
    let window = Window::new(&options);
    let cores: Vec<_> = (0..options.client_threads())
        .map(|n| {
            let options = options.clone();
            std::thread::Builder::new()
                .name(format!("client-{n}"))
                .spawn(move || {
                    let runtime = compio::runtime::Runtime::new().expect("compio runtime");
                    runtime.block_on(core(n, options, window))
                })
        })
        .collect::<Result<_, _>>()?;
    let mut recorder = Recorder::default();
    for c in cores {
        recorder.merge(&c.join().expect("client core panicked"));
    }
    println!("{}", recorder.report("grpc-compio", &options));
    Ok(())
}
