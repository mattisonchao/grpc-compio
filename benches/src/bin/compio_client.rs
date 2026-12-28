//! The grpc-compio load generator: one compio runtime per slot, with
//! `--connections` channels per slot (default 1) that the slot's workers
//! share round-robin.
//!
//! ```text
//! cargo run --release -p benches --bin compio-client -- \
//!     --addr 127.0.0.1:50051 --threads 4 --rpc unary --size 1024 --concurrency 16
//! ```
//!
//! `--transport h3` calls over HTTP/3, trusting the certificate the server
//! wrote to `--tls-dir`. With `--routing hop` or `steer`, worker `n` sends
//! every call with `bench-key: n`; `hop` uses a plain `Channel`, `steer` a
//! `SlotAwareChannel` running the server's router. With `--routing message`,
//! worker `n` puts `n` in the first 8 bytes of its payloads (at least 8
//! bytes long then) instead of a header, and the server reads it there.

use std::time::Instant;

use futures_channel::mpsc;
use grpc_compio::client::{Channel, Endpoint, GrpcService, SlotAwareChannel};
use grpc_compio::transport::{Certificate, ClientTlsConfig};
use grpc_compio::{IntoRequest, Request};

use benches::{KEY_HEADER, Options, Recorder, Routing, Rpc, Transport, Window};
use pb::bench_client::BenchClient;
use pb::{Payload, StreamRequest};

#[allow(missing_docs)]
mod pb {
    grpc_compio::include_proto!("bench");
}

/// `message` as a request, with the worker's routing key if it has one.
fn keyed<T>(message: T, key: Option<usize>) -> Request<T> {
    let mut request = message.into_request();
    if let Some(key) = key {
        request
            .metadata_mut()
            .insert(KEY_HEADER, key.to_string().parse().expect("ascii key"));
    }
    request
}

/// Runs one worker until the window ends.
async fn worker<C: GrpcService>(
    client: BenchClient<C>,
    key: Option<usize>,
    options: Options,
    window: Window,
) -> Recorder {
    let mut recorder = Recorder::default();
    let mut payload = Payload {
        body: vec![0; options.size],
    };
    // `message` routing: the key is the body's first 8 bytes, not a header.
    let key = match (options.routing, key) {
        (Routing::Message, Some(k)) => {
            if payload.body.len() < 8 {
                payload.body.resize(8, 0);
            }
            payload.body[..8].copy_from_slice(&(k as u64).to_le_bytes());
            None
        }
        (_, key) => key,
    };
    match options.rpc {
        Rpc::Unary => {
            while !window.done() {
                let start = Instant::now();
                match client.unary(keyed(payload.clone(), key)).await {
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
                let Ok(response) = client.server_stream(keyed(request, key)).await else {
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
                let Ok(response) = client.ping_pong(keyed(requests, key)).await else {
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

/// The endpoint every channel of a slot dials.
fn endpoint(options: &Options) -> Endpoint {
    let scheme = match options.transport {
        Transport::H2 => "http",
        Transport::H3 => "https",
    };
    let endpoint = Endpoint::from_shared(format!("{scheme}://{}", options.addr))
        .expect("endpoint")
        .http2_adaptive_window(benches::adaptive_window())
        .tcp_tx_zerocopy(benches::tx_zerocopy());
    match options.transport {
        Transport::H2 => endpoint,
        Transport::H3 => {
            let cert = std::fs::read_to_string(options.cert_path())
                .unwrap_or_else(|e| panic!("{}: {e}", options.cert_path().display()));
            endpoint
                .http3(true)
                .tls_config(ClientTlsConfig::new().ca_certificate(Certificate::from_pem(cert)))
                .expect("client TLS config")
        }
    }
}

/// Runs `workers` on `clients`, round-robin, and merges what they saw.
async fn run_workers<C: GrpcService + Clone + 'static>(
    clients: Vec<BenchClient<C>>,
    slot: usize,
    options: &Options,
    window: Window,
) -> Recorder {
    let first = options.first_worker_on(slot);
    let keyed = options.routing != Routing::None;
    let workers: Vec<_> = (0..options.workers_on(slot))
        .map(|w| {
            let client = clients[w % clients.len()].clone();
            let key = keyed.then_some(first + w);
            compio::runtime::spawn(worker(client, key, options.clone(), window))
        })
        .collect();
    let mut recorder = Recorder::default();
    for w in workers {
        recorder.merge(&w.await.expect("worker panicked"));
    }
    recorder
}

/// Runs the workers of one slot on its channels.
async fn slot(slot: usize, options: Options, window: Window) -> Recorder {
    let endpoint = endpoint(&options);
    if options.routing == Routing::Steer {
        let clients = (0..options.connections)
            .map(|_| {
                let mut channel =
                    SlotAwareChannel::new(endpoint.clone()).route_by(benches::key_router);
                if let Some(interceptor) = benches::bench_interceptor() {
                    channel = channel.interceptor(interceptor);
                }
                BenchClient::new(channel)
            })
            .collect();
        return run_workers(clients, slot, &options, window).await;
    }
    let mut clients = Vec::with_capacity(options.connections);
    for _ in 0..options.connections {
        let mut channel: Channel = endpoint.connect().await.expect("connect");
        if let Some(interceptor) = benches::bench_interceptor() {
            channel = channel.interceptor(interceptor);
        }
        clients.push(BenchClient::new(channel));
    }
    run_workers(clients, slot, &options, window).await
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let options = Options::from_args()?;
    let window = Window::new(&options);
    let slots: Vec<_> = (0..options.client_threads())
        .map(|n| {
            let options = options.clone();
            std::thread::Builder::new()
                .name(format!("client-{n}"))
                .spawn(move || {
                    let runtime = compio::runtime::Runtime::new().expect("compio runtime");
                    runtime.block_on(slot(n, options, window))
                })
        })
        .collect::<Result<_, _>>()?;
    let mut recorder = Recorder::default();
    for c in slots {
        recorder.merge(&c.join().expect("client slot panicked"));
    }
    println!("{}", recorder.report("grpc-compio", &options));
    Ok(())
}
