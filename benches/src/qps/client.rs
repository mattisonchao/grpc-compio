//! The benchmark client: `client_channels` channels spread over threads
//! (one compio runtime each), each with `outstanding_rpcs_per_channel` call
//! loops, closed-loop or Poisson, unary or ping-pong streaming. Each thread
//! records latencies into its own histogram, read at the driver's marks.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use futures_channel::mpsc;
use futures_util::StreamExt;
use grpc_compio::client::{Channel, Endpoint};
use grpc_compio::{Status, rt};

use super::histogram::Histogram;
use super::pb::benchmark_service_client::BenchmarkServiceClient;
use super::pb::load_params::Load;
use super::pb::payload_config::Payload as PayloadKind;
use super::pb::{ClientConfig, ClientStats, Payload, RequestResultCount, RpcType, SimpleRequest};
use super::{Times, cores};

/// What one thread records.
struct Recorded {
    latencies: Histogram,
    /// Calls by status code.
    codes: BTreeMap<i32, i64>,
}

/// How each call loop paces its calls.
#[derive(Debug, Clone, Copy)]
enum Pace {
    /// The next call starts when the last ends.
    ClosedLoop,
    /// Calls start at exponentially distributed intervals of this mean.
    Poisson(f64),
}

/// The workload of one call loop.
#[derive(Debug, Clone, Copy)]
struct Work {
    rpc: RpcType,
    request_size: i32,
    response_size: i32,
    messages_per_stream: i32,
    pace: Pace,
}

/// A running benchmark client.
pub struct BenchClient {
    stop: Arc<AtomicBool>,
    threads: Vec<thread::JoinHandle<()>>,
    recorded: Vec<Arc<Mutex<Recorded>>>,
    since: Times,
}

impl BenchClient {
    /// Starts the load `config` describes.
    pub fn start(config: &ClientConfig) -> Result<BenchClient, Status> {
        if config.security_params.is_some() {
            return Err(Status::unimplemented(
                "TLS benchmark clients are not supported",
            ));
        }
        let rpc = RpcType::try_from(config.rpc_type)
            .map_err(|_| Status::invalid_argument("unknown rpc_type"))?;
        if !matches!(rpc, RpcType::Unary | RpcType::Streaming) {
            return Err(Status::unimplemented(format!(
                "rpc_type {rpc:?} is not supported (UNARY and STREAMING are)"
            )));
        }
        let (request_size, response_size) = match config
            .payload_config
            .as_ref()
            .and_then(|p| p.payload.as_ref())
        {
            Some(PayloadKind::SimpleParams(p)) => (p.req_size, p.resp_size),
            None => (0, 0),
            Some(_) => {
                return Err(Status::unimplemented(
                    "only simple_params payloads are supported",
                ));
            }
        };
        if config.server_targets.is_empty() {
            return Err(Status::invalid_argument("no server_targets"));
        }
        let channels = config.client_channels.max(1) as usize;
        let per_channel = config.outstanding_rpcs_per_channel.max(1) as usize;
        let threads = match config.async_client_threads {
            n if n > 0 => n as usize,
            _ => cores(),
        }
        .min(channels);
        let loops = (channels * per_channel) as f64;
        let pace = match config.load_params.as_ref().and_then(|l| l.load.as_ref()) {
            Some(Load::Poisson(p)) if p.offered_load > 0.0 => Pace::Poisson(loops / p.offered_load),
            _ => Pace::ClosedLoop,
        };
        let work = Work {
            rpc,
            request_size,
            response_size,
            messages_per_stream: config.messages_per_stream,
            pace,
        };
        let stop = Arc::new(AtomicBool::new(false));
        let mut recorded = Vec::new();
        let mut handles = Vec::new();
        for t in 0..threads {
            let targets: Vec<String> = (0..channels)
                .filter(|c| c % threads == t)
                .map(|c| config.server_targets[c % config.server_targets.len()].clone())
                .collect();
            let mine = Arc::new(Mutex::new(Recorded {
                latencies: Histogram::new(config.histogram_params.as_ref()),
                codes: BTreeMap::new(),
            }));
            recorded.push(mine.clone());
            let stop = stop.clone();
            let handle = thread::Builder::new()
                .name(format!("qps-client-{t}"))
                .spawn(move || {
                    let runtime = compio::runtime::Runtime::new().expect("compio runtime");
                    runtime.block_on(run_thread(targets, per_channel, work, mine, stop));
                })
                .map_err(|e| Status::internal(format!("can't start a client thread: {e}")))?;
            handles.push(handle);
        }
        Ok(BenchClient {
            stop,
            threads: handles,
            recorded,
            since: Times::now(),
        })
    }

    /// The statistics since the start or the last reset; `reset` starts a
    /// new period.
    pub fn mark(&mut self, reset: bool) -> ClientStats {
        let (elapsed, user, system) = self.since.since();
        let mut latencies: Option<Histogram> = None;
        let mut codes = BTreeMap::new();
        for recorded in &self.recorded {
            let mut r = recorded.lock().unwrap_or_else(|e| e.into_inner());
            match &mut latencies {
                Some(h) => h.merge(&r.latencies),
                None => latencies = Some(r.latencies.clone()),
            }
            for (code, n) in &r.codes {
                *codes.entry(*code).or_insert(0) += n;
            }
            if reset {
                r.latencies.reset();
                r.codes.clear();
            }
        }
        if reset {
            self.since = Times::now();
        }
        ClientStats {
            latencies: latencies.map(|h| h.to_proto()),
            time_elapsed: elapsed,
            time_user: user,
            time_system: system,
            request_results: codes
                .into_iter()
                .map(|(status_code, count)| RequestResultCount { status_code, count })
                .collect(),
            cq_poll_count: 0,
        }
    }
}

impl Drop for BenchClient {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let threads = std::mem::take(&mut self.threads);
        // The loops end with their call in flight; don't block the worker.
        thread::spawn(move || {
            for t in threads {
                let _ = t.join();
            }
        });
    }
}

async fn run_thread(
    targets: Vec<String>,
    per_channel: usize,
    work: Work,
    recorded: Arc<Mutex<Recorded>>,
    stop: Arc<AtomicBool>,
) {
    let mut loops = Vec::new();
    for target in targets {
        let uri = if target.contains("://") {
            target
        } else {
            format!("http://{target}")
        };
        let Ok(endpoint) = Endpoint::from_shared(uri) else {
            continue;
        };
        let client = BenchmarkServiceClient::new(endpoint.connect_lazy());
        for _ in 0..per_channel {
            let client = client.clone();
            let recorded = recorded.clone();
            let stop = stop.clone();
            loops.push(rt::spawn(call_loop(client, work, recorded, stop)));
        }
    }
    for l in loops {
        let _ = l.await;
    }
}

fn request(work: &Work) -> SimpleRequest {
    SimpleRequest {
        response_size: work.response_size,
        payload: Some(Payload {
            r#type: 0,
            body: vec![0; work.request_size.max(0) as usize],
        }),
        ..Default::default()
    }
}

/// An exponentially distributed interval of mean `mean` seconds.
fn exponential(mean: f64) -> Duration {
    let u = (rt::random_u64() >> 11) as f64 / (1u64 << 53) as f64;
    Duration::from_secs_f64(-mean * (1.0 - u).ln())
}

fn record(recorded: &Mutex<Recorded>, started: Instant, code: i32) {
    let ns = started.elapsed().as_nanos() as f64;
    let mut r = recorded.lock().unwrap_or_else(|e| e.into_inner());
    r.latencies.add(ns);
    *r.codes.entry(code).or_insert(0) += 1;
}

async fn call_loop(
    client: BenchmarkServiceClient<Channel>,
    work: Work,
    recorded: Arc<Mutex<Recorded>>,
    stop: Arc<AtomicBool>,
) {
    let mut next = Instant::now();
    // A ping-pong stream: requests go in through `send`, responses come
    // out of `responses`; it is reopened after `messages_per_stream`.
    let mut stream: Option<(
        mpsc::UnboundedSender<SimpleRequest>,
        grpc_compio::codec::Streaming<_>,
        i32,
    )> = None;
    while !stop.load(Ordering::Relaxed) {
        if let Pace::Poisson(mean) = work.pace {
            next += exponential(mean);
            rt::sleep_until(next).await;
        }
        let started = Instant::now();
        match work.rpc {
            RpcType::Unary => {
                let code = match client.unary_call(request(&work)).await {
                    Ok(_) => 0,
                    Err(status) => status.code() as i32,
                };
                record(&recorded, started, code);
            }
            _ => {
                // A new stream gets its first request queued before it opens:
                // servers may hold the response headers until they answer it.
                let queued = if stream.is_none() {
                    let (send, requests) = mpsc::unbounded();
                    let _ = send.unbounded_send(request(&work));
                    match client.streaming_call(requests).await {
                        Ok(response) => stream = Some((send, response.into_inner(), 0)),
                        Err(status) => {
                            record(&recorded, started, status.code() as i32);
                            continue;
                        }
                    }
                    true
                } else {
                    false
                };
                let (send, responses, sent) = stream.as_mut().expect("opened above");
                let code = if !queued && send.unbounded_send(request(&work)).is_err() {
                    Status::unavailable("stream closed").code() as i32
                } else {
                    match responses.next().await {
                        Some(Ok(_)) => 0,
                        Some(Err(status)) => status.code() as i32,
                        None => Status::unavailable("stream ended").code() as i32,
                    }
                };
                record(&recorded, started, code);
                *sent += 1;
                if code != 0 || (work.messages_per_stream > 0 && *sent >= work.messages_per_stream)
                {
                    stream = None;
                }
            }
        }
    }
}
