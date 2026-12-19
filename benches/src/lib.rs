//! Shared parts of the benchmark binaries: command-line options, latency
//! recording and the result line.
//!
//! Each framework has a server and a client binary. The client runs one
//! workload (an RPC kind, a payload size and a concurrency) against a running
//! server and prints one tab-separated result line, which
//! `benches/run.sh` turns into `benches/RESULTS.md`.
//!
//! [`qps`] is a worker for gRPC's own benchmark driver (`qps_json_driver`).

// The worker runs real processes against C++'s driver: the real runtime only.
#[cfg(not(grpc_compio_sim))]
pub mod qps;
// Used by the worker's generated protos only.
#[cfg(grpc_compio_sim)]
use prost_types as _;

use std::fmt;
use std::net::SocketAddr;
use std::str::FromStr;
use std::time::{Duration, Instant};

use hdrhistogram::Histogram;

/// The kind of call a workload makes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Rpc {
    /// One request, one response, then the next call.
    Unary,
    /// One long server stream per worker; each received message counts.
    ServerStream,
    /// One bidirectional stream per worker: send a message, wait for its
    /// echo, repeat.
    PingPong,
}

impl FromStr for Rpc {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "unary" => Ok(Rpc::Unary),
            "server-stream" => Ok(Rpc::ServerStream),
            "ping-pong" => Ok(Rpc::PingPong),
            _ => Err(format!(
                "unknown rpc {s:?} (unary, server-stream or ping-pong)"
            )),
        }
    }
}

impl fmt::Display for Rpc {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Rpc::Unary => "unary",
            Rpc::ServerStream => "server-stream",
            Rpc::PingPong => "ping-pong",
        })
    }
}

/// Command-line options shared by the servers and clients.
#[derive(Debug, Clone)]
pub struct Options {
    /// The server address.
    pub addr: SocketAddr,
    /// Server: cores (threads) to serve on. Client: cores to send from.
    pub threads: usize,
    /// The kind of call (client only).
    pub rpc: Rpc,
    /// Payload size in bytes (client only).
    pub size: usize,
    /// Calls or streams in flight at once, over all cores (client only).
    pub concurrency: usize,
    /// How long to measure, after the warm-up (client only).
    pub duration: Duration,
    /// How long to run before measuring (client only).
    pub warmup: Duration,
}

impl Options {
    /// Parses `--name value` pairs from the process arguments.
    pub fn from_args() -> Result<Self, String> {
        Self::parse(std::env::args().skip(1))
    }

    /// Parses `--name value` pairs.
    pub fn parse(args: impl IntoIterator<Item = String>) -> Result<Self, String> {
        let mut options = Options {
            addr: "127.0.0.1:50051".parse().unwrap(),
            threads: default_threads(),
            rpc: Rpc::Unary,
            size: 0,
            concurrency: 1,
            duration: Duration::from_secs(2),
            warmup: Duration::from_millis(500),
        };
        let mut args = args.into_iter();
        while let Some(name) = args.next() {
            let value = args.next().ok_or_else(|| format!("{name} needs a value"))?;
            let bad = |e: &dyn fmt::Display| format!("{name} {value:?}: {e}");
            match name.as_str() {
                "--addr" => options.addr = value.parse().map_err(|e| bad(&e))?,
                "--threads" => options.threads = value.parse().map_err(|e| bad(&e))?,
                "--rpc" => options.rpc = value.parse().map_err(|e| bad(&e))?,
                "--size" => options.size = value.parse().map_err(|e| bad(&e))?,
                "--concurrency" => options.concurrency = value.parse().map_err(|e| bad(&e))?,
                "--duration" => options.duration = secs(&value).map_err(|e| bad(&e))?,
                "--warmup" => options.warmup = secs(&value).map_err(|e| bad(&e))?,
                _ => return Err(format!("unknown option {name}")),
            }
        }
        if options.threads == 0 || options.concurrency == 0 {
            return Err("--threads and --concurrency must be at least 1".into());
        }
        Ok(options)
    }

    /// Client cores that get at least one worker.
    pub fn client_threads(&self) -> usize {
        self.threads.min(self.concurrency)
    }

    /// How many workers client core `core` runs: the concurrency spread
    /// evenly over the client cores.
    pub fn workers_on(&self, core: usize) -> usize {
        let threads = self.client_threads();
        self.concurrency / threads + usize::from(core < self.concurrency % threads)
    }
}

fn secs(value: &str) -> Result<Duration, std::num::ParseFloatError> {
    value.parse().map(Duration::from_secs_f64)
}

/// Half the CPUs: the client and server share the machine.
pub fn default_threads() -> usize {
    let cpus = std::thread::available_parallelism().map_or(1, |n| n.get());
    (cpus / 2).max(1)
}

/// The window in which a client measures: after the warm-up, until the end.
#[derive(Debug, Clone, Copy)]
pub struct Window {
    /// When measuring starts.
    pub start: Instant,
    /// When the workers stop.
    pub end: Instant,
}

impl Window {
    /// The window for `options`, starting the warm-up now.
    pub fn new(options: &Options) -> Self {
        let start = Instant::now() + options.warmup;
        Window {
            start,
            end: start + options.duration,
        }
    }

    /// Whether workers should stop.
    pub fn done(&self) -> bool {
        Instant::now() >= self.end
    }
}

/// Latencies seen by one worker or core, merged into one at the end.
#[derive(Debug, Clone)]
pub struct Recorder {
    histogram: Histogram<u64>,
    /// Calls (or stream messages) that failed.
    pub errors: u64,
}

impl Default for Recorder {
    fn default() -> Self {
        Recorder {
            // 1 ns to 60 s, 3 significant digits.
            histogram: Histogram::new_with_bounds(1, 60_000_000_000, 3).unwrap(),
            errors: 0,
        }
    }
}

impl Recorder {
    /// Records one operation that started at `start` and finished now, if
    /// it finished inside the window.
    pub fn record(&mut self, window: &Window, start: Instant) {
        let now = Instant::now();
        if now >= window.start && now < window.end {
            let nanos = now.duration_since(start).as_nanos() as u64;
            self.histogram.saturating_record(nanos.max(1));
        }
    }

    /// Counts a failed operation inside the window.
    pub fn error(&mut self, window: &Window) {
        let now = Instant::now();
        if now >= window.start && now < window.end {
            self.errors += 1;
        }
    }

    /// Adds `other`'s operations to these.
    pub fn merge(&mut self, other: &Recorder) {
        self.histogram.add(&other.histogram).unwrap();
        self.errors += other.errors;
    }

    /// The tab-separated result line for this workload.
    pub fn report(&self, framework: &str, options: &Options) -> String {
        let secs = options.duration.as_secs_f64();
        let us = |q: f64| self.histogram.value_at_quantile(q) as f64 / 1_000.0;
        format!(
            "RESULT\t{framework}\t{}\t{}\t{}\t{:.0}\t{:.1}\t{:.1}\t{:.1}\t{}",
            options.rpc,
            options.size,
            options.concurrency,
            self.histogram.len() as f64 / secs,
            us(0.5),
            us(0.99),
            us(0.999),
            self.errors,
        )
    }
}

/// Whether grpc-compio runs with adaptive HTTP/2 windows: the
/// `GRPC_COMPIO_ADAPTIVE_WINDOW=1` environment variable, for comparing
/// fixed and adaptive windows.
pub fn adaptive_window() -> bool {
    std::env::var("GRPC_COMPIO_ADAPTIVE_WINDOW").is_ok_and(|v| v == "1")
}

/// Whether grpc-compio runs every call through a layer that does nothing,
/// on the server and the client, for measuring what a layer costs:
/// `GRPC_COMPIO_BENCH_LAYER=1` for a bare layer, `=hook` for one that also
/// attaches a hook that does nothing.
pub fn bench_layer() -> Option<NoopLayer> {
    match std::env::var("GRPC_COMPIO_BENCH_LAYER").as_deref() {
        Ok("1") => Some(NoopLayer { hook: false }),
        Ok("hook") => Some(NoopLayer { hook: true }),
        _ => None,
    }
}

/// A layer that only passes calls on, and may attach a hook that does
/// nothing: see [`bench_layer`].
#[derive(Debug, Clone, Copy)]
pub struct NoopLayer {
    hook: bool,
}

struct NoopHook;

impl grpc_compio::service::CallHook for NoopHook {}

impl grpc_compio::service::Layer for NoopLayer {
    async fn call(
        &self,
        mut call: grpc_compio::server::Call,
        next: grpc_compio::service::Next<'_>,
    ) -> grpc_compio::Status {
        if self.hook {
            call.hook(NoopHook);
        }
        next.run(call).await
    }
}

impl grpc_compio::service::ClientLayer for NoopLayer {
    async fn call(
        &self,
        path: &str,
        request: grpc_compio::Request<()>,
        next: grpc_compio::service::ClientNext<'_>,
    ) -> Result<grpc_compio::client::ClientStream, grpc_compio::Status> {
        let stream = next.run(path, request).await?;
        if self.hook {
            stream.hook(NoopHook);
        }
        Ok(stream)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn parse(args: &[&str]) -> Result<Options, String> {
        Options::parse(args.iter().map(|s| s.to_string()))
    }

    #[test]
    fn parses_options() {
        let o = parse(&[
            "--rpc",
            "ping-pong",
            "--size",
            "1024",
            "--concurrency",
            "16",
            "--threads",
            "3",
            "--duration",
            "0.5",
        ])
        .unwrap();
        assert_eq!(o.rpc, Rpc::PingPong);
        assert_eq!((o.size, o.concurrency, o.threads), (1024, 16, 3));
        assert_eq!(o.duration, Duration::from_millis(500));
        assert!(parse(&["--rpc", "bidi"]).is_err());
        assert!(parse(&["--size"]).is_err());
        assert!(parse(&["--concurrency", "0"]).is_err());
    }

    #[test]
    fn spreads_workers_over_cores() {
        let o = parse(&["--threads", "3", "--concurrency", "16"]).unwrap();
        assert_eq!(o.client_threads(), 3);
        let workers: Vec<_> = (0..3).map(|c| o.workers_on(c)).collect();
        assert_eq!(workers, [6, 5, 5]);
        let o = parse(&["--threads", "8", "--concurrency", "1"]).unwrap();
        assert_eq!(o.client_threads(), 1);
        assert_eq!(o.workers_on(0), 1);
    }

    #[test]
    fn records_only_inside_the_window() {
        let now = Instant::now();
        let mut r = Recorder::default();
        let past = Window {
            start: now - Duration::from_secs(2),
            end: now - Duration::from_secs(1),
        };
        r.record(&past, now);
        r.error(&past);
        assert_eq!((r.histogram.len(), r.errors), (0, 0));
        let open = Window {
            start: now,
            end: now + Duration::from_secs(60),
        };
        r.record(&open, now);
        r.error(&open);
        assert_eq!((r.histogram.len(), r.errors), (1, 1));
    }
}
