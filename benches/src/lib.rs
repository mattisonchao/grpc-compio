//! Shared parts of the benchmark binaries: command-line options, latency
//! recording and the result line.
//!
//! Each framework has a server and a client binary. The client runs one
//! workload (an RPC kind, a payload size and a concurrency) against a running
//! server and prints one tab-separated result line, which
//! `benches/run.sh` turns into `benches/RESULTS.md`.
//!
//! [`qps`] is a worker for gRPC's own benchmark driver (`qps_json_driver`).
//! [`compare`] turns paired runs of two builds into a regression verdict
//! (`benches/regress.sh`).

pub mod compare;
// The worker runs real processes against C++'s driver: the real runtime only.
pub mod qps;
// Used by the worker's generated protos only.

use std::fmt;
use std::net::SocketAddr;
use std::path::PathBuf;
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

/// The protocol a workload runs on.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    /// HTTP/2 over TCP, in cleartext.
    H2,
    /// HTTP/3 over QUIC (TLS 1.3, with a self-signed certificate).
    H3,
}

impl FromStr for Transport {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "h2" => Ok(Transport::H2),
            "h3" => Ok(Transport::H3),
            _ => Err(format!("unknown transport {s:?} (h2 or h3)")),
        }
    }
}

impl fmt::Display for Transport {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Transport::H2 => "h2",
            Transport::H3 => "h3",
        })
    }
}

/// How calls find their core (grpc-compio only; see `grpc_compio::routing`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Routing {
    /// No core routing: each call runs on the core that accepted its
    /// connection.
    None,
    /// The server routes each call by its `bench-key` to the key's owner
    /// core, and a plain client sends it wherever its connection landed, so
    /// most calls hop between server cores.
    Hop,
    /// The same server, with a `CoreAwareChannel` client that steers each
    /// key's calls to its owner core: no hops once the channel has learned
    /// where each key lives.
    Steer,
}

impl FromStr for Routing {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        match s {
            "none" => Ok(Routing::None),
            "hop" => Ok(Routing::Hop),
            "steer" => Ok(Routing::Steer),
            _ => Err(format!("unknown routing {s:?} (none, hop or steer)")),
        }
    }
}

impl fmt::Display for Routing {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Routing::None => "none",
            Routing::Hop => "hop",
            Routing::Steer => "steer",
        })
    }
}

/// The metadata key that carries a call's routing key.
pub const KEY_HEADER: &str = "bench-key";

/// The core-routing router the benchmark server and the steering client
/// share: the `bench-key` header's number is the key; a call without one
/// runs where it arrived.
pub fn key_router(
    _path: &str,
    metadata: &grpc_compio::metadata::MetadataMap,
) -> grpc_compio::routing::Route {
    use grpc_compio::routing::{Route, RouteKey};
    match metadata
        .get(KEY_HEADER)
        .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
    {
        Some(key) => Route::Key(RouteKey::from(key)),
        None => Route::Here,
    }
}

/// Key `k` lives on core `k % cores`.
#[derive(Debug, Clone, Copy)]
pub struct ModuloPlacement(pub u32);

impl grpc_compio::routing::Placement for ModuloPlacement {
    fn lookup(&self, key: grpc_compio::routing::RouteKey) -> grpc_compio::routing::Lookup {
        use grpc_compio::routing::{CoreId, Lookup};
        Lookup::Core(CoreId::new((key.get() % u64::from(self.0)) as u32))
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
    /// HTTP/2 or HTTP/3 (grpc-compio only).
    pub transport: Transport,
    /// Core routing (grpc-compio only).
    pub routing: Routing,
    /// Client: connections per client core (default 1). More connections
    /// show the server's memory per connection.
    pub connections: usize,
    /// Where the HTTP/3 server writes its certificate (`cert.pem`) and the
    /// client reads it.
    pub tls_dir: PathBuf,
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
            transport: Transport::H2,
            routing: Routing::None,
            connections: 1,
            tls_dir: std::env::temp_dir().join("grpc-compio-bench-tls"),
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
                "--transport" => options.transport = value.parse().map_err(|e| bad(&e))?,
                "--routing" => options.routing = value.parse().map_err(|e| bad(&e))?,
                "--connections" => options.connections = value.parse().map_err(|e| bad(&e))?,
                "--tls-dir" => options.tls_dir = value.into(),
                _ => return Err(format!("unknown option {name}")),
            }
        }
        if options.threads == 0 || options.concurrency == 0 || options.connections == 0 {
            return Err("--threads, --concurrency and --connections must be at least 1".into());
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

    /// The first worker of client core `core`, counting over all cores: a
    /// worker's number is also its routing key, so keys spread evenly over
    /// the server cores.
    pub fn first_worker_on(&self, core: usize) -> usize {
        (0..core).map(|c| self.workers_on(c)).sum()
    }

    /// Fails unless these are the h2 options without core routing, for
    /// `framework`'s binaries, which have neither.
    pub fn h2_without_routing(&self, framework: &str) -> Result<(), String> {
        if self.transport != Transport::H2 || self.routing != Routing::None {
            return Err(format!(
                "{framework} runs h2 without core routing only (got {} with routing {})",
                self.transport, self.routing
            ));
        }
        Ok(())
    }

    /// The certificate file of the HTTP/3 server.
    pub fn cert_path(&self) -> PathBuf {
        self.tls_dir.join("cert.pem")
    }

    /// The workload's name in result lines: the RPC kind, with the
    /// transport and routing when they aren't the defaults.
    pub fn workload(&self) -> String {
        let mut name = self.rpc.to_string();
        if self.transport != Transport::H2 {
            name = format!("{name}/{}", self.transport);
        }
        if self.routing != Routing::None {
            name = format!("{name}/{}", self.routing);
        }
        name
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
            options.workload(),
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

/// The zero-copy threshold grpc-compio runs with, on both ends: the
/// `GRPC_COMPIO_TX_ZEROCOPY=<bytes>` environment variable (unset or not a
/// number: off), for comparing sends with and without `SEND_ZC`.
pub fn tx_zerocopy() -> Option<usize> {
    std::env::var("GRPC_COMPIO_TX_ZEROCOPY").ok()?.parse().ok()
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
        assert!(parse(&["--connections", "0"]).is_err());
        assert!(parse(&["--bogus", "1"]).is_err());
        assert_eq!(
            (o.transport, o.routing, o.connections),
            (Transport::H2, Routing::None, 1)
        );
        assert_eq!(o.workload(), "ping-pong");
    }

    #[test]
    fn parses_transport_and_routing() {
        let o = parse(&[
            "--transport",
            "h3",
            "--routing",
            "steer",
            "--connections",
            "4",
            "--tls-dir",
            "/x",
        ])
        .unwrap();
        assert_eq!(
            (o.transport, o.routing, o.connections),
            (Transport::H3, Routing::Steer, 4)
        );
        assert_eq!(o.cert_path(), PathBuf::from("/x/cert.pem"));
        assert_eq!(o.workload(), "unary/h3/steer");
        assert!(o.h2_without_routing("tonic").is_err());
        assert!(parse(&[]).unwrap().h2_without_routing("tonic").is_ok());
        assert_eq!(
            parse(&["--routing", "hop"]).unwrap().workload(),
            "unary/hop"
        );
        assert_eq!(
            parse(&["--routing", "none"]).unwrap().routing,
            Routing::None
        );
        assert_eq!(
            parse(&["--transport", "h2"]).unwrap().transport,
            Transport::H2
        );
        assert!(parse(&["--transport", "h1"]).is_err());
        assert!(parse(&["--routing", "x"]).is_err());
        for s in ["unary", "server-stream", "ping-pong"] {
            assert_eq!(s.parse::<Rpc>().unwrap().to_string(), s);
        }
    }

    #[test]
    fn routes_by_the_key_header() {
        use grpc_compio::metadata::MetadataMap;
        use grpc_compio::routing::{Lookup, Placement, Route, RouteKey};
        let mut metadata = MetadataMap::new();
        assert!(matches!(key_router("/p", &metadata), Route::Here));
        metadata.insert(KEY_HEADER, "7".parse().unwrap());
        assert!(matches!(key_router("/p", &metadata), Route::Key(k) if k.get() == 7));
        metadata.insert(KEY_HEADER, "x".parse().unwrap());
        assert!(matches!(key_router("/p", &metadata), Route::Here));
        match ModuloPlacement(3).lookup(RouteKey::from(7)) {
            Lookup::Core(core) => assert_eq!(core.get(), 1),
            _ => panic!("modulo placement always names a core"),
        }
    }

    #[test]
    fn spreads_workers_over_cores() {
        let o = parse(&["--threads", "3", "--concurrency", "16"]).unwrap();
        assert_eq!(o.client_threads(), 3);
        let workers: Vec<_> = (0..3).map(|c| o.workers_on(c)).collect();
        assert_eq!(workers, [6, 5, 5]);
        let firsts: Vec<_> = (0..3).map(|c| o.first_worker_on(c)).collect();
        assert_eq!(firsts, [0, 6, 11]);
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
