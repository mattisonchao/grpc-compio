//! `e2e-client`: calls an `e2e-server` (or, through xDS, several) and checks
//! what comes back. It prints `OK ...` and exits 0 when every check passed,
//! and exits 1 with the reason on stderr otherwise.
//!
//! ```text
//! e2e-client smoke    --target URL [--tls-ca FILE] [--http3] [--calls N]
//! e2e-client routing  --target URL --slots N [--keys K] [--tls-ca FILE] [--http3]
//! e2e-client steering --target URL --slots N [--keys K] [--tls-ca FILE] [--http3]
//! e2e-client shutdown-stream --target URL [--stream bidi|server] [--tls-ca FILE] [--http3]
//! e2e-client xds      --target xds:///NAME --expect A,B [--calls N]
//! e2e-client soak     --target URL --slots N --duration-secs S [--interval-secs I]
//!                     [--workers W] [--rate R] [--steer] [--tls-ca FILE] [--http3]
//! ```
//!
//! - `smoke`: unary calls, then one call of each streaming shape.
//! - `routing`: a plain channel against a `--route` server: each key's call
//!   runs on slot `key % slots` and carries the `compio-owner-slot` hint.
//! - `steering`: a `SlotAwareChannel` against a `--route` server: once each
//!   key's steered connection is up, its calls land on the owner slot with
//!   no hint and no hop.
//! - `shutdown-stream`: opens a stream, prints `STREAM-OPEN`, waits for a
//!   `go` line on stdin (the harness shuts the server down meanwhile), then
//!   finishes the stream, which must end OK, checks that a new connection
//!   is refused, and prints `STREAM-DONE`.
//! - `xds`: calls through the `GRPC_XDS_BOOTSTRAP` control plane until each
//!   server named in `--expect` has answered, then makes `--calls` more
//!   calls and prints how many each server took.
//! - `soak`: mixed traffic until `--duration-secs` have passed: `--workers`
//!   loops, each at `--rate` calls a second, making keyed unary calls (7 in
//!   10) and one call of each streaming shape (1 in 10 each), through a
//!   `SlotAwareChannel` with `--steer`. Every `--interval-secs` it prints a
//!   `SOAK` line ([`grpc_compio_e2e::soak::Interval`]) with the interval's
//!   calls, failed calls and unary latency percentiles. Failed calls are
//!   counted, not fatal (the first few are printed on stderr); `e2e-soak`
//!   judges the run.

use std::collections::BTreeMap;
use std::io::BufRead;
use std::io::Write;
use std::rc::Rc;
use std::time::Duration;
use std::time::Instant;

use grpc_compio::client::Channel;
use grpc_compio::client::Endpoint;
use grpc_compio::client::SlotAwareChannel;
use grpc_compio::client::lb::Policy;
use grpc_compio::metadata::MetadataMap;
use grpc_compio::routing::Route;
use grpc_compio::routing::RouteKey;
use grpc_compio::routing::RouteRequest;
use grpc_compio::transport::Certificate;
use grpc_compio::transport::ClientTlsConfig;
use grpc_compio::{Request, Status};
use grpc_compio_e2e::flags::Flags;
use grpc_compio_e2e::pb::echo_client::EchoClient;
use grpc_compio_e2e::pb::{Msg, StatsRequest, StreamRequest, Summary};
use grpc_compio_xds::bootstrap::Bootstrap;
use grpc_compio_xds::client::XdsClient;
use grpc_compio_xds::lb::LoadStore;
use grpc_compio_xds::resolver::XdsResolver;

type Error = Box<dyn std::error::Error>;

/// The response header that names the owner slot.
const HINT: &str = "compio-owner-slot";

/// How long a key may take to get its steered connection.
const STEER_WITHIN: Duration = Duration::from_secs(15);

fn fail(reason: impl Into<String>) -> Error {
    reason.into().into()
}

/// The endpoint `--target` names, with `--tls-ca` and `--http3`.
fn endpoint(flags: &Flags) -> Result<Endpoint, Error> {
    let mut endpoint = Endpoint::from_shared(flags.need("target")?.to_owned())?
        .connect_timeout(Duration::from_secs(5));
    if let Some(ca) = flags.get("tls-ca") {
        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(std::fs::read(ca)?))
            .domain_name("localhost");
        endpoint = endpoint.tls_config(tls)?;
    }
    if flags.has("http3") {
        endpoint = endpoint.http3(true);
    }
    Ok(endpoint)
}

/// The same router as the server's: the key is the `shard-id` header.
fn by_shard(req: &RouteRequest<'_>) -> Route {
    let metadata = req.metadata();
    match metadata
        .get("shard-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok())
    {
        Some(id) => Route::Key(RouteKey::from(id)),
        None => Route::Here,
    }
}

fn keyed(key: u64, body: &[u8]) -> Result<Request<Msg>, Error> {
    let mut request = Request::new(Msg {
        body: body.to_vec(),
        ..Msg::default()
    });
    request
        .metadata_mut()
        .insert("shard-id", key.to_string().parse()?);
    Ok(request)
}

fn hint(metadata: &MetadataMap) -> Option<u32> {
    metadata.get(HINT)?.to_str().ok()?.parse().ok()
}

async fn smoke(flags: &Flags) -> Result<(), Error> {
    let calls: u32 = flags.parse_or("calls", 50)?;
    let client = EchoClient::new(endpoint(flags)?.connect_lazy());
    for i in 0..calls {
        let body = format!("call {i}").into_bytes();
        let reply = client
            .unary(Msg {
                body: body.clone(),
                ..Msg::default()
            })
            .await?
            .into_inner();
        if reply.body != body {
            return Err(fail(format!("unary {i}: echoed {:?}", reply.body)));
        }
    }
    let mut stream = client
        .server_stream(StreamRequest {
            count: 20,
            interval_ms: 0,
            size: 1024,
        })
        .await?
        .into_inner();
    let mut received = 0;
    while let Some(msg) = stream.message().await? {
        if msg.body.len() != 1024 {
            return Err(fail(format!("server stream: {} bytes", msg.body.len())));
        }
        received += 1;
    }
    if received != 20 {
        return Err(fail(format!("server stream: {received} of 20 messages")));
    }
    let sent = (0..30).map(|i| Msg {
        body: vec![1; i],
        ..Msg::default()
    });
    let summary = client
        .client_stream(futures_util::stream::iter(sent))
        .await?
        .into_inner();
    if summary.messages != 30 || summary.bytes != (0..30).sum::<u64>() {
        return Err(fail(format!("client stream: {summary:?}")));
    }
    let sent: Vec<Msg> = (0..25u8)
        .map(|i| Msg {
            body: vec![i; 3],
            ..Msg::default()
        })
        .collect();
    let mut replies = client
        .bidi(futures_util::stream::iter(sent.clone()))
        .await?
        .into_inner();
    let mut echoed = Vec::new();
    while let Some(msg) = replies.message().await? {
        echoed.push(msg.body);
    }
    let expected: Vec<Vec<u8>> = sent.into_iter().map(|m| m.body).collect();
    if echoed != expected {
        return Err(fail(format!(
            "bidi: echoed {} messages, out of order or changed",
            echoed.len()
        )));
    }
    println!("OK smoke calls={calls}");
    Ok(())
}

async fn routing(flags: &Flags) -> Result<(), Error> {
    let slots: u64 = flags.parse_or("slots", 2)?;
    let keys: u64 = flags.parse_or("keys", 16)?;
    let client = EchoClient::new(endpoint(flags)?.connect_lazy());
    // No key: the call runs where it arrived, with no hint.
    let reply = client.unary(Msg::default()).await?;
    if let Some(slot) = hint(reply.metadata()) {
        return Err(fail(format!("a call without a key got the hint {slot}")));
    }
    for key in 0..keys {
        let owner = (key % slots) as u32;
        for _ in 0..3 {
            let reply = client.unary(keyed(key, b"routed")?).await?;
            let hinted = hint(reply.metadata());
            let reply = reply.into_inner();
            if reply.slot != owner {
                return Err(fail(format!(
                    "key {key} ran on slot {}, not {owner}",
                    reply.slot
                )));
            }
            if hinted != Some(owner) {
                return Err(fail(format!("key {key}: hint {hinted:?}, not {owner}")));
            }
        }
    }
    // A bad key is rejected before the handler.
    let mut bad = Request::new(Msg::default());
    bad.metadata_mut().insert("shard-id", "x".parse()?);
    match client.unary(bad).await {
        Err(status) if status.code() == grpc_compio::Code::InvalidArgument => {}
        other => return Err(fail(format!("a bad key answered {other:?}"))),
    }
    let stats = client.stats(StatsRequest {}).await?.into_inner();
    println!("OK routing keys={keys} hops={}", stats.hops);
    Ok(())
}

async fn steering(flags: &Flags) -> Result<(), Error> {
    let slots: u64 = flags.parse_or("slots", 2)?;
    let keys: u64 = flags.parse_or("keys", 8)?;
    let channel = SlotAwareChannel::new(endpoint(flags)?).route_by(by_shard);
    let client = EchoClient::new(channel.clone());
    // Each key: the first call hops and teaches the channel its slot; the
    // channel opens a steered connection in the background. Once a reply
    // comes back without the hint, the call came on that connection.
    for key in 0..keys {
        let owner = (key % slots) as u32;
        let started = Instant::now();
        loop {
            let reply = client.unary(keyed(key, b"steer")?).await?;
            let hinted = hint(reply.metadata());
            let reply = reply.into_inner();
            if reply.slot != owner {
                return Err(fail(format!(
                    "key {key} ran on slot {}, not {owner}",
                    reply.slot
                )));
            }
            if hinted.is_none() {
                break;
            }
            if hinted != Some(owner) {
                return Err(fail(format!("key {key}: hint {hinted:?}, not {owner}")));
            }
            if started.elapsed() > STEER_WITHIN {
                return Err(fail(format!(
                    "key {key}: no steered connection to slot {owner} within {STEER_WITHIN:?} (cached slot {:?})",
                    channel.cached_slot(RouteKey::from(key))
                )));
            }
            compio::time::sleep(Duration::from_millis(20)).await;
        }
    }
    // Now every call lands on its owner: no hint, no hop.
    let before = client.stats(StatsRequest {}).await?.into_inner();
    let rounds = 20;
    for _ in 0..rounds {
        for key in 0..keys {
            let reply = client.unary(keyed(key, b"steered")?).await?;
            if let Some(slot) = hint(reply.metadata()) {
                return Err(fail(format!(
                    "key {key} hopped after steering (hint {slot})"
                )));
            }
            let owner = (key % slots) as u32;
            if reply.get_ref().slot != owner {
                return Err(fail(format!(
                    "key {key} ran on slot {}",
                    reply.get_ref().slot
                )));
            }
        }
    }
    let after = client.stats(StatsRequest {}).await?.into_inner();
    if after.hops != before.hops {
        return Err(fail(format!(
            "{} steered calls hopped",
            after.hops - before.hops
        )));
    }
    println!("OK steering keys={keys} calls={}", rounds * keys);
    Ok(())
}

/// Waits for a `go` line on stdin, on a thread, so the runtime keeps
/// serving the connection meanwhile.
async fn wait_for_go() -> Result<(), Error> {
    let (tx, rx) = futures_channel::oneshot::channel();
    std::thread::spawn(move || {
        let go = std::io::stdin()
            .lock()
            .lines()
            .any(|line| line.is_ok_and(|l| l.trim() == "go"));
        let _ = tx.send(go);
    });
    match rx.await {
        Ok(true) => Ok(()),
        _ => Err(fail("stdin closed before `go`")),
    }
}

fn announce(line: &str) {
    println!("{line}");
    let _ = std::io::stdout().flush();
}

async fn shutdown_stream(flags: &Flags) -> Result<(), Error> {
    let endpoint = endpoint(flags)?;
    let client = EchoClient::new(endpoint.connect_lazy());
    let messages = match flags.get("stream").unwrap_or("bidi") {
        "bidi" => {
            let (tx, rx) = futures_channel::mpsc::unbounded::<Msg>();
            let mut replies = client.bidi(rx).await?.into_inner();
            let send = |i: u32| {
                tx.unbounded_send(Msg {
                    body: i.to_be_bytes().to_vec(),
                    ..Msg::default()
                })
                .map_err(|_| fail("the request stream closed"))
            };
            send(0)?;
            replies
                .message()
                .await?
                .ok_or_else(|| fail("the stream ended before its first reply"))?;
            announce("STREAM-OPEN");
            wait_for_go().await?;
            // The server is shutting down: the stream keeps going.
            for i in 1..=20 {
                send(i)?;
                let reply = replies
                    .message()
                    .await?
                    .ok_or_else(|| fail(format!("the stream ended at message {i}")))?;
                if reply.body != i.to_be_bytes() {
                    return Err(fail(format!("message {i} echoed {:?}", reply.body)));
                }
            }
            drop(tx);
            if let Some(extra) = replies.message().await? {
                return Err(fail(format!("an extra reply {extra:?}")));
            }
            21
        }
        "server" => {
            let count = 40;
            let mut stream = client
                .server_stream(StreamRequest {
                    count,
                    interval_ms: 25,
                    size: 16,
                })
                .await?
                .into_inner();
            stream
                .message()
                .await?
                .ok_or_else(|| fail("the stream ended before its first message"))?;
            announce("STREAM-OPEN");
            wait_for_go().await?;
            let mut received = 1;
            while stream.message().await?.is_some() {
                received += 1;
            }
            if received != count {
                return Err(fail(format!("{received} of {count} messages")));
            }
            count
        }
        other => return Err(fail(format!("--stream {other:?}: bidi or server"))),
    };
    // The server no longer accepts connections.
    let fresh = EchoClient::new(endpoint.connect_lazy());
    match fresh.unary(Msg::default()).await {
        Err(status) if status.code() == grpc_compio::Code::Unavailable => {}
        other => {
            return Err(fail(format!(
                "a new connection after shutdown answered {other:?}"
            )));
        }
    }
    announce(&format!("STREAM-DONE messages={messages}"));
    Ok(())
}

async fn xds(flags: &Flags) -> Result<(), Error> {
    let target = flags.need("target")?;
    let expect: Vec<&str> = flags.need("expect")?.split(',').collect();
    let calls: u32 = flags.parse_or("calls", 60)?;
    let client = XdsClient::new(Bootstrap::from_env()?);
    let resolver = XdsResolver::new(&client, target)?;
    let resolver = resolver.load_store(Rc::new(LoadStore::default()));
    let channel = Channel::balance_with(
        Endpoint::from_static("http://xds.invalid"),
        resolver,
        Policy::default(),
    );
    let echo = EchoClient::new(channel);
    // Warm up until every expected server has answered: round robin picks
    // only the backends whose connections are ready, so until then the
    // split says nothing.
    let mut by_server = BTreeMap::<String, u32>::new();
    let started = Instant::now();
    let mut made = 0;
    let mut last_error: Option<Status> = None;
    while !expect.iter().all(|s| by_server.contains_key(*s)) {
        if started.elapsed() > Duration::from_secs(30) {
            return Err(fail(format!(
                "after {made} calls, servers {by_server:?} (expected {expect:?}); last error {last_error:?}"
            )));
        }
        match echo.unary(Msg::default()).await {
            Ok(reply) => {
                made += 1;
                *by_server.entry(reply.into_inner().server).or_default() += 1;
            }
            // Until the resources arrive.
            Err(status) => {
                last_error = Some(status);
                compio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
    // Then count `--calls` calls, every backend ready.
    by_server.clear();
    for _ in 0..calls {
        let reply = echo.unary(Msg::default()).await?;
        *by_server.entry(reply.into_inner().server).or_default() += 1;
    }
    if let Some(other) = by_server.keys().find(|s| !expect.contains(&s.as_str())) {
        return Err(fail(format!("an unexpected server answered: {other}")));
    }
    let counts: Vec<String> = by_server.iter().map(|(s, n)| format!("{s}={n}")).collect();
    println!("OK xds {}", counts.join(" "));
    Ok(())
}

/// One soak interval's counters, shared by the workers on this thread.
#[derive(Default)]
struct SoakCounters {
    calls: u64,
    errors: u64,
    latencies_us: Vec<u64>,
    printed_errors: u32,
}

impl SoakCounters {
    fn record(&mut self, result: Result<Option<Duration>, Status>, what: &str) {
        self.calls += 1;
        match result {
            Ok(Some(latency)) => self
                .latencies_us
                .push(u64::try_from(latency.as_micros()).unwrap_or(u64::MAX)),
            Ok(None) => {}
            Err(status) => {
                self.errors += 1;
                // A few, so a failing run explains itself without flooding.
                if self.printed_errors < 20 {
                    self.printed_errors += 1;
                    eprintln!("soak: {what} failed: {status:?}");
                }
            }
        }
    }
}

/// One call of the mix: a keyed unary call (timed) 7 times in 10, else one
/// call of a streaming shape.
async fn soak_call<T: grpc_compio::client::GrpcService>(
    client: &EchoClient<T>,
    step: u64,
    key: u64,
) -> (Result<Option<Duration>, Status>, &'static str) {
    match step % 10 {
        0..=6 => {
            let started = Instant::now();
            let request = match keyed(key, b"soak") {
                Ok(request) => request,
                Err(error) => return (Err(Status::internal(error.to_string())), "unary"),
            };
            let result = client.unary(request).await;
            (result.map(|_| Some(started.elapsed())), "unary")
        }
        7 => {
            let result = async {
                let mut stream = client
                    .server_stream(StreamRequest {
                        count: 10,
                        interval_ms: 0,
                        size: 512,
                    })
                    .await?
                    .into_inner();
                let mut n = 0;
                while stream.message().await?.is_some() {
                    n += 1;
                }
                if n == 10 {
                    Ok(None)
                } else {
                    Err(Status::data_loss(format!("{n} of 10 messages")))
                }
            };
            (result.await, "server stream")
        }
        8 => {
            let sent = (0..10).map(|_| Msg {
                body: vec![7; 256],
                ..Msg::default()
            });
            let result = client
                .client_stream(futures_util::stream::iter(sent))
                .await
                .and_then(|summary| match summary.into_inner() {
                    Summary {
                        messages: 10,
                        bytes: 2560,
                    } => Ok(None),
                    other => Err(Status::data_loss(format!("{other:?}"))),
                });
            (result, "client stream")
        }
        _ => {
            let sent = (0..10u8).map(|i| Msg {
                body: vec![i; 64],
                ..Msg::default()
            });
            let result = async {
                let mut replies = client
                    .bidi(futures_util::stream::iter(sent))
                    .await?
                    .into_inner();
                let mut n = 0;
                while replies.message().await?.is_some() {
                    n += 1;
                }
                if n == 10 {
                    Ok(None)
                } else {
                    Err(Status::data_loss(format!("{n} of 10 replies")))
                }
            };
            (result.await, "bidi")
        }
    }
}

async fn soak_run<T: grpc_compio::client::GrpcService>(
    client: EchoClient<T>,
    flags: &Flags,
) -> Result<(), Error> {
    let slots: u64 = flags.parse_or("slots", 2)?;
    let duration = Duration::from_secs(flags.parse_or("duration-secs", 60)?);
    let interval = Duration::from_secs(flags.parse_or("interval-secs", 10)?);
    let workers: u64 = flags.parse_or("workers", 4)?;
    let rate: u32 = flags.parse_or("rate", 50)?;
    if slots == 0 || workers == 0 || rate == 0 || interval.is_zero() {
        return Err(fail(
            "--slots, --workers, --rate and --interval-secs must be positive",
        ));
    }
    let pace = Duration::from_secs(1) / rate;
    let counters = Rc::new(std::cell::RefCell::new(SoakCounters::default()));
    let started = Instant::now();
    let mut tasks = Vec::new();
    for worker in 0..workers {
        let client = client.clone();
        let counters = Rc::clone(&counters);
        tasks.push(compio::runtime::spawn(async move {
            let mut step = worker;
            let mut next = Instant::now();
            while started.elapsed() < duration {
                // Keys spread over 4 per slot, so every slot owns some.
                let key = (step * 7 + worker) % (slots * 4);
                let (result, what) = soak_call(&client, step, key).await;
                counters.borrow_mut().record(result, what);
                step += 1;
                next += pace;
                let now = Instant::now();
                if next > now {
                    compio::time::sleep(next - now).await;
                } else {
                    // Behind: don't try to catch up in a burst.
                    next = now;
                }
            }
        }));
    }
    let mut reported = Duration::ZERO;
    let (mut total_calls, mut total_errors) = (0, 0);
    while reported < duration {
        let until = (reported + interval).min(duration);
        compio::time::sleep(until.saturating_sub(started.elapsed())).await;
        reported = until;
        let (calls, errors, mut latencies_us) = {
            let mut c = counters.borrow_mut();
            (
                std::mem::take(&mut c.calls),
                std::mem::take(&mut c.errors),
                std::mem::take(&mut c.latencies_us),
            )
        };
        total_calls += calls;
        total_errors += errors;
        let line = grpc_compio_e2e::soak::Interval::from_latencies(
            reported.as_secs(),
            &mut latencies_us,
            calls,
            errors,
        );
        announce(&line.to_string());
    }
    for task in tasks {
        let _ = task.await;
    }
    announce(&format!(
        "OK soak calls={total_calls} errors={total_errors}"
    ));
    Ok(())
}

async fn soak(flags: &Flags) -> Result<(), Error> {
    let endpoint = endpoint(flags)?;
    if flags.has("steer") {
        let channel = SlotAwareChannel::new(endpoint).route_by(by_shard);
        soak_run(EchoClient::new(channel), flags).await
    } else {
        soak_run(EchoClient::new(endpoint.connect_lazy()), flags).await
    }
}

#[compio::main]
async fn main() {
    let flags = Flags::from_env();
    let command = flags.command().unwrap_or_default().to_owned();
    let result = match command.as_str() {
        "smoke" => smoke(&flags).await,
        "routing" => routing(&flags).await,
        "steering" => steering(&flags).await,
        "shutdown-stream" => shutdown_stream(&flags).await,
        "xds" => xds(&flags).await,
        "soak" => soak(&flags).await,
        other => Err(fail(format!(
            "usage: e2e-client smoke|routing|steering|shutdown-stream|xds|soak ... (got {other:?})"
        ))),
    };
    if let Err(error) = result {
        eprintln!("e2e-client {command}: {error}");
        std::process::exit(1);
    }
}
