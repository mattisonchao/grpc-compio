//! Retries and hedging (gRFC A6) on real calls, from the service config:
//! backoff and maxAttempts, the statuses retried, pushback, replay of the
//! request, commit points, the replay buffer limit, hedged attempts, retry
//! throttling, and the retry stats of gRFC A45.

use crate::common;

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

use bytes::Bytes;
use common::script::*;
use common::*;
use grpc_compio::client::lb::Policy;
use grpc_compio::client::service_config::ServiceConfig;
use grpc_compio::client::{
    Channel, ClientStream, Endpoint, Grpc as Client, GrpcService, RetryStats,
};
use grpc_compio::codec::ProstCodec;
use grpc_compio::server::Call;
use grpc_compio::server::Server;
use grpc_compio::service::{CallInfo, CallObserver, CallSpan};
use grpc_compio::{Code, Request, Status, rt};

#[derive(Clone, PartialEq, prost::Message)]
struct Blob {
    #[prost(bytes = "vec", tag = "1")]
    data: Vec<u8>,
}

const MS: Duration = Duration::from_millis(1);

/// What one attempt did, as the server saw it.
#[derive(Clone, Debug, Default)]
struct Attempt {
    /// Its `grpc-previous-rpc-attempts`.
    previous: Option<String>,
    /// Its `grpc-timeout`.
    timeout: Option<String>,
    /// The request messages it read.
    messages: Vec<Bytes>,
    /// Whether its handler ran to the end (else it was cancelled).
    finished: bool,
}

/// How the server answers attempt `n` (from 0).
#[derive(Clone, Copy, Debug)]
enum Answer {
    /// Read the request, reply with one message, OK.
    Ok,
    /// Read the request, fail with this code (Trailers-Only).
    Fail(Code),
    /// Fail UNAVAILABLE with this `grpc-retry-pushback-ms`.
    Pushback(&'static str),
    /// Send the response headers, then fail UNAVAILABLE.
    HeadersThenFail,
    /// Wait this long, then reply OK.
    SlowOk(Duration),
}

type Attempts = Rc<RefCell<Vec<Attempt>>>;

/// Serves `e2e.Slot`, answering attempt `n` with `script(n)`.
async fn serve(script_of: impl Fn(usize) -> Answer + 'static) -> (Running, Attempts) {
    let attempts = Attempts::default();
    let seen = attempts.clone();
    let script_of = Rc::new(script_of);
    let running = start(
        script(move |call| handle(call, seen.clone(), script_of.clone())),
        Server::builder(),
    )
    .await;
    (running, attempts)
}

async fn handle(
    mut call: Call,
    attempts: Attempts,
    script_of: Rc<dyn Fn(usize) -> Answer>,
) -> Status {
    let n = {
        let mut attempts = attempts.borrow_mut();
        attempts.push(Attempt {
            previous: call
                .headers()
                .get("grpc-previous-rpc-attempts")
                .map(|v| v.to_str().unwrap().to_owned()),
            timeout: call
                .headers()
                .get("grpc-timeout")
                .map(|v| v.to_str().unwrap().to_owned()),
            ..Attempt::default()
        });
        attempts.len() - 1
    };
    let answer = script_of(n);
    if let Answer::SlowOk(delay) = answer {
        rt::sleep(delay).await;
    }
    if let Answer::HeadersThenFail = answer {
        call.responses.send_headers();
        rt::sleep(10 * MS).await;
        attempts.borrow_mut()[n].finished = true;
        return Status::unavailable("after the headers");
    }
    while let Ok(Some(message)) = call.requests.message().await {
        attempts.borrow_mut()[n].messages.push(message);
    }
    attempts.borrow_mut()[n].finished = true;
    match answer {
        Answer::Ok | Answer::SlowOk(_) => {
            let reply = framed_msg(&Blob {
                data: vec![n as u8],
            });
            let _ = call.responses.send_message(reply.slice(5..)).await;
            Status::ok("")
        }
        Answer::Fail(code) => Status::new(code, format!("attempt {n}")),
        Answer::Pushback(ms) => {
            let mut status = Status::unavailable(format!("attempt {n}"));
            status
                .metadata_mut()
                .insert("grpc-retry-pushback-ms", ms.parse().unwrap());
            status
        }
        Answer::HeadersThenFail => unreachable!(),
    }
}

const RETRY: &str = r#""retryPolicy": {"maxAttempts": 3, "initialBackoff": "0.05s",
    "maxBackoff": "0.2s", "backoffMultiplier": 2,
    "retryableStatusCodes": ["UNAVAILABLE", "RESOURCE_EXHAUSTED"]}"#;

const HEDGE: &str = r#""hedgingPolicy": {"maxAttempts": 3, "hedgingDelay": "0.05s",
    "nonFatalStatusCodes": ["UNAVAILABLE"]}"#;

fn with_config(running: &Running, policy: &str, throttling: Option<&str>) -> Channel {
    with_config_and(running, policy, throttling, |e| e)
}

fn with_config_and(
    running: &Running,
    policy: &str,
    throttling: Option<&str>,
    tune: impl FnOnce(Endpoint) -> Endpoint,
) -> Channel {
    let throttling = throttling.map_or(String::new(), |t| format!(r#", "retryThrottling": {t}"#));
    let config = format!(
        r#"{{"methodConfig": [{{"name": [{{"service": "e2e.Slot"}}], {policy}}}]{throttling}}}"#
    )
    .parse::<ServiceConfig>()
    .unwrap();
    let endpoint = Endpoint::from_shared(format!("http://{}", running.addr))
        .unwrap()
        .service_config(config);
    Channel::from_endpoint(tune(endpoint))
}

/// A unary call sending `len` bytes; the reply's byte is the attempt that
/// answered.
async fn unary(channel: &Channel, len: usize) -> Result<u8, Status> {
    Client::new(channel.clone())
        .unary(
            Request::new(Blob { data: vec![7; len] }),
            &path("Call"),
            ProstCodec::<Blob, Blob>::default(),
        )
        .await
        .map(|r| r.into_inner().data[0])
}

fn previous(attempts: &Attempts) -> Vec<Option<String>> {
    attempts
        .borrow()
        .iter()
        .map(|a| a.previous.clone())
        .collect()
}

#[test]
fn retries_until_an_attempt_succeeds() {
    rt::test(|| async {
        let (server, attempts) = serve(|n| {
            if n < 2 {
                Answer::Fail(Code::Unavailable)
            } else {
                Answer::Ok
            }
        })
        .await;
        let channel = with_config(&server, RETRY, None);
        let start = rt::now();
        assert_eq!(unary(&channel, 100).await.unwrap(), 2);
        // Two backoffs: about 50 ms, then about 100 ms (±20 %).
        assert!(rt::now() - start >= 120 * MS, "{:?}", rt::now() - start);
        assert_eq!(
            previous(&attempts),
            [None, Some("1".into()), Some("2".into())]
        );
        // Every attempt got the whole request.
        let attempts = attempts.borrow().clone();
        assert!(
            attempts
                .iter()
                .all(|a| a.messages.len() == 1 && a.messages[0] == attempts[0].messages[0])
        );
        drop(channel);
        server.shutdown().await;
    });
}

/// Each attempt sends the time left until the call's deadline as it opens,
/// so a retry after a pushback sends less.
#[test]
fn each_attempt_sends_the_time_left() {
    use crate::timeout::timeout_of;
    rt::test(|| async {
        let (server, attempts) = serve(|n| {
            if n == 0 {
                Answer::Pushback("500")
            } else {
                Answer::Ok
            }
        })
        .await;
        let channel = with_config(&server, RETRY, None);
        let mut request = Request::new(Blob { data: vec![7] });
        request.set_timeout(Duration::from_secs(10));
        let reply = Client::new(channel.clone())
            .unary(request, &path("Call"), ProstCodec::<Blob, Blob>::default())
            .await
            .unwrap();
        assert_eq!(reply.into_inner().data, [1]);
        let sent: Vec<Duration> = attempts
            .borrow()
            .iter()
            .map(|a| timeout_of(a.timeout.as_deref().expect("grpc-timeout")))
            .collect();
        assert_eq!(sent.len(), 2);
        let second = Duration::from_secs(10) - 500 * MS;
        assert!(
            sent[0] <= Duration::from_secs(10) && sent[0] > second,
            "{sent:?}"
        );
        assert!(
            sent[1] <= second && sent[1] > Duration::from_secs(5),
            "{sent:?}"
        );
        drop(channel);
        server.shutdown().await;
    });
}

#[test]
fn only_retryable_statuses_are_retried() {
    rt::test(|| async {
        let (server, attempts) = serve(|_| Answer::Fail(Code::InvalidArgument)).await;
        let channel = with_config(&server, RETRY, None);
        let err = unary(&channel, 1).await.unwrap_err();
        assert_eq!(err.code(), Code::InvalidArgument);
        assert_eq!(attempts.borrow().len(), 1);
        drop(channel);
        server.shutdown().await;
    });
}

#[test]
fn max_attempts_ends_with_the_last_status() {
    rt::test(|| async {
        let (server, attempts) = serve(|n| {
            if n == 2 {
                Answer::Fail(Code::ResourceExhausted)
            } else {
                Answer::Fail(Code::Unavailable)
            }
        })
        .await;
        let channel = with_config(&server, RETRY, None);
        let err = unary(&channel, 1).await.unwrap_err();
        assert_eq!(err.code(), Code::ResourceExhausted);
        assert_eq!(err.message(), "attempt 2");
        assert_eq!(attempts.borrow().len(), 3);
        drop(channel);
        server.shutdown().await;
    });
}

#[test]
fn pushback_stops_or_times_the_retry() {
    rt::test(|| async {
        let (server, attempts) = serve(|n| match n {
            0 => Answer::Pushback("300"),
            1 => Answer::Pushback("-1"),
            _ => Answer::Ok,
        })
        .await;
        let channel = with_config(&server, RETRY, None);
        let start = rt::now();
        let err = unary(&channel, 1).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert!(
            rt::now() - start >= 300 * MS,
            "the server's delay, not ours"
        );
        assert_eq!(attempts.borrow().len(), 2, "-1 means no more");
        drop(channel);
        server.shutdown().await;
    });
}

#[test]
fn no_retry_once_headers_arrive() {
    rt::test(|| async {
        let (server, attempts) = serve(|_| Answer::HeadersThenFail).await;
        let channel = with_config(&server, RETRY, None);
        let err = unary(&channel, 1).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert_eq!(attempts.borrow().len(), 1, "committed");
        drop(channel);
        server.shutdown().await;
    });
}

#[test]
fn a_request_stream_is_replayed() {
    rt::test(|| async {
        let (server, attempts) = serve(|n| {
            if n == 0 {
                Answer::Fail(Code::Unavailable)
            } else {
                Answer::Ok
            }
        })
        .await;
        let channel = with_config(&server, RETRY, None);
        let requests = futures_util::stream::iter((0..5u8).map(|i| Blob {
            data: vec![i; 1000],
        }));
        let reply = Client::new(channel.clone())
            .client_streaming(
                Request::new(requests),
                &path("Call"),
                ProstCodec::<Blob, Blob>::default(),
            )
            .await
            .unwrap();
        assert_eq!(reply.into_inner().data, [1]);
        let attempts = attempts.borrow().clone();
        assert_eq!(attempts.len(), 2);
        assert_eq!(attempts[1].messages.len(), 5);
        assert_eq!(attempts[0].messages, attempts[1].messages);
        drop(channel);
        server.shutdown().await;
    });
}

#[test]
fn a_request_over_the_buffer_limit_is_not_retried() {
    rt::test(|| async {
        let (server, attempts) = serve(|n| {
            if n < 2 {
                Answer::Fail(Code::Unavailable)
            } else {
                Answer::Ok
            }
        })
        .await;
        // 100 bytes per call: the 200-byte request doesn't fit.
        let channel = with_config_and(&server, RETRY, None, |e| e.retry_buffer_size(100, 1 << 20));
        let err = unary(&channel, 200).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable);
        assert_eq!(attempts.borrow().len(), 1);
        // A small one is retried: its first attempt (the second) fails too.
        assert_eq!(unary(&channel, 10).await.unwrap(), 2);
        drop(channel);
        server.shutdown().await;
    });
}

#[test]
fn hedged_attempts_race_and_the_first_answer_wins() {
    rt::test(|| async {
        let (server, attempts) = serve(|n| {
            if n == 0 {
                Answer::SlowOk(Duration::from_secs(2))
            } else {
                Answer::Ok
            }
        })
        .await;
        let channel = with_config(&server, HEDGE, None);
        let start = rt::now();
        assert_eq!(unary(&channel, 10).await.unwrap(), 1);
        assert!(rt::now() - start < Duration::from_secs(1));
        assert_eq!(previous(&attempts)[..2], [None, Some("1".into())]);
        // The slow first attempt is cancelled.
        rt::sleep(Duration::from_secs(3)).await;
        let attempts = attempts.borrow().clone();
        assert!(!attempts[0].finished, "{attempts:?}");
        drop(channel);
        server.shutdown().await;
    });
}

#[test]
fn hedging_moves_on_at_a_non_fatal_failure_and_stops_at_a_fatal_one() {
    rt::test(|| async {
        let (server, attempts) = serve(|n| match n {
            0 => Answer::Fail(Code::Unavailable),
            _ => Answer::Ok,
        })
        .await;
        let channel = with_config(&server, HEDGE, None);
        assert_eq!(unary(&channel, 1).await.unwrap(), 1);
        assert_eq!(attempts.borrow().len(), 2);
        drop(channel);
        server.shutdown().await;

        let (server, attempts) = serve(|_| Answer::Fail(Code::PermissionDenied)).await;
        let channel = with_config(&server, HEDGE, None);
        let err = unary(&channel, 1).await.unwrap_err();
        assert_eq!(err.code(), Code::PermissionDenied);
        assert_eq!(attempts.borrow().len(), 1);
        drop(channel);
        server.shutdown().await;
    });
}

#[test]
fn throttling_stops_retries_and_successes_restore_them() {
    rt::test(|| async {
        let failing = Rc::new(Cell::new(true));
        let fail = failing.clone();
        let (server, attempts) = serve(move |_| {
            if fail.get() {
                Answer::Fail(Code::Unavailable)
            } else {
                Answer::Ok
            }
        })
        .await;
        // maxTokens 4: retries stop at 2 tokens or fewer.
        let channel = with_config(&server, RETRY, Some(r#"{"maxTokens": 4, "tokenRatio": 1}"#));
        // 4 -> 3 (retry) -> 2 (stop): two attempts.
        unary(&channel, 1).await.unwrap_err();
        assert_eq!(attempts.borrow().len(), 2);
        // 2 -> 1: throttled at once.
        unary(&channel, 1).await.unwrap_err();
        assert_eq!(attempts.borrow().len(), 3);

        // Three successes refill to the full 4: one retry again.
        failing.set(false);
        for _ in 0..3 {
            unary(&channel, 1).await.unwrap();
        }
        failing.set(true);
        unary(&channel, 1).await.unwrap_err();
        assert_eq!(attempts.borrow().len(), 8, "one retry, then throttled");
        drop(channel);
        server.shutdown().await;
    });
}

/// A channel that keeps what each call's attempts came to.
#[derive(Clone)]
struct Recorded {
    inner: Channel,
    stats: Rc<RefCell<Vec<RetryStats>>>,
}

impl Recorded {
    fn new(inner: Channel) -> Self {
        let stats = Rc::default();
        Recorded {
            inner: inner.observer(Stats(Rc::clone(&stats))),
            stats,
        }
    }

    /// The one call's stats.
    fn only(&self) -> RetryStats {
        let stats = self.stats.borrow();
        assert_eq!(stats.len(), 1, "{stats:?}");
        stats[0]
    }
}

impl GrpcService for Recorded {
    async fn call(
        &self,
        path: &str,
        request: Request<()>,
        max_response_size: usize,
    ) -> Result<ClientStream, Status> {
        self.inner.call(path, request, max_response_size).await
    }
}

/// Records what each call's attempts came to.
#[derive(Clone)]
struct Stats(Rc<RefCell<Vec<RetryStats>>>);

impl CallObserver for Stats {
    type Span = Stats;

    fn on_start(&self, _call: &CallInfo<'_>) -> Stats {
        self.clone()
    }
}

impl CallSpan for Stats {
    fn on_retry_stats(&self, stats: RetryStats) {
        self.0.borrow_mut().push(stats);
    }

    fn on_end(self, _status: &Status, _elapsed: std::time::Duration) {}
}

async fn recorded_unary(channel: &Recorded, len: usize) -> Result<u8, Status> {
    Client::new(channel.clone())
        .unary(
            Request::new(Blob { data: vec![7; len] }),
            &path("Call"),
            ProstCodec::<Blob, Blob>::default(),
        )
        .await
        .map(|r| r.into_inner().data[0])
}

/// gRFC A45: a call reports its retries and the backoff it waited out.
#[test]
fn retry_stats_count_retries_and_their_backoff() {
    rt::test(|| async {
        let (server, _attempts) = serve(|n| {
            if n < 2 {
                Answer::Fail(Code::Unavailable)
            } else {
                Answer::Ok
            }
        })
        .await;
        let channel = Recorded::new(with_config(&server, RETRY, None));
        let start = rt::now();
        assert_eq!(recorded_unary(&channel, 10).await.unwrap(), 2);
        let elapsed = rt::now() - start;
        let stats = channel.only();
        assert_eq!(
            (stats.retries, stats.transparent_retries, stats.hedges),
            (2, 0, 0)
        );
        // Two backoffs: about 50 ms, then about 100 ms (±20 %), within the
        // call.
        assert!(
            stats.retry_delay >= 120 * MS && stats.retry_delay <= elapsed,
            "{stats:?} in {elapsed:?}"
        );

        drop(channel);
        server.shutdown().await;

        // A call that fails at once: no retries, no delay.
        let (server, _) = serve(|_| Answer::Fail(Code::PermissionDenied)).await;
        let channel = Recorded::new(with_config(&server, RETRY, None));
        let err = recorded_unary(&channel, 10).await.unwrap_err();
        assert_eq!(err.code(), Code::PermissionDenied);
        assert_eq!(channel.only(), RetryStats::default());
        drop(channel);
        server.shutdown().await;
    });
}

/// gRFC A45: hedged attempts count as hedges, and while one is in flight
/// there is no delay.
#[test]
fn retry_stats_count_hedges() {
    rt::test(|| async {
        let (server, _attempts) = serve(|n| {
            if n == 0 {
                Answer::SlowOk(Duration::from_secs(2))
            } else {
                Answer::Ok
            }
        })
        .await;
        let channel = Recorded::new(with_config(&server, HEDGE, None));
        assert_eq!(recorded_unary(&channel, 10).await.unwrap(), 1);
        let stats = channel.only();
        assert_eq!(
            (stats.retries, stats.transparent_retries, stats.hedges),
            (0, 0, 1)
        );
        assert_eq!(stats.retry_delay, Duration::ZERO);
        drop(channel);
        server.shutdown().await;
    });
}

/// A resolver that gives one update, with a service config if `config`,
/// then nothing more.
struct OneUpdate(Option<(std::net::SocketAddr, Option<String>)>);

impl grpc_compio::client::__internal::NameResolver for OneUpdate {
    async fn next(&mut self) -> Result<grpc_compio::client::__internal::ResolverUpdate, Status> {
        use grpc_compio::client::__internal::{ResolvedEndpoint, ResolverUpdate};
        match self.0.take() {
            Some((addr, config)) => {
                let update = ResolverUpdate::new([ResolvedEndpoint::new([addr])]);
                Ok(match config {
                    Some(config) => update.with_service_config(config),
                    None => update,
                })
            }
            None => std::future::pending().await,
        }
    }
}

/// A channel to `running` through a resolver that gives `config`, with
/// `own` as the channel's own service config.
fn resolved_with(running: &Running, config: Option<String>, own: &str) -> Channel {
    let template = Endpoint::from_static("http://backends:50051")
        .service_config(own.parse::<ServiceConfig>().unwrap());
    let resolver = OneUpdate(Some((running.addr, config)));
    Channel::balance_with(template, resolver, Policy::default())
}

/// #131: a resolver's service config applies whole, as in gRPC C++
/// (client_channel.cc, `OnResolverResultChangedLocked`): its method configs
/// (a retry policy and a timeout) and its retry throttling, in place of the
/// channel's own config.
#[test]
fn a_resolvers_service_config_sets_retries_timeouts_and_throttling() {
    // The channel's own config: a long timeout, no retries.
    const OWN: &str =
        r#"{"methodConfig": [{"name": [{"service": "e2e.Slot"}], "timeout": "30s"}]}"#;
    rt::test(|| async {
        let (server, attempts) = serve(|n| match n {
            0 | 1 => Answer::Fail(Code::Unavailable),
            2 => Answer::Ok,
            _ => Answer::SlowOk(Duration::from_secs(1)),
        })
        .await;
        let config = format!(
            r#"{{"methodConfig": [{{"name": [{{"service": "e2e.Slot"}}],
                "timeout": "0.3s", {RETRY}}}]}}"#
        );
        let channel = resolved_with(&server, Some(config), OWN);
        // Retried twice, as the resolver's retry policy says.
        assert_eq!(unary(&channel, 1).await.unwrap(), 2);
        assert_eq!(
            previous(&attempts),
            [None, Some("1".into()), Some("2".into())]
        );
        // The resolver's timeout, not the channel's 30 s.
        let start = rt::now();
        let err = unary(&channel, 1).await.unwrap_err();
        assert_eq!(err.code(), Code::DeadlineExceeded, "{err:?}");
        let took = rt::now() - start;
        assert!(took >= 250 * MS && took < 900 * MS, "{took:?}");
        drop(channel);
        server.shutdown().await;

        // Its retry throttling: maxTokens 4 stops retries at 2 tokens.
        let (server, attempts) = serve(|_| Answer::Fail(Code::Unavailable)).await;
        let config = format!(
            r#"{{"methodConfig": [{{"name": [{{"service": "e2e.Slot"}}], {RETRY}}}],
                "retryThrottling": {{"maxTokens": 4, "tokenRatio": 1}}}}"#
        );
        let channel = resolved_with(&server, Some(config), OWN);
        // 4 -> 3 (retry) -> 2 (stop): two attempts.
        unary(&channel, 1).await.unwrap_err();
        assert_eq!(attempts.borrow().len(), 2);
        // 2 -> 1: throttled at once.
        unary(&channel, 1).await.unwrap_err();
        assert_eq!(attempts.borrow().len(), 3);
        drop(channel);
        server.shutdown().await;

        // No service config from the resolver: the channel's own, with no
        // retries.
        let (server, attempts) = serve(|n| match n {
            0 => Answer::Fail(Code::Unavailable),
            _ => Answer::Ok,
        })
        .await;
        let channel = resolved_with(&server, None, OWN);
        let err = unary(&channel, 1).await.unwrap_err();
        assert_eq!(err.code(), Code::Unavailable, "{err:?}");
        assert_eq!(attempts.borrow().len(), 1);
        drop(channel);
        server.shutdown().await;
    });
}

/// A resolver fed update by update.
#[derive(Clone, Default)]
struct Feed(Rc<RefCell<Fed>>);

/// Updates not yet taken, and the waker of a pending `next`.
type Fed = (
    std::collections::VecDeque<grpc_compio::client::__internal::ResolverUpdate>,
    Option<std::task::Waker>,
);

impl Feed {
    fn push(&self, update: grpc_compio::client::__internal::ResolverUpdate) {
        let mut fed = self.0.borrow_mut();
        fed.0.push_back(update);
        if let Some(waker) = fed.1.take() {
            waker.wake();
        }
    }
}

impl grpc_compio::client::__internal::NameResolver for Feed {
    async fn next(&mut self) -> Result<grpc_compio::client::__internal::ResolverUpdate, Status> {
        std::future::poll_fn(|cx| {
            let mut fed = self.0.borrow_mut();
            match fed.0.pop_front() {
                Some(update) => std::task::Poll::Ready(Ok(update)),
                None => {
                    fed.1 = Some(cx.waker().clone());
                    std::task::Poll::Pending
                }
            }
        })
        .await
    }
}

/// Configures every call with nothing: no retries.
struct Plain;

impl grpc_compio::client::__internal::ConfigSelector for Plain {
    fn select(
        &self,
        _path: &str,
        _md: &grpc_compio::metadata::MetadataMap,
    ) -> Result<grpc_compio::client::__internal::CallConfig, Status> {
        Ok(grpc_compio::client::__internal::CallConfig::default())
    }
}

/// #131: a resolver's own config selector wins over its service config
/// (client_channel.cc:1175-1178, 1349-1356), and a later result without a
/// config brings the channel's own back (1168-1174), its retry throttle
/// with it.
#[test]
fn a_resolvers_selector_wins_and_a_config_that_goes_away_leaves_the_channels_own() {
    use grpc_compio::client::__internal::{ResolvedEndpoint, ResolverUpdate};

    rt::test(|| async {
        let (server, attempts) = serve(|_| Answer::Fail(Code::Unavailable)).await;
        let feed = Feed::default();
        let template = Endpoint::from_static("http://backends:50051");
        let channel = Channel::balance_with(template, feed.clone(), Policy::default());
        let retrying = format!(
            r#"{{"methodConfig": [{{"name": [{{"service": "e2e.Slot"}}], {RETRY}}}],
                "retryThrottling": {{"maxTokens": 100, "tokenRatio": 1}}}}"#
        );
        let update = || ResolverUpdate::new([ResolvedEndpoint::new([server.addr])]);
        // Attempts the next failing call makes.
        let call = || async {
            let before = attempts.borrow().len();
            unary(&channel, 1).await.unwrap_err();
            attempts.borrow().len() - before
        };
        // Calls see a new update once the channel has taken it: until a
        // call makes `want` attempts.
        let until = |want: usize| async move {
            for _ in 0..100 {
                if call().await == want {
                    return;
                }
                rt::sleep(10 * MS).await;
            }
            panic!("no call made {want} attempts");
        };

        // The resolver's selector configures calls, not its config.
        feed.push(
            update()
                .with_service_config(retrying.clone())
                .with_config_selector(Rc::new(Plain)),
        );
        assert_eq!(call().await, 1);
        // Its config alone: retried.
        feed.push(update().with_service_config(retrying));
        until(3).await;
        // No config: the channel's own, which retries nothing.
        feed.push(update());
        until(1).await;

        drop(channel);
        server.shutdown().await;
    });
}
