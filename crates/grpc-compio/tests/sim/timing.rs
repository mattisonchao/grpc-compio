//! `rt::sim::timing`: attempts, arrivals and keep-alive PINGs recorded in
//! virtual time, and the checks of backoff, hedging and deadlines.

use std::time::Duration;

use grpc_compio::client::service_config::ServiceConfig;
use grpc_compio::client::{Channel, Endpoint, Grpc as Client};
use grpc_compio::rt::sim::fault::{self, Fault, Rule, Site};
use grpc_compio::rt::sim::timing::{self, AttemptKind, Backoff, PingKind, Side, TimingError};
use grpc_compio::rt::sim::{Cluster, NodeCx};
use grpc_compio::rt::{self};
use grpc_compio::server::{Call, Grpc, NamedService, Server, Service};
use grpc_compio::{Code, Request, Response, Status};

use crate::cluster::{Ask, ClientCodec, ServerCodec, ask, router, who};

const PATH: &str = "/test.Who/Who";

/// A channel to `cluster[0]` with `policy` (a `retryPolicy` or
/// `hedgingPolicy`) for test.Who.
fn with_policy(cluster: &Cluster, policy: &str) -> Channel {
    let config =
        format!(r#"{{"methodConfig": [{{"name": [{{"service": "test.Who"}}], {policy}}}]}}"#)
            .parse::<ServiceConfig>()
            .unwrap();
    Endpoint::try_from(cluster[0].uri())
        .unwrap()
        .service_config(config)
        .connect_lazy()
}

const RETRY: &str = r#""retryPolicy": {"maxAttempts": 4, "initialBackoff": "0.1s",
    "maxBackoff": "1s", "backoffMultiplier": 2, "retryableStatusCodes": ["UNAVAILABLE"]}"#;

#[test]
fn retries_are_recorded_and_their_backoff_checked() {
    rt::test(|| async {
        let cluster = Cluster::builder().nodes(1).start(router).await.unwrap();
        let channel = with_policy(&cluster, RETRY);
        let recording = timing::record();
        let again = Fault::Status(Status::unavailable("again"));
        fault::inject(Rule::new(Site::ServerCall, again).times(3)).unwrap();
        who(&channel).await.unwrap();

        let attempts = recording.attempts(PATH);
        let kinds: Vec<_> = attempts.iter().map(|a| a.kind).collect();
        use AttemptKind::*;
        assert_eq!(kinds, [First, Retry, Retry, Retry]);
        let previous: Vec<_> = attempts.iter().map(|a| a.previous).collect();
        assert_eq!(previous, [0, 1, 2, 3]);
        assert!(
            attempts
                .iter()
                .all(|a| a.call == attempts[0].call && a.method == PATH)
        );
        assert!(
            attempts
                .iter()
                .all(|a| a.machine.is_none() && a.ended.is_some())
        );
        let codes: Vec<_> = attempts
            .iter()
            .map(|a| a.status.as_ref().unwrap().code())
            .collect();
        assert_eq!(
            codes,
            [
                Code::Unavailable,
                Code::Unavailable,
                Code::Unavailable,
                Code::Ok
            ]
        );
        assert!(attempts[0].deadline.is_some());

        let arrivals = recording.arrivals(PATH);
        let previous: Vec<_> = arrivals.iter().map(|a| a.previous).collect();
        assert_eq!(previous, [0, 1, 2, 3]);
        assert!(
            arrivals
                .iter()
                .all(|a| a.machine == Some(cluster[0].machine()))
        );

        let policy = Backoff::new(Duration::from_millis(100), 2.0, Duration::from_secs(1));
        timing::assert_backoff(&attempts, policy).unwrap();
        // Retries aren't hedges: nothing for the hedging check.
        timing::assert_hedging(&attempts, Duration::ZERO).unwrap();
        // A tighter policy than the channel's: the waits break it.
        let tight = Backoff::new(Duration::ZERO, 2.0, Duration::ZERO);
        let error = timing::assert_backoff(&attempts, tight).unwrap_err();
        assert!(
            matches!(
                error,
                TimingError::Backoff {
                    number: 1,
                    retry: 0,
                    ..
                }
            ),
            "{error}"
        );
        assert!(error.to_string().contains("retry 0 (attempt 1) waited"));
        // Without jitter, or with a policy half as long, the waits break it.
        assert!(timing::assert_backoff(&attempts, policy.jitter(0.0)).is_err());
        let half = Backoff::new(Duration::from_millis(50), 2.0, Duration::from_millis(500));
        assert!(timing::assert_backoff(&attempts, half).is_err());
        // An attempt that never ended leaves its retry nothing to check.
        let mut open = attempts.clone();
        open[0].ended = None;
        let error = timing::assert_backoff(&open, policy).unwrap_err();
        assert!(
            matches!(error, TimingError::NotEnded { number: 0, .. }),
            "{error}"
        );
    });
}

#[test]
fn backoff_bounds_follow_grfc_a6() {
    let policy = Backoff::new(Duration::from_millis(100), 2.0, Duration::from_secs(1));
    assert_eq!(policy.bound(0), Duration::from_millis(100));
    assert_eq!(policy.bound(2), Duration::from_millis(400));
    assert_eq!(policy.bound(5), Duration::from_secs(1));
    let (low, high) = policy.range(0);
    assert!(low < Duration::from_millis(80) && low > Duration::from_millis(79));
    assert!(high > Duration::from_millis(120) && high < Duration::from_millis(121));
    // No jitter past the backoff itself; a range past a Duration's end stops there.
    assert_eq!(policy.jitter(5.0).range(0).0, Duration::ZERO);
    let huge = Backoff::new(Duration::MAX, 1.0, Duration::MAX);
    assert_eq!(huge.range(0).1, Duration::MAX);
    // Past what a Duration holds: the maximum.
    assert_eq!(
        Backoff::new(Duration::from_secs(1), 1e300, Duration::from_secs(9)).bound(9),
        Duration::from_secs(9)
    );
}

#[test]
fn hedged_attempts_start_one_delay_apart() {
    rt::test(|| async {
        let cluster = Cluster::builder().nodes(1).start(router).await.unwrap();
        let hedge = r#""hedgingPolicy": {"maxAttempts": 3, "hedgingDelay": "0.5s",
            "nonFatalStatusCodes": ["UNAVAILABLE"]}"#;
        let channel = with_policy(&cluster, hedge);
        who(&channel).await.unwrap();
        let recording = timing::record();
        // Every attempt takes 2 s: the hedges go out first.
        ask(&channel, 2_000, Duration::from_secs(30)).await.unwrap();
        let attempts = recording.attempts(PATH);
        let kinds: Vec<_> = attempts.iter().map(|a| a.kind).collect();
        assert_eq!(
            kinds,
            [AttemptKind::First, AttemptKind::Hedge, AttemptKind::Hedge]
        );
        timing::assert_hedging(&attempts, Duration::from_millis(500)).unwrap();
        // Hedges aren't retries: nothing for the backoff check.
        let any = Backoff::new(Duration::ZERO, 1.0, Duration::ZERO);
        timing::assert_backoff(&attempts, any).unwrap();
        let error = timing::assert_hedging(&attempts, Duration::from_millis(400)).unwrap_err();
        assert!(
            matches!(error, TimingError::Hedging { number: 1, .. }),
            "{error}"
        );
        assert!(error.to_string().contains("after attempt 0"));
        // The first answer wins; the others lose.
        let cancelled = attempts
            .iter()
            .filter(|a| a.status.as_ref().unwrap().code() == Code::Cancelled);
        assert_eq!(cancelled.count(), 2);
    });
}

#[test]
fn a_failed_hedge_sends_the_next_at_once() {
    rt::test(|| async {
        let cluster = Cluster::builder().nodes(1).start(router).await.unwrap();
        let hedge = r#""hedgingPolicy": {"maxAttempts": 2, "hedgingDelay": "10s",
            "nonFatalStatusCodes": ["UNAVAILABLE"]}"#;
        let channel = with_policy(&cluster, hedge);
        who(&channel).await.unwrap();
        let recording = timing::record();
        fault::inject(
            Rule::new(Site::ServerCall, Fault::Status(Status::unavailable("x"))).times(1),
        )
        .unwrap();
        who(&channel).await.unwrap();
        let attempts = recording.attempts(PATH);
        assert_eq!(attempts.len(), 2);
        assert_eq!(attempts[1].at, attempts[0].ended.unwrap());
        timing::assert_hedging(&attempts, Duration::from_secs(10)).unwrap();
    });
}

#[test]
fn a_refused_stream_is_retried_transparently() {
    rt::test(|| async {
        let cluster = Cluster::builder().nodes(1).start(router).await.unwrap();
        let channel = cluster[0].channel();
        who(&channel).await.unwrap();
        let recording = timing::record();
        // REFUSED_STREAM: the server never processed it.
        fault::inject(Rule::new(Site::ServerCall, Fault::Reset(7)).times(1)).unwrap();
        who(&channel).await.unwrap();
        let kinds: Vec<_> = recording.attempts(PATH).iter().map(|a| a.kind).collect();
        assert_eq!(kinds, [AttemptKind::First, AttemptKind::Transparent]);
    });
}

/// How a [`Relay`] sets the deadline of its call to node 1.
#[derive(Clone, Copy)]
enum Carry {
    /// What is left of its own deadline.
    Left,
    /// A deadline of its own, whatever its caller's.
    Own(Duration),
    /// None.
    Nothing,
}

/// Answers by calling node 1: a hop for deadline propagation.
struct Relay {
    next: Channel,
    carry: Carry,
}

impl NamedService for Relay {
    const NAME: &'static str = "test.Relay";
}

impl Service for Relay {
    async fn call(&self, call: Call) -> Status {
        let (next, carry) = (self.next.clone(), self.carry);
        Grpc::new(ServerCodec::default())
            .unary(call, move |request: Request<Ask>| async move {
                let mut inner = Request::new(Ask { sleep_ms: 0 });
                let left = request
                    .deadline()
                    .map(|d| d.saturating_duration_since(rt::now()));
                let timeout = match carry {
                    Carry::Left => left,
                    Carry::Own(own) => Some(own),
                    Carry::Nothing => None,
                };
                if let Some(timeout) = timeout {
                    inner.set_timeout(timeout);
                }
                let who = Client::new(next)
                    .unary(inner, PATH, ClientCodec::default())
                    .await?
                    .into_inner();
                Ok(Response::new(who))
            })
            .await
    }
}

/// Node 0 relays to node 1, which answers.
async fn relay_cluster(name: &str, carry: Carry) -> Cluster {
    Cluster::builder()
        .nodes(2)
        .name(name)
        .start(move |node: NodeCx| async move {
            let next = Endpoint::try_from(node.peer_uri(1).unwrap())
                .unwrap()
                .connect_lazy();
            let who = crate::cluster::who_service(&node);
            Server::builder()
                .add_service(Relay { next, carry })
                .add_service(who)
        })
        .await
        .unwrap()
}

/// Calls node 0's relay with `timeout`, and checks its deadline carried to
/// node 1.
async fn relay(cluster: &Cluster, timeout: Duration) -> Result<(), TimingError> {
    let recording = timing::record();
    let mut request = Request::new(Ask { sleep_ms: 0 });
    request.set_timeout(timeout);
    let answer = Client::new(cluster[0].channel())
        .unary(request, "/test.Relay/Who", ClientCodec::default())
        .await
        .unwrap();
    assert_eq!(answer.into_inner().node, 1);
    let outer = recording.arrivals("/test.Relay/Who");
    assert_eq!(outer.len(), 1);
    let inner = recording.attempts(PATH);
    assert_eq!(inner.len(), 1);
    assert_eq!(inner[0].machine, Some(cluster[0].machine()));
    timing::assert_deadline_propagated(&outer[0], &inner)
}

#[test]
fn deadlines_carry_to_the_calls_a_server_makes() {
    rt::test(|| async {
        let cluster = relay_cluster("relay", Carry::Left).await;
        relay(&cluster, Duration::from_secs(5)).await.unwrap();
    });
}

#[test]
fn a_call_that_outlasts_the_call_it_serves_is_caught() {
    rt::test(|| async {
        let cluster = relay_cluster("late", Carry::Own(Duration::from_secs(60))).await;
        let error = relay(&cluster, Duration::from_secs(5)).await.unwrap_err();
        assert!(
            matches!(error, TimingError::Deadline { number: 0, .. }),
            "{error}"
        );
        assert!(error.to_string().contains("after the call it serves"));

        let cluster = relay_cluster("bare", Carry::Nothing).await;
        let error = relay(&cluster, Duration::from_secs(5)).await.unwrap_err();
        assert!(
            matches!(error, TimingError::NoDeadline { number: 0, .. }),
            "{error}"
        );
    });
}

#[test]
fn a_call_without_a_deadline_has_none_to_carry() {
    rt::test(|| async {
        let cluster = relay_cluster("open", Carry::Nothing).await;
        let recording = timing::record();
        let request = Request::new(Ask { sleep_ms: 0 });
        Client::new(cluster[0].channel())
            .unary(request, "/test.Relay/Who", ClientCodec::default())
            .await
            .unwrap();
        let outer = recording.arrivals("/test.Relay/Who");
        assert_eq!(outer[0].timeout, None);
        timing::assert_deadline_propagated(&outer[0], &recording.attempts(PATH)).unwrap();
    });
}

/// A one-node cluster whose server pings every `server` without reads,
/// letting clients ping every second.
async fn pinging(server: Option<Duration>) -> Cluster {
    Cluster::builder()
        .nodes(1)
        .start(move |node: NodeCx| async move {
            Server::builder()
                .http2_keepalive_interval(server)
                .http2_keepalive_min_time(Duration::from_secs(1))
                .http2_keepalive_permit_without_stream(true)
                .add_service(crate::cluster::who_service(&node))
        })
        .await
        .unwrap()
}

/// The instants of `side`'s `kind` PINGs.
fn pings_of(pings: &[timing::Ping], side: Side, kind: PingKind) -> Vec<std::time::Instant> {
    let matching = pings.iter().filter(|p| p.side == side && p.kind == kind);
    matching.map(|p| p.at).collect()
}

#[test]
fn client_keepalive_pings_keep_their_interval() {
    rt::test(|| async {
        let cluster = pinging(None).await;
        let channel = Endpoint::try_from(cluster[0].uri())
            .unwrap()
            .http2_keep_alive_interval(Duration::from_secs(10))
            .keep_alive_while_idle(true)
            // No data flows while it idles: lift the pings-without-data limit (C++'s default is 2).
            .http2_max_pings_without_data(None)
            .connect_lazy();
        let recording = timing::record();
        who(&channel).await.unwrap();
        rt::sleep(Duration::from_secs(95)).await;
        let pings = recording.pings();
        let sent = pings_of(&pings, Side::Client, PingKind::Sent);
        assert!(sent.len() >= 8, "{} client pings", sent.len());
        assert_eq!(
            pings_of(&pings, Side::Client, PingKind::Acked).len(),
            sent.len()
        );
        assert_eq!(
            pings_of(&pings, Side::Server, PingKind::Received).len(),
            sent.len()
        );
        assert!(pings_of(&pings, Side::Server, PingKind::Sent).is_empty());
        // Each one 10 s after the last read: the ACK of the one before.
        for interval in timing::intervals(sent) {
            let ten = Duration::from_secs(10);
            assert!(
                (ten..ten + Duration::from_secs(1)).contains(&interval),
                "{interval:?}"
            );
        }
        let server_side = pings.iter().filter(|p| p.side == Side::Server);
        assert!(
            server_side
                .clone()
                .all(|p| p.machine == Some(cluster[0].machine()))
        );
        assert!(
            pings
                .iter()
                .filter(|p| p.side == Side::Client)
                .all(|p| p.machine.is_none())
        );
    });
}

#[test]
fn server_keepalive_pings_keep_their_interval() {
    rt::test(|| async {
        let cluster = pinging(Some(Duration::from_secs(4))).await;
        let channel = cluster[0].channel();
        // The first PINGs go out before anything records.
        who(&channel).await.unwrap();
        rt::sleep(Duration::from_secs(5)).await;
        let recording = timing::record();
        rt::sleep(Duration::from_secs(41)).await;
        let pings = recording.pings();
        let sent = pings_of(&pings, Side::Server, PingKind::Sent);
        assert!(sent.len() >= 8, "{} server pings", sent.len());
        assert_eq!(
            pings_of(&pings, Side::Server, PingKind::Acked).len(),
            sent.len()
        );
        assert!(pings_of(&pings, Side::Client, PingKind::Sent).is_empty());
        for interval in timing::intervals(sent) {
            let four = Duration::from_secs(4);
            assert!(
                (four..four + Duration::from_secs(1)).contains(&interval),
                "{interval:?}"
            );
        }
    });
}

#[test]
fn recordings_are_independent() {
    rt::test(|| async {
        let cluster = Cluster::builder().nodes(1).start(router).await.unwrap();
        let channel = cluster[0].channel();
        let first = timing::record();
        who(&channel).await.unwrap();
        let second = timing::record();
        who(&channel).await.unwrap();
        assert_eq!(first.attempts(PATH).len(), 2);
        assert_eq!(second.attempts(PATH).len(), 1);
        assert_ne!(first.attempts(PATH)[0].call, first.attempts(PATH)[1].call);
        // A dropped recording records no more; the others go on.
        drop(first);
        who(&channel).await.unwrap();
        assert_eq!(second.attempts(PATH).len(), 2);
        assert_eq!(second.arrivals(PATH).len(), 2);
        assert!(format!("{second:?}").contains("attempts: 2"));
        // With every recording dropped, calls go unrecorded.
        drop(second);
        who(&channel).await.unwrap();
    });
}

#[test]
fn outside_a_simulation_nothing_is_recorded() {
    let recording = timing::record();
    assert!(recording.attempts(PATH).is_empty());
    assert!(recording.arrivals(PATH).is_empty());
    assert!(recording.pings().is_empty());
    assert!(timing::intervals([]).is_empty());
    let start = std::time::Instant::now();
    let later = start + Duration::from_secs(1);
    assert_eq!(timing::intervals([start, later]), [Duration::from_secs(1)]);
}

#[test]
fn an_attempt_that_cant_open_ends_at_once() {
    rt::test(|| async {
        let cluster = Cluster::builder().nodes(1).start(router).await.unwrap();
        let hedge = r#""hedgingPolicy": {"maxAttempts": 3, "hedgingDelay": "5s",
            "nonFatalStatusCodes": ["UNAVAILABLE"]}"#;
        let channel = with_policy(&cluster, hedge);
        who(&channel).await.unwrap();
        let recording = timing::record();
        let call = rt::spawn({
            let channel = channel.clone();
            async move { ask(&channel, 2_000, Duration::from_secs(30)).await }
        });
        // The node dies under the first attempt: the hedges after it find
        // no server.
        rt::sleep(Duration::from_millis(500)).await;
        cluster[0].kill();
        assert!(call.await.unwrap().is_err());
        let attempts = recording.attempts(PATH);
        assert!(attempts.len() >= 2, "{attempts:?}");
        assert!(
            attempts
                .iter()
                .all(|a| a.ended.is_some() && a.status.is_some())
        );
        timing::assert_hedging(&attempts, Duration::from_secs(5)).unwrap();
    });
}
