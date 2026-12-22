//! Shed calls and the channel: retries and hedging wait out the pushback, and observers and channelz see what overload protection did.

use super::*;

#[derive(Clone, PartialEq, prost::Message)]
struct Blob {
    #[prost(bytes = "vec", tag = "1")]
    data: Vec<u8>,
}

/// A channel to `server` with `policy` for `e2e.Slot`.
fn channel_with(server: &common::Running, policy: &str) -> Channel {
    let config =
        format!(r#"{{"methodConfig": [{{"name": [{{"service": "e2e.Slot"}}], {policy}}}]}}"#)
            .parse::<ServiceConfig>()
            .unwrap();
    let endpoint = Endpoint::from_shared(format!("http://{}", server.addr))
        .unwrap()
        .service_config(config);
    Channel::from_endpoint(endpoint)
}

async fn echo_call(channel: &Channel) -> Result<Vec<u8>, Status> {
    Client::new(channel.clone())
        .unary(
            Request::new(Blob { data: vec![7] }),
            &path("Echo"),
            ProstCodec::<Blob, Blob>::default(),
        )
        .await
        .map(|r| r.into_inner().data)
}

/// A server shedding past one running call, with a 100 ms pushback. That
/// call is running when this returns, and is held until the server has
/// shed a call: the test's first attempt always finds the server busy,
/// and a later one finds it free, however slow the machine (no timed
/// window).
async fn busy_until_a_call_is_shed() -> (common::Running, Started) {
    let (service, started) = counted_echo();
    let events = Events::default();
    let shed = LoadShed::new()
        .concurrency_limit(1)
        .retry_pushback(Duration::from_millis(100));
    let server = Server::builder().load_shed(shed).observer(events.clone());
    let server = common::start(service, server).await;
    let h2 = connect(server.addr).await;
    let held = held(&h2).await;
    until("the held call runs", || started.get() == 1).await;
    rt::spawn(async move {
        until("a call is shed", || {
            let events = events.0.lock().unwrap();
            events
                .iter()
                .any(|event| matches!(event, OverloadEvent::CallShed { .. }))
        })
        .await;
        assert_eq!(held.release(b"a").await.code(), Code::Ok);
        drop(h2);
    })
    .detach();
    (server, started)
}

#[test]
fn a_retry_policy_listing_resource_exhausted_waits_out_the_pushback() {
    rt::test(|| async {
        let (server, started) = busy_until_a_call_is_shed().await;
        let channel = channel_with(
            &server,
            r#""retryPolicy": {"maxAttempts": 3, "initialBackoff": "0.01s",
                "maxBackoff": "0.01s", "backoffMultiplier": 1,
                "retryableStatusCodes": ["RESOURCE_EXHAUSTED"]}"#,
        );
        let sent = rt::now();
        assert_eq!(echo_call(&channel).await.unwrap(), [7]);
        // The pushback, not the 10 ms backoff, timed the retry.
        assert!(rt::now() - sent >= 90 * MS, "{:?}", rt::now() - sent);
        // The held call, then the retry: the shed attempt never ran.
        assert_eq!(started.get(), 2);
        server.shutdown().await;
    });
}

#[test]
fn a_policy_without_resource_exhausted_fails_a_shed_call_at_once() {
    rt::test(|| async {
        let (server, started) = busy_until_a_call_is_shed().await;
        let channel = channel_with(
            &server,
            r#""retryPolicy": {"maxAttempts": 3, "initialBackoff": "0.01s",
                "maxBackoff": "0.01s", "backoffMultiplier": 1,
                "retryableStatusCodes": ["UNAVAILABLE"]}"#,
        );
        let shed = echo_call(&channel).await.unwrap_err();
        assert_eq!(shed.code(), Code::ResourceExhausted);
        assert_eq!(started.get(), 1);
        server.shutdown().await;
    });
}

#[test]
fn hedging_sends_the_next_attempt_after_the_pushback() {
    rt::test(|| async {
        let (server, started) = busy_until_a_call_is_shed().await;
        let channel = channel_with(
            &server,
            r#""hedgingPolicy": {"maxAttempts": 3, "hedgingDelay": "5s",
                "nonFatalStatusCodes": ["RESOURCE_EXHAUSTED"]}"#,
        );
        let sent = rt::now();
        assert_eq!(echo_call(&channel).await.unwrap(), [7]);
        // Not the 5 s hedging delay: the pushback said when.
        let took = rt::now() - sent;
        assert!(took >= 90 * MS && took < Duration::from_secs(2), "{took:?}");
        assert_eq!(started.get(), 2);
        server.shutdown().await;
    });
}

#[test]
fn observers_and_channelz_see_what_overload_protection_did() {
    rt::test(|| async {
        let (service, _started) = counted_echo();
        let events = Events::default();
        let channelz = Channelz::new();
        let server = Server::builder()
            .observer(events.clone())
            .channelz(&channelz)
            .max_connections(1)
            .concurrency_limit_per_connection(1)
            .queue_limit_per_connection(1);
        let server = common::start(service, server).await;
        let h2 = connect(server.addr).await;
        let a = held(&h2).await;
        let b = held(&h2).await;
        let c = held(&h2).await.answer().await;
        assert_eq!(c.code(), Code::ResourceExhausted);
        assert_eq!(call_on_new_connection(server.addr).await, None);

        let seen = events.0.lock().unwrap().clone();
        let kinds: Vec<&str> = seen
            .iter()
            .map(|event| match event {
                OverloadEvent::CallQueued { peer } => {
                    assert!(peer.is_some());
                    "queued"
                }
                OverloadEvent::CallShed { peer } => {
                    assert!(peer.is_some());
                    "shed"
                }
                OverloadEvent::ConnectionRefused { peer } => {
                    assert!(peer.is_some());
                    "refused"
                }
                _ => "other",
            })
            .collect();
        assert_eq!(kinds, ["queued", "shed", "refused"]);

        assert_eq!(a.release(b"a").await.code(), Code::Ok);
        assert_eq!(b.release(b"b").await.code(), Code::Ok);
        // Channelz counts the shed call as a failed one.
        let servers = channelz.servers(0, 10).await;
        let calls = &servers.items[0].calls;
        assert_eq!((calls.started, calls.succeeded, calls.failed), (3, 2, 1));
        server.shutdown().await;
    });
}
