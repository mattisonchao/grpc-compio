//! The channel's knobs and the call settings that meet redirects: range
//! memory, deadlines, call credentials, retries, calls without a key.

use std::time::Duration;

use grpc_compio::client::service_config::ServiceConfig;
use grpc_compio::credentials::BearerToken;

use super::*;

#[test]
fn no_range_memory_asks_a_seed_every_time() {
    grpc_compio::rt::test(|| async {
        let cluster = Cluster::start(3).await;
        cluster.place(150, 2);
        let channel = cluster.channel(&[0]).range_memory(0);
        let c = Client::new(channel.clone());
        assert_eq!(unary(&c, 150).await.unwrap(), 2);
        assert_eq!(unary(&c, 150).await.unwrap(), 2);
        assert_eq!(cluster.arrived(), [2, 0, 2], "through the seed both times");
        channel.shutdown();
        cluster.stop().await;
    });
}

#[test]
fn a_call_without_a_key_follows_a_redirect() {
    grpc_compio::rt::test(|| async {
        let cluster = Cluster::start(2).await;
        // The `Moved` handler reads a missing key as 0.
        cluster.table.moved.lock().unwrap().insert(0, 1);
        let channel = cluster.channel(&[0]);
        let c = Client::new(channel.clone());
        let req = Request::new(Msg { value: 2 });
        let mut stream = c
            .server_streaming(req, "/test.Where/Moved", Codec::default())
            .await
            .unwrap()
            .into_inner();
        let mut got = Vec::new();
        while let Some(message) = stream.next().await {
            got.push(message.unwrap().value);
        }
        assert_eq!(got, [1, 1]);
        assert_eq!(cluster.ran(), [1, 1]);
        channel.shutdown();
        cluster.stop().await;
    });
}

#[test]
fn a_call_past_its_deadline_tries_no_other_server() {
    grpc_compio::rt::test(|| async {
        let cluster = Cluster::start(2).await;
        for seeds in [&[0][..], &[0, 1][..]] {
            let channel = cluster.channel(seeds);
            let c = Client::new(channel.clone());
            let mut req = Request::new(Msg { value: 0 });
            req.set_timeout(Duration::ZERO);
            let status = c
                .unary(req, "/test.Where/Unary", Codec::default())
                .await
                .unwrap_err();
            assert_eq!(status.code(), Code::DeadlineExceeded, "{seeds:?}");
            // Nothing was forgotten: the next call goes to the first seed.
            assert_eq!(unary(&c, 1).await.unwrap(), 0);
            channel.shutdown();
        }
        assert_eq!(cluster.arrived(), [2, 0]);
        cluster.stop().await;
    });
}

#[test]
fn call_credentials_are_applied_once_across_dead_seeds() {
    grpc_compio::rt::test(|| async {
        let mut cluster = Cluster::start(3).await;
        cluster.kill(0).await;
        cluster.kill(1).await;
        let token = BearerToken::new("secret").unwrap().allow_insecure(true);
        let channel = cluster.channel_with(&[0, 1, 2], |e| e.call_credentials(token));
        let c = Client::new(channel.clone());
        // No key: the first seed that answers runs it.
        let reply = c
            .unary(
                Request::new(Msg { value: 0 }),
                "/test.Where/Unary",
                Codec::default(),
            )
            .await
            .unwrap();
        assert_eq!(reply.into_inner().value, 2);
        assert_eq!(cluster.counts[2].authorizations.load(Ordering::SeqCst), 1);
        channel.shutdown();
        cluster.stop().await;
    });
}

#[test]
fn a_retried_call_follows_redirects_again() {
    grpc_compio::rt::test(|| async {
        let cluster = Cluster::start(2).await;
        cluster.place(150, 1);
        let config = r#"{"methodConfig": [{"name": [{"service": "test.Where"}],
            "retryPolicy": {"maxAttempts": 3, "initialBackoff": "0.01s",
            "maxBackoff": "0.05s", "backoffMultiplier": 2,
            "retryableStatusCodes": ["UNAVAILABLE"]}}]}"#
            .parse::<ServiceConfig>()
            .unwrap();
        let channel = cluster.channel_with(&[0], |e| e.service_config(config));
        let c = Client::new(channel.clone());
        let mut req = Request::new(Msg { value: 0 });
        req.metadata_mut()
            .insert("shard-id", "150".parse().unwrap());
        // Server 1 fails the first try; the retry starts at the seed again,
        // which redirects it again.
        let reply = c
            .unary(req, "/test.Where/Flaky", Codec::default())
            .await
            .unwrap();
        assert_eq!(reply.into_inner().value, 1);
        assert_eq!(cluster.arrived(), [2, 2]);
        channel.shutdown();
        cluster.stop().await;
    });
}
