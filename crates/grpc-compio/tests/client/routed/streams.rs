//! Streams: one redirected before its first response message is opened
//! again at the target; after that, the redirect reaches the application.

use super::*;

/// A server-streaming call for `key` asking for `count` messages on
/// `method`: the servers that sent them, or the error and its trailers.
async fn watch(
    c: &Client<SlotAwareChannel>,
    method: &str,
    key: u64,
    count: i64,
) -> Result<Vec<i64>, (Vec<i64>, Status)> {
    let mut req = Request::new(Msg { value: count });
    req.metadata_mut()
        .insert("shard-id", key.to_string().parse().unwrap());
    let path = format!("/test.Where/{method}");
    let mut stream = match c.server_streaming(req, &path, Codec::default()).await {
        Ok(response) => response.into_inner(),
        Err(status) => return Err((Vec::new(), status)),
    };
    let mut got = Vec::new();
    loop {
        match stream.next().await {
            Some(Ok(message)) => got.push(message.value),
            Some(Err(status)) => return Err((got, status)),
            None => return Ok(got),
        }
    }
}

#[test]
fn a_stream_redirected_before_it_starts_opens_at_the_target() {
    grpc_compio::rt::test(|| async {
        let cluster = Cluster::start(2).await;
        cluster.place(5, 1);
        let channel = cluster.channel(&[0]);
        let c = Client::new(channel.clone());
        assert_eq!(watch(&c, "Watch", 5, 3).await.unwrap(), [1, 1, 1]);
        assert_eq!(cluster.arrived(), [1, 1]);
        channel.shutdown();
        cluster.stop().await;
    });
}

#[test]
fn a_stream_redirected_after_its_headers_opens_at_the_target() {
    grpc_compio::rt::test(|| async {
        let cluster = Cluster::start(2).await;
        let key = BY_HAND + 1;
        cluster.table.moved.lock().unwrap().insert(key, 1);
        let channel = cluster.channel(&[0]);
        let c = Client::new(channel.clone());
        // Server 0 sends headers, then the redirect, and no message.
        assert_eq!(watch(&c, "Moved", key, 2).await.unwrap(), [1, 1]);
        assert_eq!(cluster.ran(), [1, 1]);
        // It learned the key.
        assert_eq!(watch(&c, "Moved", key, 1).await.unwrap(), [1]);
        assert_eq!(cluster.ran(), [1, 2]);
        channel.shutdown();
        cluster.stop().await;
    });
}

#[test]
fn a_stream_redirected_after_a_message_ends_with_the_redirect() {
    grpc_compio::rt::test(|| async {
        let cluster = Cluster::start(2).await;
        let key = BY_HAND + 2;
        cluster.table.moved.lock().unwrap().insert(key, 1);
        let channel = cluster.channel(&[0]);
        let c = Client::new(channel.clone());
        let (got, status) = watch(&c, "MovedLate", key, 2).await.unwrap_err();
        assert_eq!(got, [0], "the message before it");
        assert_eq!(status.code(), Code::Unavailable);
        let target = RemoteTarget::from_status(&status).expect("the redirect, for the app");
        assert_eq!(target.addr().as_str(), cluster.addr(1).to_string());
        assert_eq!(cluster.ran(), [1, 0], "not opened again");
        channel.shutdown();
        cluster.stop().await;
    });
}
