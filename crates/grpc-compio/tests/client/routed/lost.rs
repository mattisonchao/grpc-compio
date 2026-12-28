//! A server lost while a call is in flight on it: a call marked idempotent
//! goes to another server, once, and the next attempt its retry policy
//! makes tries the other servers first, then its own; any other call fails,
//! as it may have run.

use std::cell::RefCell;
use std::rc::Rc;
use std::time::Duration;

use grpc_compio::client::service_config::ServiceConfig;
use grpc_compio::rt;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

use super::*;

/// A relay to a server, which the test cuts: every connection through it
/// closes at once, as when the server dies, or is reset. The server behind
/// it runs on.
struct Relay {
    addr: SocketAddr,
    /// The task that accepts: dropped, it stops, and the relay takes no
    /// more connections.
    accept: RefCell<Option<rt::JoinHandle<()>>>,
    /// Two tasks per connection, which copy: dropped, each stops, closing
    /// what it holds.
    copies: Rc<RefCell<Vec<rt::JoinHandle<()>>>>,
}

impl Relay {
    async fn to(server: SocketAddr) -> Relay {
        let listener = rt::TcpListener::bind("127.0.0.1:0".parse().unwrap())
            .await
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let copies: Rc<RefCell<Vec<rt::JoinHandle<()>>>> = Rc::default();
        let tasks = copies.clone();
        let accept = rt::spawn(async move {
            while let Ok((client, _)) = listener.accept().await {
                let server = rt::TcpStream::connect(server).await.unwrap();
                let (client_read, client_write) = tokio::io::split(client);
                let (server_read, server_write) = tokio::io::split(server);
                let mut tasks = tasks.borrow_mut();
                tasks.push(rt::spawn(copy(client_read, server_write)));
                tasks.push(rt::spawn(copy(server_read, client_write)));
            }
        });
        Relay {
            addr,
            accept: RefCell::new(Some(accept)),
            copies,
        }
    }

    /// Closes every connection through the relay, and the relay: as a
    /// server that dies does to its clients.
    fn cut(&self) {
        self.accept.borrow_mut().take();
        self.reset();
    }

    /// Closes every connection through the relay, which takes new ones: as
    /// a connection reset, or a server back at once.
    fn reset(&self) {
        self.copies.borrow_mut().clear();
    }
}

/// Copies `from` to `to` until either ends.
async fn copy(
    mut from: impl tokio::io::AsyncRead + Unpin,
    mut to: impl tokio::io::AsyncWrite + Unpin,
) {
    let mut buf = vec![0; 16 * 1024];
    while let Ok(n @ 1..) = from.read(&mut buf).await {
        if to.write_all(&buf[..n]).await.is_err() || to.flush().await.is_err() {
            return;
        }
    }
}

/// A channel to server 0 through `relay`, with `seeds` (by index) after it.
fn through(relay: &Relay, cluster: &Cluster, seeds: &[usize]) -> SlotAwareChannel {
    through_with(relay, cluster, seeds, |endpoint| endpoint)
}

/// [`through`], its endpoint tuned by `tune`.
fn through_with(
    relay: &Relay,
    cluster: &Cluster,
    seeds: &[usize],
    tune: impl FnOnce(Endpoint) -> Endpoint,
) -> SlotAwareChannel {
    let endpoint = Endpoint::from_shared(format!("http://{}", relay.addr)).unwrap();
    let endpoint = tune(endpoint);
    let more = seeds
        .iter()
        .map(|&s| cluster.addr(s).to_string().parse().unwrap());
    SlotAwareChannel::new(endpoint).seeds(more).route_by(route)
}

/// A `Stuck` call for `key`, idempotent or not: on server 0 it runs until
/// its connection goes; elsewhere it answers with the server's index.
fn stuck(
    c: &Client<SlotAwareChannel>,
    key: u64,
    idempotent: bool,
) -> rt::JoinHandle<Result<i64, Status>> {
    let c = c.clone();
    rt::spawn(async move {
        let mut req = Request::new(Msg { value: 0 });
        req.metadata_mut()
            .insert("shard-id", key.to_string().parse().unwrap());
        req.set_idempotent(idempotent);
        req.set_timeout(Duration::from_secs(10));
        let reply = c.unary(req, "/test.Where/Stuck", Codec::default()).await?;
        Ok(reply.into_inner().value)
    })
}

/// Waits until server 0 runs a call, and holds it.
async fn until_server_0_runs(cluster: &Cluster) {
    rt::timeout(Duration::from_secs(10), async {
        while cluster.ran()[0] == 0 {
            rt::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .expect("server 0 runs the call");
}

#[test]
fn an_idempotent_call_whose_server_is_lost_runs_on_a_seed() {
    grpc_compio::rt::test(|| async {
        let cluster = Cluster::start(2).await;
        let relay = Relay::to(cluster.addr(0)).await;
        let channel = through(&relay, &cluster, &[1]);
        let c = Client::new(channel.clone());
        let call = stuck(&c, 150, true);
        until_server_0_runs(&cluster).await;
        // Server 0 is lost to the client, and its range moves to server 1.
        cluster.place(150, 1);
        relay.cut();
        assert_eq!(call.await.unwrap().unwrap(), 1, "sent again, to the seed");
        assert_eq!(cluster.ran(), [1, 1], "it may have run on both");
        // The lost server is forgotten: the next call goes to the seed.
        assert_eq!(unary(&c, 150).await.unwrap(), 1);
        channel.shutdown();
        cluster.stop().await;
    });
}

#[test]
fn a_call_not_marked_idempotent_fails_with_its_server() {
    grpc_compio::rt::test(|| async {
        let cluster = Cluster::start(2).await;
        let relay = Relay::to(cluster.addr(0)).await;
        let channel = through(&relay, &cluster, &[1]);
        let c = Client::new(channel.clone());
        let call = stuck(&c, 150, false);
        until_server_0_runs(&cluster).await;
        cluster.place(150, 1);
        relay.cut();
        let status = call.await.unwrap().unwrap_err();
        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        assert_eq!(cluster.ran(), [1, 0], "not sent again: it may have run");
        assert_eq!(cluster.arrived(), [1, 0]);
        channel.shutdown();
        cluster.stop().await;
    });
}

/// A retry policy of two attempts on `UNAVAILABLE`, for `test.Where`.
fn retried() -> ServiceConfig {
    r#"{"methodConfig": [{"name": [{"service": "test.Where"}],
        "retryPolicy": {"maxAttempts": 2, "initialBackoff": "0.01s",
        "maxBackoff": "0.01s", "backoffMultiplier": 1,
        "retryableStatusCodes": ["UNAVAILABLE"]}}]}"#
        .parse()
        .unwrap()
}

#[test]
fn a_retry_after_its_server_is_lost_goes_to_a_seed() {
    grpc_compio::rt::test(|| async {
        let cluster = Cluster::start(2).await;
        let relay = Relay::to(cluster.addr(0)).await;
        let channel = through_with(&relay, &cluster, &[1], |e| e.service_config(retried()));
        let c = Client::new(channel.clone());
        // Not marked idempotent: its retry policy allows another attempt.
        let call = stuck(&c, 150, false);
        until_server_0_runs(&cluster).await;
        cluster.place(150, 1);
        relay.cut();
        assert_eq!(call.await.unwrap().unwrap(), 1, "retried on the seed");
        assert_eq!(cluster.ran(), [1, 1]);
        channel.shutdown();
        cluster.stop().await;
    });
}

#[test]
fn a_retry_after_its_only_server_reset_its_connection_goes_back_there() {
    grpc_compio::rt::test(|| async {
        let cluster = Cluster::start(1).await;
        let relay = Relay::to(cluster.addr(0)).await;
        let channel = through_with(&relay, &cluster, &[], |e| e.service_config(retried()));
        let c = Client::new(channel.clone());
        let call = stuck(&c, 150, false);
        until_server_0_runs(&cluster).await;
        // The connection breaks; the server takes the next one.
        relay.reset();
        assert_eq!(
            call.await.unwrap().unwrap(),
            0,
            "retried on the same server"
        );
        assert_eq!(cluster.ran(), [2]);
        channel.shutdown();
        cluster.stop().await;
    });
}

#[test]
fn a_retry_no_other_server_takes_goes_back_to_its_own() {
    grpc_compio::rt::test(|| async {
        let mut cluster = Cluster::start(2).await;
        let relay = Relay::to(cluster.addr(0)).await;
        let channel = through_with(&relay, &cluster, &[1], |e| e.service_config(retried()));
        let c = Client::new(channel.clone());
        let call = stuck(&c, 150, false);
        until_server_0_runs(&cluster).await;
        // The seed is down, and server 0 takes the next connection.
        cluster.kill(1).await;
        relay.reset();
        assert_eq!(call.await.unwrap().unwrap(), 0, "retried on server 0");
        assert_eq!(cluster.ran(), [2, 0]);
        channel.shutdown();
        cluster.stop().await;
    });
}

#[test]
fn a_lost_idempotent_call_with_no_other_server_fails() {
    grpc_compio::rt::test(|| async {
        let cluster = Cluster::start(1).await;
        let relay = Relay::to(cluster.addr(0)).await;
        let channel = through(&relay, &cluster, &[]);
        let c = Client::new(channel.clone());
        let call = stuck(&c, 150, true);
        until_server_0_runs(&cluster).await;
        relay.cut();
        let status = call.await.unwrap().unwrap_err();
        assert_eq!(status.code(), Code::Unavailable, "{status:?}");
        assert!(status.message().contains("no other server"), "{status:?}");
        assert_eq!(cluster.ran(), [1]);
        channel.shutdown();
        cluster.stop().await;
    });
}
