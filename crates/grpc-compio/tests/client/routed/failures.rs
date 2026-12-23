//! When redirects don't end, and when servers can't be reached.

use super::*;

#[test]
fn redirects_past_the_limit_reach_the_app() {
    grpc_compio::rt::test(|| async {
        let cluster = Cluster::start(2).await;
        let channel = cluster.channel(&[0]);
        let c = Client::new(channel.clone());
        // Each server sends these keys to the other.
        let status = unary(&c, LOOPING).await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        assert!(
            RemoteTarget::from_status(&status).is_some(),
            "the redirect itself"
        );
        assert_eq!(
            cluster.arrived(),
            [2, 2],
            "the first try and three redirects"
        );
        assert_eq!(cluster.ran(), [0, 0]);

        let fewer = Client::new(channel.clone().max_redirects(1));
        let status = unary(&fewer, LOOPING + 1).await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        channel.shutdown();
        cluster.stop().await;
    });
}

#[test]
fn a_channel_that_follows_none_says_so() {
    grpc_compio::rt::test(|| async {
        let cluster = Cluster::start(2).await;
        cluster.place(150, 1);
        let channel = cluster.channel(&[0]).max_redirects(0);
        let c = Client::new(channel.clone());
        let status = unary(&c, 150).await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        let target = RemoteTarget::from_status(&status).expect("a redirect");
        assert_eq!(target.addr().as_str(), cluster.addr(1).to_string());
        assert_eq!(cluster.arrived(), [1, 0]);
        assert_eq!(cluster.counts[0].following.load(Ordering::SeqCst), 0);
        channel.shutdown();
        cluster.stop().await;
    });
}

#[test]
fn a_server_that_dies_is_forgotten() {
    grpc_compio::rt::test(|| async {
        let mut cluster = Cluster::start(3).await;
        cluster.place(150, 1);
        let channel = cluster.channel(&[0]);
        let c = Client::new(channel.clone());
        assert_eq!(unary(&c, 150).await.unwrap(), 1);
        // Server 1 dies; its range moves to server 2.
        cluster.kill(1).await;
        cluster.place(150, 2);
        assert_eq!(unary(&c, 150).await.unwrap(), 2, "through the seed");
        assert_eq!(cluster.arrived()[0], 2);
        assert_eq!(unary(&c, 150).await.unwrap(), 2, "then straight there");
        assert_eq!(cluster.arrived(), [2, 1, 2]);
        channel.shutdown();
        cluster.stop().await;
    });
}

#[test]
fn a_redirect_to_a_dead_server_goes_to_another_seed() {
    grpc_compio::rt::test(|| async {
        let mut cluster = Cluster::start(3).await;
        // Server 0 still sends the range to server 1, which is gone; server
        // 2, the other seed, owns nothing either and sends it to 1 too.
        cluster.place(150, 1);
        cluster.kill(1).await;
        let channel = cluster.channel(&[0, 2]);
        let c = Client::new(channel.clone());
        let status = unary(&c, 150).await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        assert_eq!(cluster.ran(), [0, 0, 0]);
        // Once server 0 owns it again, the next call goes to the seed and
        // runs.
        cluster.place(150, 0);
        assert_eq!(unary(&c, 150).await.unwrap(), 0);
        channel.shutdown();
        cluster.stop().await;
    });
}

#[test]
fn a_dead_seed_is_passed_over() {
    grpc_compio::rt::test(|| async {
        let mut cluster = Cluster::start(2).await;
        let channel = cluster.channel(&[0, 1]);
        let c = Client::new(channel.clone());
        cluster.kill(0).await;
        cluster.place(150, 1);
        assert_eq!(unary(&c, 150).await.unwrap(), 1);
        assert_eq!(cluster.arrived(), [0, 1]);
        // A key the dead server still owns: server 1 redirects it there,
        // which fails, and the call goes back to the live seed, until the
        // redirects run out.
        assert_eq!(unary(&c, 250).await.unwrap_err().code(), Code::Unavailable);
        assert_eq!(cluster.arrived(), [0, 5]);
        channel.shutdown();
        cluster.stop().await;
    });
}

#[test]
fn nothing_answering_fails_unavailable() {
    grpc_compio::rt::test(|| async {
        let mut cluster = Cluster::start(2).await;
        let channel = cluster.channel(&[0, 1]);
        let c = Client::new(channel.clone());
        cluster.kill(0).await;
        cluster.kill(1).await;
        let status = unary(&c, 150).await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        channel.shutdown();
        cluster.stop().await;
    });
}

#[test]
fn a_redirect_no_server_takes_fails_unavailable() {
    grpc_compio::rt::test(|| async {
        let mut cluster = Cluster::start(3).await;
        cluster.place(150, 1);
        let channel = cluster.channel(&[0]);
        let c = Client::new(channel.clone());
        assert_eq!(unary(&c, 150).await.unwrap(), 1, "the range is cached");
        // The seed and the range's next owner die; the cached owner sends
        // the call to the dead one, and the seed can't take it either.
        cluster.kill(0).await;
        cluster.kill(2).await;
        cluster.place(150, 2);
        let status = unary(&c, 150).await.unwrap_err();
        assert_eq!(status.code(), Code::Unavailable);
        assert!(status.message().contains("no server took it"), "{status:?}");
        channel.shutdown();
        cluster.stop().await;
    });
}
